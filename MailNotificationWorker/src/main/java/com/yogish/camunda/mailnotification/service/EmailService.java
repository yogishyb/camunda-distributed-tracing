package com.yogish.camunda.mailnotification.service;

import jakarta.annotation.PreDestroy;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.util.concurrent.atomic.AtomicLong;
import jakarta.mail.AuthenticationFailedException;
import jakarta.mail.MessagingException;
import jakarta.mail.Transport;
import jakarta.mail.internet.MimeMessage;
import java.time.Clock;
import java.time.Duration;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.MailAuthenticationException;
import com.yogish.camunda.common.worker.DeferredJobException;
import org.springframework.mail.MailPreparationException;
import org.springframework.mail.MailSendException;
import org.springframework.mail.javamail.JavaMailSenderImpl;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class EmailService implements MeterBinder {
    private final JavaMailSenderImpl mailSender;
    private final Duration authenticationBackoff;
    private final SmtpCircuitBreaker circuit;
    private Transport transport;
    private boolean closed;
    private final AtomicLong connectionAttempts = new AtomicLong();
    private final AtomicLong authenticationFailures = new AtomicLong();
    private final AtomicLong connectionFailures = new AtomicLong();
    private final AtomicLong deferredJobs = new AtomicLong();
    private final AtomicLong successfulProbes = new AtomicLong();
    private final AtomicLong failedProbes = new AtomicLong();
    private final AtomicLong uncertainSends = new AtomicLong();
    private final AtomicLong acceptedSends = new AtomicLong();

    @Override
    public void bindTo(MeterRegistry registry) {
        Gauge.builder("smtp.circuit.state", this, service -> service.circuit.state().ordinal())
                .description("0=CLOSED, 1=OPEN, 2=HALF_OPEN").register(registry);
        FunctionCounter.builder("smtp.connection.attempts", connectionAttempts, AtomicLong::get).register(registry);
        FunctionCounter.builder("smtp.authentication.failures", authenticationFailures, AtomicLong::get).register(registry);
        FunctionCounter.builder("smtp.connection.failures", connectionFailures, AtomicLong::get).register(registry);
        FunctionCounter.builder("smtp.jobs.deferred", deferredJobs, AtomicLong::get).register(registry);
        FunctionCounter.builder("smtp.probes.successful", successfulProbes, AtomicLong::get).register(registry);
        FunctionCounter.builder("smtp.probes.failed", failedProbes, AtomicLong::get).register(registry);
        FunctionCounter.builder("smtp.sends.uncertain", uncertainSends, AtomicLong::get).register(registry);
        FunctionCounter.builder("smtp.sends.accepted", acceptedSends, AtomicLong::get).register(registry);
    }

    private void checkAdmission() {
        try {
            if (closed) throw new DeferredJobException(Duration.ofSeconds(5));
            circuit.checkAdmission();
        } catch (DeferredJobException deferred) {
            deferredJobs.incrementAndGet();
            throw deferred;
        }
    }

    @Autowired
    public EmailService(JavaMailSenderImpl mailSender,
                        @Value("${worker.smtp-auth-backoff:15m}") Duration authenticationBackoff,
                        @Value("${worker.smtp-connection-failure-threshold:10}") int threshold,
                        @Value("${worker.smtp-connection-failure-window:30s}") Duration window,
                        @Value("${worker.smtp-connection-backoff:30s}") Duration connectionBackoff) {
        this(mailSender, authenticationBackoff, Clock.systemUTC(), threshold, window, connectionBackoff);
    }

    public EmailService(JavaMailSenderImpl mailSender, Duration authenticationBackoff) {
        this(mailSender, authenticationBackoff, Clock.systemUTC());
    }

    EmailService(JavaMailSenderImpl mailSender, Duration authenticationBackoff, Clock clock) {
        this(mailSender, authenticationBackoff, clock, 10, Duration.ofSeconds(30), Duration.ofSeconds(30));
    }

    EmailService(JavaMailSenderImpl mailSender, Duration authenticationBackoff, Clock clock,
                 int threshold, Duration window, Duration connectionBackoff) {
        this.mailSender = mailSender;
        this.authenticationBackoff = authenticationBackoff;
        this.circuit = new SmtpCircuitBreaker(clock, threshold, window, connectionBackoff, authenticationBackoff);
    }

    public Duration authenticationBackoff() { return authenticationBackoff; }

    public boolean circuitOpen() { return circuit.state() != SmtpCircuitBreaker.State.CLOSED; }

    public synchronized Duration circuitBackoff() { return circuit.remaining(); }

    /** Runs on the lifecycle scheduler, not a Zeebe handler. Never submits an email. */
    public synchronized void probeIfDue() {
        if (closed || !circuit.startProbeIfDue()) return;
        log.info("SMTP circuit HALF_OPEN; probing connection");
        try {
            connect();
            circuit.probeSucceeded();
            successfulProbes.incrementAndGet();
            log.info("SMTP circuit CLOSED; authentication probe succeeded");
        } catch (MailAuthenticationException | MailSendException failure) {
            failedProbes.incrementAndGet();
            log.warn("SMTP recovery probe failed ({})", failure.getClass().getSimpleName());
        }
    }

    public void sendEmail(String to, String subject, String body) {
        synchronized (this) {
            checkAdmission();
        }
        MimeMessage message = mailSender.createMimeMessage();
        try {
            MimeMessageHelper helper = new MimeMessageHelper(message, false, "UTF-8");
            helper.setFrom(mailSender.getUsername());
            helper.setTo(to);
            helper.setSubject(subject);
            helper.setText(body, true);
            message.saveChanges();
            send(message);
        } catch (MessagingException e) {
            throw new MailPreparationException(e);
        }
    }

    // Only one job at a time may use or replace the authenticated SMTP connection.
    private synchronized void send(MimeMessage message) {
        checkAdmission();
        if (transport == null || !transport.isConnected()) connect();
        try {
            transport.sendMessage(message, message.getAllRecipients());
            acceptedSends.incrementAndGet();
        } catch (MessagingException | RuntimeException failure) {
            uncertainSends.incrementAndGet();
            // Submission may have reached SMTP. Do not automatically submit it again.
            disconnect();
            throw new UncertainMailDeliveryException();
        }
    }

    private void connect() {
        disconnect();
        connectionAttempts.incrementAndGet();
        try {
            String protocol = mailSender.getProtocol();
            transport = mailSender.getSession().getTransport(
                    protocol == null ? JavaMailSenderImpl.DEFAULT_PROTOCOL : protocol);
            transport.connect(mailSender.getHost(), mailSender.getPort(),
                    mailSender.getUsername(), mailSender.getPassword());
        } catch (AuthenticationFailedException failure) {
            authenticationFailures.incrementAndGet();
            circuit.authenticationFailed();
            disconnect();
            log.warn("SMTP circuit OPEN (authentication rejection)");
            throw new MailAuthenticationException("SMTP authentication failed");
        } catch (MessagingException | RuntimeException failure) {
            connectionFailures.incrementAndGet();
            circuit.connectionFailed();
            disconnect();
            if (circuitOpen()) log.warn("SMTP circuit OPEN (connection failures)");
            throw new MailSendException("SMTP connection failed before submission");
        }
    }

    private void disconnect() {
        if (transport != null) {
            try {
                transport.close();
            } catch (MessagingException | RuntimeException e) {
                log.warn("Failed to close SMTP connection ({})", e.getClass().getSimpleName());
            } finally {
                transport = null;
            }
        }
    }

    @PreDestroy
    public synchronized void close() {
        closed = true;
        disconnect();
    }
}
