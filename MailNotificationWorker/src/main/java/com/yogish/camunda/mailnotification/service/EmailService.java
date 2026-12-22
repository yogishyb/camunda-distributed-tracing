package com.yogish.camunda.mailnotification.service;

import jakarta.annotation.PreDestroy;
import jakarta.mail.AuthenticationFailedException;
import jakarta.mail.MessagingException;
import jakarta.mail.Transport;
import jakarta.mail.internet.MimeMessage;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.MailAuthenticationException;
import org.springframework.mail.MailPreparationException;
import org.springframework.mail.MailSendException;
import org.springframework.mail.javamail.JavaMailSenderImpl;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class EmailService {
    private final JavaMailSenderImpl mailSender;
    private final Duration authenticationBackoff;
    private final Clock clock;
    private Transport transport;
    private Instant nextLogin = Instant.MIN;
    private boolean closed;

    @Autowired
    public EmailService(JavaMailSenderImpl mailSender,
                        @Value("${worker.smtp-auth-backoff:15m}") Duration authenticationBackoff) {
        this(mailSender, authenticationBackoff, Clock.systemUTC());
    }

    EmailService(JavaMailSenderImpl mailSender, Duration authenticationBackoff, Clock clock) {
        if (!authenticationBackoff.isPositive()) {
            throw new IllegalArgumentException("worker.smtp-auth-backoff must be positive");
        }
        this.mailSender = mailSender;
        this.authenticationBackoff = authenticationBackoff;
        this.clock = clock;
    }

    public Duration authenticationBackoff() {
        return authenticationBackoff;
    }

    public void sendEmail(String to, String subject, String body) {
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
        if (closed) {
            throw new MailSendException("Mail service is shutting down");
        }
        if (clock.instant().isBefore(nextLogin)) {
            throw new MailAuthenticationException("SMTP login paused until " + nextLogin);
        }
        try {
            if (transport == null || !transport.isConnected()) {
                disconnect();
                String protocol = mailSender.getProtocol();
                transport = mailSender.getSession().getTransport(
                        protocol == null ? JavaMailSenderImpl.DEFAULT_PROTOCOL : protocol);
                transport.connect(mailSender.getHost(), mailSender.getPort(),
                        mailSender.getUsername(), mailSender.getPassword());
            }
            transport.sendMessage(message, message.getAllRecipients());
        } catch (AuthenticationFailedException e) {
            nextLogin = clock.instant().plus(authenticationBackoff);
            disconnect();
            throw new MailAuthenticationException("SMTP authentication failed. Login paused until " + nextLogin, e);
        } catch (MessagingException e) {
            // The server may already have accepted the message. Never resend inside this call.
            disconnect();
            throw new MailSendException("SMTP send failed", e);
        }
    }

    private void disconnect() {
        if (transport != null) {
            try {
                transport.close();
            } catch (MessagingException e) {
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
