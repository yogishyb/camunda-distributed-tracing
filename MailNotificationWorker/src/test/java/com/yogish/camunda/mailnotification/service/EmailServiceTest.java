package com.yogish.camunda.mailnotification.service;

import com.yogish.camunda.common.worker.DeferredJobException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.mail.Address;
import jakarta.mail.AuthenticationFailedException;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.Session;
import jakarta.mail.Transport;
import jakarta.mail.internet.MimeMessage;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mail.MailAuthenticationException;
import org.springframework.mail.MailSendException;
import org.springframework.mail.javamail.JavaMailSenderImpl;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class EmailServiceTest {
    private final JavaMailSenderImpl sender = mock(JavaMailSenderImpl.class);
    private final Session session = mock(Session.class);
    private final Transport first = mock(Transport.class);
    private final Transport second = mock(Transport.class);
    private final Clock clock = mock(Clock.class);
    private final EmailService service = new EmailService(sender, Duration.ofMinutes(15), clock);

    @BeforeEach
    void setup() throws Exception {
        Session mimeSession = Session.getInstance(new Properties());
        when(sender.createMimeMessage()).thenAnswer(invocation -> new MimeMessage(mimeSession));
        when(sender.getUsername()).thenReturn("from@example.org");
        when(sender.getPassword()).thenReturn("test");
        when(sender.getHost()).thenReturn("smtp.example.org");
        when(sender.getPort()).thenReturn(587);
        when(sender.getSession()).thenReturn(session);
        when(session.getTransport("smtp")).thenReturn(first, second);
        when(first.isConnected()).thenReturn(true);
        when(clock.instant()).thenReturn(Instant.EPOCH);
    }

    private void send() {
        service.sendEmail("to@example.org", "subject", "<p>hello</p>");
    }

    @Test
    void replacesDisconnectedTransportBeforeSendingAndClosesOnShutdown() throws Exception {
        when(first.isConnected()).thenReturn(false);
        send();
        send();
        service.close();
        verify(first).close();
        verify(second).connect("smtp.example.org", 587, "from@example.org", "test");
        verify(second).sendMessage(any(Message.class), any(Address[].class));
        verify(second).close();
        assertThrows(DeferredJobException.class, this::send);
    }

    @Test
    void blocksFurtherLoginAttemptsUntilCooldownExpires() throws Exception {
        doThrow(new AuthenticationFailedException("454 4.7.0 Too many login attempts"))
                .when(first).connect("smtp.example.org", 587, "from@example.org", "test");
        assertThrows(MailAuthenticationException.class, this::send);
        when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(899));
        assertThrows(DeferredJobException.class, this::send);
        verify(session).getTransport("smtp");
        verify(first).close();
        verifyNoInteractions(second);
        when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(900));
        assertThrows(DeferredJobException.class, this::send);
        service.probeIfDue();
        assertFalse(service.circuitOpen());
        verify(second, never()).sendMessage(any(), any());
        when(second.isConnected()).thenReturn(true);
        send();
        verify(second).sendMessage(any(Message.class), any(Address[].class));
    }

    @Test
    void tenThousandConcurrentJobsDoNotRepeatRejectedLogin() throws Exception {
        var registry = new SimpleMeterRegistry();
        service.bindTo(registry);
        doThrow(new AuthenticationFailedException("bad credentials"))
                .when(first).connect(anyString(), anyInt(), anyString(), anyString());
        assertThrows(MailAuthenticationException.class, this::send);
        try (var pool = java.util.concurrent.Executors.newFixedThreadPool(16)) {
            var jobs = java.util.stream.IntStream.range(0, 10000)
                    .mapToObj(i -> pool.submit(() -> assertThrows(DeferredJobException.class, this::send)))
                    .toList();
            for (var job : jobs) job.get();
        }
        verify(first, times(1)).connect(anyString(), anyInt(), anyString(), anyString());
        verify(first, never()).sendMessage(any(), any());
        assertEquals(1.0, registry.get("smtp.circuit.state").gauge().value());
        assertEquals(1.0, registry.get("smtp.connection.attempts").functionCounter().count());
        assertEquals(1.0, registry.get("smtp.authentication.failures").functionCounter().count());
        assertEquals(10000.0, registry.get("smtp.jobs.deferred").functionCounter().count());
        registry.close();
    }

    @Test
    void connectionFailuresOpenCircuitAndFailedProbeReopensIt() throws Exception {
        doThrow(new MessagingException("connection down"))
                .when(first).connect(anyString(), anyInt(), anyString(), anyString());
        when(session.getTransport("smtp")).thenReturn(first);
        for (int i = 0; i < 10; i++) assertThrows(MailSendException.class, this::send);
        assertTrue(service.circuitOpen());
        assertThrows(DeferredJobException.class, this::send);
        verify(first, times(10)).connect(anyString(), anyInt(), anyString(), anyString());
        when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(30));
        service.probeIfDue();
        assertTrue(service.circuitOpen());
        service.probeIfDue();
        verify(first, times(11)).connect(anyString(), anyInt(), anyString(), anyString());
        verify(first, never()).sendMessage(any(), any());
    }

    @Test
    void doesNotImmediatelyResendAfterUncertainFailure() throws Exception {
        doThrow(new MessagingException("lost response")).when(first).sendMessage(any(), any());
        assertThrows(UncertainMailDeliveryException.class, this::send);
        assertFalse(service.circuitOpen());
        verify(first).sendMessage(any(), any());
        verify(first).close();
        verifyNoInteractions(second);
    }
}
