package com.yogish.camunda.mailnotification.service;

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
        assertThrows(MailSendException.class, this::send);
    }

    @Test
    void blocksFurtherLoginAttemptsUntilCooldownExpires() throws Exception {
        doThrow(new AuthenticationFailedException("454 4.7.0 Too many login attempts"))
                .when(first).connect("smtp.example.org", 587, "from@example.org", "test");
        assertThrows(MailAuthenticationException.class, this::send);
        when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(899));
        assertThrows(MailAuthenticationException.class, this::send);
        verify(session).getTransport("smtp");
        verify(first).close();
        verifyNoInteractions(second);
        when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(900));
        send();
        verify(second).sendMessage(any(Message.class), any(Address[].class));
    }

    @Test
    void doesNotImmediatelyResendAfterUncertainFailure() throws Exception {
        doThrow(new MessagingException("lost response")).when(first).sendMessage(any(), any());
        assertThrows(MailSendException.class, this::send);
        verify(first).sendMessage(any(), any());
        verify(first).close();
        verifyNoInteractions(second);
    }
}
