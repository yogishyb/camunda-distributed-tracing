package com.yogish.camunda.mailnotification.service;

import com.yogish.camunda.common.worker.DeferredJobException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SmtpCircuitBreakerTest {
    @Test
    void rollingWindowExpiresOldFailuresAndAllowsOneProbe() {
        Clock clock = mock(Clock.class);
        when(clock.instant()).thenReturn(Instant.EPOCH);
        var circuit = new SmtpCircuitBreaker(clock, 10, Duration.ofSeconds(30),
                Duration.ofSeconds(30), Duration.ofMinutes(15));
        for (int i = 0; i < 9; i++) circuit.connectionFailed();
        when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(30));
        circuit.connectionFailed();
        assertEquals(SmtpCircuitBreaker.State.CLOSED, circuit.state());
        for (int i = 0; i < 9; i++) circuit.connectionFailed();
        assertEquals(SmtpCircuitBreaker.State.OPEN, circuit.state());
        assertFalse(circuit.startProbeIfDue());
        assertThrows(DeferredJobException.class, circuit::checkAdmission);
        when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(60));
        assertTrue(circuit.startProbeIfDue());
        assertFalse(circuit.startProbeIfDue());
        assertThrows(DeferredJobException.class, circuit::checkAdmission);
        circuit.probeSucceeded();
        assertDoesNotThrow(circuit::checkAdmission);
    }
}
