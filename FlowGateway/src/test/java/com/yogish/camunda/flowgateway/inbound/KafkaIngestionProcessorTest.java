package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.error.FailureCode;
import com.yogish.camunda.flowgateway.error.GatewayException;
import com.yogish.camunda.flowgateway.inbound.KafkaDeadLetterStore.RecordKey;
import com.yogish.camunda.flowgateway.inbound.KafkaDeadLetterStore.State;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class KafkaIngestionProcessorTest {
    private final Profile profile = new Profile(1, "Claims", "local", "claims", "group",
            "CLAIM", 1, "claims-process", null, true);
    private final RuntimeProfile.KafkaSource source = new RuntimeProfile.KafkaSource("local", "claims", "group");
    private final RuntimeProfile route = new RuntimeProfile(1, "Claims", true, source,
            new RuntimeProfile.MessageBinding("CLAIM", 1), new RuntimeProfile.DirectStart("claims-process", null));
    private final ConsumerRecord<byte[],byte[]> record = new ConsumerRecord<>("claims", 0, 1L, null, new byte[]{65});
    private final RecordKey key = RecordKey.of(1, source, record);
    private final RuntimeProfileResolver resolver = mock(RuntimeProfileResolver.class);
    private final KafkaMessageAdapter adapter = mock(KafkaMessageAdapter.class);
    private final KafkaDeadLetterStore failures = mock(KafkaDeadLetterStore.class);
    private final KafkaIngestionProcessor processor = new KafkaIngestionProcessor(resolver, adapter, failures);

    KafkaIngestionProcessorTest() {
        when(resolver.resolveKafka(1)).thenReturn(route);
        when(failures.state(key)).thenReturn(Optional.empty());
    }

    @Test
    void unavailableDatabasePreventsAnyDispatchOrAcknowledgement() {
        when(failures.state(key)).thenThrow(new DataAccessResourceFailureException("DB unavailable"));
        assertThrows(DataAccessResourceFailureException.class, () -> processor.consume(profile, source, record));
        verifyNoInteractions(resolver, adapter);
    }

    @Test
    void failedDatabaseWritePreventsAcknowledgementOfBothRetryableAndRejectedRecords() {
        for (FailureCode code : new FailureCode[]{FailureCode.CAMUNDA_UNAVAILABLE, FailureCode.NULL_PAYLOAD}) {
            doThrow(new GatewayException(code)).when(adapter).start(route, record);
            doThrow(new DataAccessResourceFailureException("DB unavailable")).when(failures).recordFailure(eq(key), eq("Claims"), eq("claims-process"), isNull(),
                    eq(record), any());
            assertThrows(DataAccessResourceFailureException.class, () -> processor.consume(profile, source, record));
        }
    }

    @Test
    void persistedRetryableFailureThrowsAndTerminalFailureReturns() {
        when(adapter.start(route, record)).thenThrow(new GatewayException(FailureCode.CAMUNDA_UNAVAILABLE));
        when(failures.recordFailure(eq(key), eq("Claims"), eq("claims-process"), isNull(),
                eq(record), argThat(f -> f != null && f.code() == FailureCode.CAMUNDA_UNAVAILABLE))).thenReturn(State.RETRY_PENDING);
        assertThrows(KafkaIngestionProcessor.RetryPendingException.class, () -> processor.consume(profile, source, record));
        doThrow(new GatewayException(FailureCode.NULL_PAYLOAD)).when(adapter).start(route, record);
        doReturn(State.REJECTED).when(failures).recordFailure(eq(key), eq("Claims"), eq("claims-process"), isNull(),
                eq(record), argThat(f -> f != null && f.code() == FailureCode.NULL_PAYLOAD));
        assertDoesNotThrow(() -> processor.consume(profile, source, record));
    }

    @Test
    void persistedTerminalDispositionsNeverDispatchAgain() {
        for (State terminal : new State[]{State.REJECTED, State.RECOVERED, State.DISCARDED}) {
            when(failures.state(key)).thenReturn(Optional.of(terminal));
            processor.consume(profile, source, record);
        }
        verifyNoInteractions(adapter, resolver);
    }

    @Test
    void confirmedRecoveryRetriesDatabaseWriteNotEngineCommandWithinSameProcess() {
        when(failures.state(key)).thenReturn(Optional.of(State.RETRY_PENDING));
        when(adapter.start(route, record)).thenReturn(new WorkflowEngine.StartResult(123, "claims-process", 1));
        doThrow(new DataAccessResourceFailureException("DB unavailable")).doNothing().when(failures).recovered(key, 123);
        assertThrows(DataAccessResourceFailureException.class, () -> processor.consume(profile, source, record));
        processor.consume(profile, source, record);
        verify(adapter, times(1)).start(route, record);
        verify(failures, times(2)).recovered(key, 123);
    }

    @Test
    void invalidKafkaPayloadsAreTerminalBeforeEngineDispatch() {
        var dispatcher = mock(RuntimeDispatcher.class);
        var realAdapter = new KafkaMessageAdapter(dispatcher);
        assertEquals(FailureCode.NULL_PAYLOAD, assertThrows(GatewayException.class,
                () -> realAdapter.start(route, new ConsumerRecord<>("claims", 0, 1L, null, null))).code());
        assertEquals(FailureCode.INVALID_UTF8, assertThrows(GatewayException.class,
                () -> realAdapter.start(route, new ConsumerRecord<>("claims", 0, 1L, null, new byte[]{(byte) 0xff}))).code());
        assertEquals(FailureCode.PAYLOAD_TOO_LARGE, assertThrows(GatewayException.class,
                () -> realAdapter.start(route, new ConsumerRecord<>("claims", 0, 1L, null,
                        new byte[InboundEnvelope.MAX_PAYLOAD_BYTES + 1]))).code());
        verifyNoInteractions(dispatcher);
    }
}
