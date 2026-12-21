package com.yogish.camunda.flowgateway.inbound;

import com.yogish.camunda.flowgateway.error.FailureCode;
import com.yogish.camunda.flowgateway.error.GatewayException;
import com.yogish.camunda.flowgateway.workflow.WorkflowEngine;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class KafkaIngestionProcessorTest {
    private final Profile profile=new Profile(1,"Claims","local","claims","group","CLAIM",1,"claims-process",null,true);
    private final RuntimeProfile.KafkaSource source=new RuntimeProfile.KafkaSource("local","claims","group");
    private final RuntimeProfile route=RuntimeProfileResolver.toRuntime(profile);
    private final ConsumerRecord<byte[],byte[]> record=new ConsumerRecord<>("claims",0,1L,null,new byte[]{65});
    private final RuntimeProfileResolver resolver=mock(RuntimeProfileResolver.class);
    private final KafkaMessageAdapter adapter=mock(KafkaMessageAdapter.class);
    private final KafkaDeadLetterStore legacy=mock(KafkaDeadLetterStore.class);
    private final IngestionLedger ledger=mock(IngestionLedger.class);
    private final CamundaIngestionLookup lookup=mock(CamundaIngestionLookup.class);
    private final KafkaIngestionProcessor processor=new KafkaIngestionProcessor(resolver,adapter,legacy,ledger,lookup);
    private final IngestionLedger.Entry entry=mock(IngestionLedger.Entry.class);
    KafkaIngestionProcessorTest() {
        when(resolver.resolveKafka(1)).thenReturn(route);
        when(legacy.state(any())).thenReturn(Optional.empty());
        when(entry.profileId()).thenReturn(1L);when(entry.profileName()).thenReturn("Claims");
        when(entry.message()).thenReturn("CLAIM");when(entry.messageVersion()).thenReturn(1);
        when(entry.workflow()).thenReturn("claims-process");when(entry.version()).thenReturn(null);when(entry.id()).thenReturn("id");
    }
    private IngestionLedger.Claim claim(IngestionLedger.Decision decision) {
        var c=new IngestionLedger.Claim(decision,entry,UUID.randomUUID());
        when(ledger.claim(route,source,record,false)).thenReturn(c);return c;
    }
    @Test void unreadableLedgerDoesNotDispatchOrAcknowledge() {
        when(ledger.hasReceipt(anyString())).thenThrow(new DataAccessResourceFailureException("offline"));
        assertThrows(DataAccessResourceFailureException.class,()->processor.consume(profile,source,record));
        verifyNoInteractions(adapter);
    }
    @Test void unknownOutcomeReturnsOnlyAfterDurableHandoff() {
        var c=claim(IngestionLedger.Decision.DISPATCH);
        when(adapter.start(route,record,"id")).thenThrow(new GatewayException(FailureCode.CAMUNDA_TIMEOUT));
        doThrow(new DataAccessResourceFailureException("offline")).when(ledger).handoff(eq(c),eq(record),any());
        assertThrows(DataAccessResourceFailureException.class,()->processor.consume(profile,source,record));
        doNothing().when(ledger).handoff(eq(c),eq(record),any());
        assertDoesNotThrow(()->processor.consume(profile,source,record));
        verify(ledger,times(2)).handoff(eq(c),eq(record),any());
    }
    @Test void confirmedRejectionKeepsKafkaOffsetUncommitted() {
        var c=claim(IngestionLedger.Decision.DISPATCH);
        when(adapter.start(route,record,"id")).thenThrow(new GatewayException(FailureCode.CAMUNDA_REJECTED));
        assertThrows(KafkaIngestionProcessor.RetryPendingException.class,()->processor.consume(profile,source,record));
        verify(ledger).retry(eq(c),eq(record),any());
        verify(ledger,never()).handoff(any(),any(),any());
    }
    @Test void staleDispatchSearchesAndNeverResends() {
        var c=claim(IngestionLedger.Decision.RECONCILE);
        when(lookup.find(entry)).thenReturn(new CamundaIngestionLookup.Result(CamundaIngestionLookup.Kind.NOT_FOUND,null,"not indexed"));
        processor.consume(profile,source,record);
        verify(ledger).handoff(eq(c),eq(record),any());
        when(lookup.find(entry)).thenReturn(new CamundaIngestionLookup.Result(CamundaIngestionLookup.Kind.FOUND,101L,null));
        processor.consume(profile,source,record);
        verify(ledger).accepted(c,101);
        verifyNoInteractions(adapter);
    }
    @Test void acceptanceWriteFailureDoesNotTurnIntoRetryOrHandoff() {
        var c=claim(IngestionLedger.Decision.DISPATCH);
        when(adapter.start(route,record,"id")).thenReturn(new WorkflowEngine.StartResult(123,"claims-process",1));
        doThrow(new DataAccessResourceFailureException("offline")).when(ledger).accepted(c,123);
        assertThrows(DataAccessResourceFailureException.class,()->processor.consume(profile,source,record));
        verify(ledger,never()).retry(any(),any(),any());
        verify(ledger,never()).handoff(any(),any(),any());
    }
    @Test void terminalOrHandedOffRecordNeverDispatches() {
        claim(IngestionLedger.Decision.ACK);
        processor.consume(profile,source,record);
        verifyNoInteractions(adapter,lookup);
    }
    @Test void invalidKafkaValuesAreSystemRejectedBeforeEngineDispatch() {
        var dispatcher=mock(RuntimeDispatcher.class);var real=new KafkaMessageAdapter(dispatcher);
        assertEquals(FailureCode.NULL_PAYLOAD,assertThrows(GatewayException.class,
                ()->real.start(route,new ConsumerRecord<>("claims",0,1L,null,null))).code());
        assertEquals(FailureCode.EMPTY_PAYLOAD,assertThrows(GatewayException.class,
                ()->real.start(route,new ConsumerRecord<>("claims",0,1L,null,new byte[0]))).code());
        assertEquals(FailureCode.INVALID_UTF8,assertThrows(GatewayException.class,
                ()->real.start(route,new ConsumerRecord<>("claims",0,1L,null,new byte[]{(byte)0xff}))).code());
        assertEquals(FailureCode.PAYLOAD_TOO_LARGE,assertThrows(GatewayException.class,
                ()->real.start(route,new ConsumerRecord<>("claims",0,1L,null,new byte[InboundEnvelope.MAX_PAYLOAD_BYTES+1]))).code());
        verifyNoInteractions(dispatcher);
    }
}
