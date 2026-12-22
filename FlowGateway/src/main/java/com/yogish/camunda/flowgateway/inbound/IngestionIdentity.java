package com.yogish.camunda.flowgateway.inbound;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.yogish.camunda.flowgateway.error.FailureCode;
import com.yogish.camunda.flowgateway.error.GatewayException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Length-prefix components so delimiters cannot create accidental collisions. */
final class IngestionIdentity {
    private static final ObjectMapper JSON=new ObjectMapper()
            .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    private IngestionIdentity() {}
    static String physical(long profile, RuntimeProfile.KafkaSource source, ConsumerRecord<byte[],byte[]> r) {
        return hash("RECORD",Long.toString(profile),source.cluster(),source.groupId(),r.topic(),
                Integer.toString(r.partition()),Long.toString(r.offset()));
    }
    static String canonical(long profile,RuntimeProfile.KafkaSource source,ConsumerRecord<byte[],byte[]> r,RecoveryPolicy p) {
        if (p.deduplication()==RecoveryPolicy.Mode.RECORD) return physical(profile,source,r);
        String eventId;
        try {
            eventId=switch(p.idSource()) {
                case KAFKA_KEY -> r.key()==null?null:IngestionIdentity.hashBytes(r.key());
                case HEADER -> {
                    var header=r.headers().lastHeader(p.idSelector());
                    if (header==null || header.value()==null) yield null;
                    // Ambiguous repeated identifiers must not silently resolve to one of them.
                    int count=0; for (var ignored:r.headers().headers(p.idSelector())) count++;
                    yield count==1?InboundPayload.decode(header.value()):null;
                }
                case JSON_POINTER -> {
                    var value=JSON.readTree(r.value()).at(p.idSelector());
                    yield value.isTextual()?value.textValue():null;
                }
            };
        } catch (Exception invalid) { throw new GatewayException(FailureCode.INVALID_EVENT_ID); }
        if(eventId==null || eventId.isBlank() || eventId.length()>1024 || (p.idSource()==RecoveryPolicy.IdSource.KAFKA_KEY && r.key().length==0))
            throw new GatewayException(FailureCode.INVALID_EVENT_ID);
        return hash("TOPIC",Long.toString(profile),source.cluster(),source.groupId(),r.topic(),
                p.idSource().name(),p.idSelector()==null?"":p.idSelector(),eventId);
    }
    static String payload(byte[] value) {
        return value==null?hash("NULL"):hash("BYTES",hashBytes(value));
    }
    static String hash(String... values) {
        var d=digest();
        for(String value:values) {
            byte[] bytes=value.getBytes(StandardCharsets.UTF_8);
            d.update(ByteBuffer.allocate(4).putInt(bytes.length).array()); d.update(bytes);
        }
        return HexFormat.of().formatHex(d.digest());
    }
    private static String hashBytes(byte[] bytes) { return HexFormat.of().formatHex(digest().digest(bytes)); }
    private static MessageDigest digest() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch(NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }
}
