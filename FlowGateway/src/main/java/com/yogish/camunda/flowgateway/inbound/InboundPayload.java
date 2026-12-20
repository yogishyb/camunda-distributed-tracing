package com.yogish.camunda.flowgateway.inbound;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

final class InboundPayload {
    static final int MAX_BYTES = 262_144;

    private InboundPayload() {}

    static String decode(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException invalid) {
            throw new IllegalArgumentException("Expected UTF-8 payload", invalid);
        }
    }
}
