package com.pixwallet.messaging;

import java.time.Instant;
import java.util.UUID;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

public record EventEnvelope(
        UUID eventId, String type, int schemaVersion, String aggregateId, Instant occurredAt, JsonNode payload) {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    public static EventEnvelope of(String type, String aggregateId, Object payload) {
        return new EventEnvelope(UUID.randomUUID(), type, 1, aggregateId, Instant.now(), MAPPER.valueToTree(payload));
    }

    public <T> T payloadAs(Class<T> type) {
        return MAPPER.treeToValue(payload, type);
    }
}
