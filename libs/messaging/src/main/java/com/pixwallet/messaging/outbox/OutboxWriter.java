package com.pixwallet.messaging.outbox;

import com.pixwallet.messaging.EventEnvelope;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/** Writes events to the outbox in the caller's transaction, so state change and event commit atomically. */
public class OutboxWriter {

    private final JdbcClient jdbc;
    private final JsonMapper mapper;

    public OutboxWriter(JdbcClient jdbc, JsonMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(String topic, String key, EventEnvelope event) {
        // headers stay empty until tracing fills in `traceparent` (slice 4)
        jdbc.sql("insert into outbox (topic, msg_key, envelope, headers) values (?, ?, ?::jsonb, '{}'::jsonb)")
                .param(topic)
                .param(key)
                .param(mapper.writeValueAsString(event))
                .update();
    }
}
