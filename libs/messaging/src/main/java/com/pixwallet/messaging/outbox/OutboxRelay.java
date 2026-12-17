package com.pixwallet.messaging.outbox;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Publishes unsent outbox rows. One transaction per batch: a send failure rolls it back, so rows
 * are retried and delivery is at-least-once (consumers dedupe through the inbox).
 */
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private static final int BATCH_SIZE = 100;
    private static final long REPEAT_LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(30);

    private record Row(long id, String topic, String key, String envelope, String headers) {}

    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;
    private final JsonMapper mapper;
    private volatile boolean paused;
    private volatile String lastFailure;
    private volatile long lastRepeatLogNanos;

    public OutboxRelay(
            JdbcClient jdbc,
            KafkaTemplate<String, String> kafka,
            TransactionTemplate tx,
            JsonMapper mapper,
            OutboxProperties props) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.tx = tx;
        this.mapper = mapper;
        this.paused = !props.enabled();
    }

    public void pause() {
        paused = true;
    }

    public void resume() {
        paused = false;
    }

    public boolean isPaused() {
        return paused;
    }

    @Scheduled(fixedDelayString = "${outbox.relay.interval:200ms}")
    public void relay() {
        if (paused) return;
        try {
            tx.executeWithoutResult(s -> sendBatch());
            lastFailure = null;
        } catch (RuntimeException e) {
            // full stack trace on the first failure and whenever the failure changes; short line while it repeats
            String signature = rootCause(e).toString();
            if (!signature.equals(lastFailure)) {
                lastFailure = signature;
                lastRepeatLogNanos = System.nanoTime();
                log.warn("outbox relay batch failed, will retry", e);
            } else if (System.nanoTime() - lastRepeatLogNanos >= REPEAT_LOG_INTERVAL_NANOS) {
                lastRepeatLogNanos = System.nanoTime();
                log.warn("outbox relay batch still failing: {}", signature);
            } else {
                log.debug("outbox relay batch still failing: {}", signature);
            }
            return;
        }
    }

    private static Throwable rootCause(Throwable t) {
        while (t.getCause() != null && t.getCause() != t) t = t.getCause();
        return t;
    }

    private void sendBatch() {
        List<Row> rows = jdbc.sql("""
                        select id, topic, msg_key, envelope::text, headers::text from outbox
                        where sent_at is null order by id limit ? for update skip locked""")
                .param(BATCH_SIZE)
                .query((rs, n) -> new Row(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getString(5)))
                .list();
        for (Row row : rows) {
            var record = new ProducerRecord<>(row.topic(), row.key(), row.envelope());
            Map<?, ?> headers = mapper.readValue(row.headers(), Map.class);
            Object traceparent = headers.get("traceparent");
            if (traceparent != null) {
                record.headers().add("traceparent", traceparent.toString().getBytes(StandardCharsets.UTF_8));
            }
            try {
                kafka.send(record).get(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            } catch (Exception e) {
                throw new IllegalStateException("send failed for outbox row " + row.id(), e);
            }
            jdbc.sql("update outbox set sent_at = now() where id = ?").param(row.id()).update();
        }
    }
}
