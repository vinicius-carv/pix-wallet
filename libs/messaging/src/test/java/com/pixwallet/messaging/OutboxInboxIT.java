package com.pixwallet.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.pixwallet.messaging.inbox.Inbox;
import com.pixwallet.messaging.outbox.OutboxRelay;
import com.pixwallet.messaging.outbox.OutboxWriter;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

@SpringBootTest(classes = OutboxInboxIT.TestApp.class)
@Testcontainers
class OutboxInboxIT {

    @SpringBootApplication
    static class TestApp {}

    @Container @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17");

    @Container @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.1");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.flyway.locations", () -> "classpath:db/messaging");
        r.add("outbox.relay.interval", () -> "100ms");
    }

    @Autowired OutboxWriter writer;
    @Autowired OutboxRelay relay;
    @Autowired Inbox inbox;
    @Autowired TransactionTemplate tx;
    @Autowired JdbcClient jdbc;

    private String topic;

    @BeforeEach
    void setUp() {
        relay.resume();
        topic = "test.topic." + UUID.randomUUID();
    }

    private List<ConsumerRecord<String, String>> consume(Duration timeout) {
        var cfg = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (var c = new KafkaConsumer<>(cfg, new StringDeserializer(), new StringDeserializer())) {
            c.subscribe(List.of(topic));
            var out = new ArrayList<ConsumerRecord<String, String>>();
            long end = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < end) {
                c.poll(Duration.ofMillis(200)).forEach(out::add);
            }
            return out;
        }
    }

    private long outboxRows() {
        return jdbc.sql("select count(*) from outbox where topic = ?").param(topic).query(Long.class).single();
    }

    @Test
    void enqueuedEventIsPublishedOnceCommitted() {
        var event = EventEnvelope.of("Test", "agg-1", Map.of("n", 1));
        tx.executeWithoutResult(s -> writer.enqueue(topic, "k1", event));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(
                () -> assertThat(consume(Duration.ofSeconds(2))).hasSize(1));
        var records = consume(Duration.ofSeconds(2));
        assertThat(records).hasSize(1);
        assertThat(records.get(0).key()).isEqualTo("k1");
        assertThat(records.get(0).value()).contains(event.eventId().toString());
        assertThat(jdbc.sql("select count(*) from outbox where topic = ? and sent_at is not null")
                        .param(topic).query(Long.class).single()).isEqualTo(1);
    }

    @Test
    void rolledBackTransactionPublishesNothing() {
        assertThatThrownBy(() -> tx.executeWithoutResult(s -> {
                    writer.enqueue(topic, "k1", EventEnvelope.of("Test", "agg-1", Map.of()));
                    throw new IllegalStateException("boom");
                }))
                .isInstanceOf(IllegalStateException.class);
        assertThat(consume(Duration.ofSeconds(2))).isEmpty();
        assertThat(outboxRows()).isZero();
    }

    @Test
    void pausedRelayKeepsEventUntilResumed() throws Exception {
        relay.pause();
        assertThat(relay.isPaused()).isTrue();
        tx.executeWithoutResult(s -> writer.enqueue(topic, "k1", EventEnvelope.of("Test", "agg-1", Map.of())));
        assertThat(consume(Duration.ofSeconds(1))).isEmpty();
        assertThat(jdbc.sql("select count(*) from outbox where topic = ? and sent_at is null")
                        .param(topic).query(Long.class).single()).isEqualTo(1);

        relay.resume();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(
                () -> assertThat(consume(Duration.ofSeconds(2))).hasSize(1));
    }

    @Test
    void inboxRejectsDuplicate() {
        var id = UUID.randomUUID();
        Boolean first = tx.execute(s -> inbox.markProcessed("c", id));
        Boolean second = tx.execute(s -> inbox.markProcessed("c", id));
        assertThat(first).isTrue();
        assertThat(second).isFalse();
    }
}
