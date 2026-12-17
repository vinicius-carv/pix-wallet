package com.pixwallet.payments.saga;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.payments.AbstractPaymentsIT;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;

/** The test plays the ledger: it reads ledger.commands and publishes replies on ledger.events. */
class SagaIT extends AbstractPaymentsIT {

    @Autowired JdbcClient jdbc;

    UUID deposit(UUID account, long cents) {
        stubAccount(account);
        var res = post("/deposits", "k-" + UUID.randomUUID(), Map.of("accountId", account, "amountCents", cents));
        assertThat(res.status()).isEqualTo(202);
        return UUID.fromString(res.body().path("transferId").asString());
    }

    void publish(EventEnvelope env) throws Exception {
        try (var p = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            p.send(new ProducerRecord<>("ledger.events", env.aggregateId(), TEST_JSON.writeValueAsString(env))).get();
        }
    }

    static EventEnvelope posted(UUID saga) {
        return EventEnvelope.of("LedgerPosted", saga.toString(), Map.of("sagaId", saga, "postingId", UUID.randomUUID()));
    }

    String status(UUID id) {
        return jdbc.sql("SELECT status FROM transfers WHERE id = ?").param(id).query(String.class).single();
    }

    void awaitStatus(UUID id, String expected) {
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(status(id)).isEqualTo(expected));
    }

    @Test
    void postedCompletes() throws Exception {
        UUID account = UUID.randomUUID();
        UUID id = deposit(account, 900);
        publish(posted(id));

        awaitStatus(id, "COMPLETED");
        var events = read("payments.events", ofType("TransferCompleted", id), 1);
        assertThat(events).hasSize(1);
        assertThat(events.get(0).key()).isEqualTo(id.toString());
        var p = json(events.get(0)).path("payload");
        assertThat(p.path("payeeAccountId").asString()).isEqualTo(account.toString());
        assertThat(p.path("amountCents").asLong()).isEqualTo(900);
    }

    @Test
    void rejectedFunds() throws Exception {
        UUID id = deposit(UUID.randomUUID(), 900);
        publish(EventEnvelope.of("LedgerRejected", id.toString(), Map.of("sagaId", id, "reason", "INSUFFICIENT_FUNDS")));

        awaitStatus(id, "REJECTED_FUNDS");
        var failed = read("payments.events", ofType("TransferFailed", id), 1);
        assertThat(failed).hasSize(1);
        assertThat(json(failed.get(0)).path("payload").path("status").asString()).isEqualTo("REJECTED_FUNDS");
        assertThat(httpGet("/transfers/" + id).body().path("failureReason").asString()).isEqualTo("INSUFFICIENT_FUNDS");
    }

    @Test
    void duplicateLedgerEventIgnored() throws Exception {
        UUID id = deposit(UUID.randomUUID(), 900);
        var env = posted(id);
        publish(env);
        publish(env);

        awaitStatus(id, "COMPLETED");
        assertThat(read("payments.events", ofType("TransferCompleted", id), 2)).hasSize(1);
    }

    @Test
    void noReplyReemitsThenCancels() throws Exception {
        UUID id = deposit(UUID.randomUUID(), 900);

        awaitStatus(id, "CANCEL_REQUESTED");
        assertThat(read("ledger.commands", ofType("LedgerPostRequested", id), 3)).hasSize(3);
        assertThat(read("ledger.commands", ofType("LedgerCancelRequested", id), 1)).isNotEmpty();
        // payments never fails the saga on its own: it keeps asking the ledger to cancel
        Thread.sleep(1500);
        assertThat(status(id)).isEqualTo("CANCEL_REQUESTED");

        publish(EventEnvelope.of("LedgerCancelled", id.toString(), Map.of("sagaId", id)));
        awaitStatus(id, "FAILED");
        assertThat(httpGet("/transfers/" + id).body().path("failureReason").asString()).isEqualTo("TIMEOUT");
        assertThat(read("payments.events", ofType("TransferFailed", id), 1)).hasSize(1);
    }

    @Test
    void latePostedAfterCancelRequestCompletes() throws Exception {
        UUID id = deposit(UUID.randomUUID(), 900);
        awaitStatus(id, "CANCEL_REQUESTED");

        publish(posted(id));
        awaitStatus(id, "COMPLETED");
        // a stale cancel reply after completion is a no-op
        publish(EventEnvelope.of("LedgerCancelled", id.toString(), Map.of("sagaId", id)));
        Thread.sleep(1000);
        assertThat(status(id)).isEqualTo("COMPLETED");
        assertThat(read("payments.events", ofType("TransferCompleted", id), 1)).hasSize(1);
        assertThat(read("payments.events", ofType("TransferFailed", id), 1)).isEmpty();
    }
}
