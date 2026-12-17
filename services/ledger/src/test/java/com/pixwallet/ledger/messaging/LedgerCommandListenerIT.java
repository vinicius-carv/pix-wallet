package com.pixwallet.ledger.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.pixwallet.ledger.AbstractLedgerIT;
import com.pixwallet.ledger.posting.PostingService;
import com.pixwallet.messaging.EventEnvelope;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.json.JsonMapper;

class LedgerCommandListenerIT extends AbstractLedgerIT {

    @Autowired PostingService postings;
    @Autowired JdbcClient jdbc;
    @Autowired JsonMapper mapper;

    private static final UUID CASH_IN = PostingService.CASH_IN;

    private void send(String topic, String key, String json) throws Exception {
        try (var p = new KafkaProducer<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            p.send(new ProducerRecord<>(topic, key, json)).get();
        }
    }

    private EventEnvelope postCmd(UUID saga, UUID debit, UUID credit, long cents) {
        return EventEnvelope.of("LedgerPostRequested", debit.toString(),
                Map.of("sagaId", saga, "debitAccountId", debit, "creditAccountId", credit, "amountCents", cents));
    }

    /** Fresh group per call, reads from the beginning; returns records for keys/ids accepted by the filter. */
    private List<ConsumerRecord<String, String>> read(String topic, String key, int expected) {
        var out = new ArrayList<ConsumerRecord<String, String>>();
        try (var c = new KafkaConsumer<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            c.subscribe(List.of(topic));
            await().atMost(Duration.ofSeconds(15)).until(() -> {
                c.poll(Duration.ofMillis(300)).forEach(r -> {
                    if (key == null || r.key().equals(key) || r.value().contains(key)) out.add(r);
                });
                return out.size() >= expected;
            });
            // brief extra poll to catch unexpected extras
            c.poll(Duration.ofMillis(500)).forEach(r -> {
                if (key == null || r.key().equals(key) || r.value().contains(key)) out.add(r);
            });
        }
        return out;
    }

    private long postingCount(UUID saga) {
        return jdbc.sql("SELECT count(*) FROM postings WHERE saga_id = ?").param(saga).query(Long.class).single();
    }

    @Test
    void postCommandYieldsPostedEvent() throws Exception {
        UUID saga = UUID.randomUUID(), acct = UUID.randomUUID();
        send("ledger.commands", CASH_IN.toString(), mapper.writeValueAsString(postCmd(saga, CASH_IN, acct, 500)));

        var recs = read("ledger.events", saga.toString(), 1);
        assertThat(recs).hasSize(1);
        assertThat(recs.get(0).key()).isEqualTo(saga.toString());
        assertThat(mapper.readTree(recs.get(0).value()).get("type").asString()).isEqualTo("LedgerPosted");
        assertThat(postings.balance(acct)).isEqualTo(500);
    }

    @Test
    void duplicateEventIdProcessedOnce() throws Exception {
        UUID saga = UUID.randomUUID(), acct = UUID.randomUUID();
        String json = mapper.writeValueAsString(postCmd(saga, CASH_IN, acct, 500));
        send("ledger.commands", CASH_IN.toString(), json);
        send("ledger.commands", CASH_IN.toString(), json);

        var recs = read("ledger.events", saga.toString(), 1);
        assertThat(recs).hasSize(1);
        assertThat(postingCount(saga)).isEqualTo(1);
        assertThat(postings.balance(acct)).isEqualTo(500);
    }

    @Test
    void reemittedCommandNewEventIdRepliesSameOutcome() throws Exception {
        UUID saga = UUID.randomUUID(), acct = UUID.randomUUID();
        send("ledger.commands", CASH_IN.toString(), mapper.writeValueAsString(postCmd(saga, CASH_IN, acct, 500)));
        send("ledger.commands", CASH_IN.toString(), mapper.writeValueAsString(postCmd(saga, CASH_IN, acct, 500)));

        var recs = read("ledger.events", saga.toString(), 2);
        assertThat(recs).hasSize(2);
        var ids = recs.stream().map(r -> mapper.readTree(r.value()).get("payload").get("postingId").asString()).distinct().toList();
        assertThat(ids).hasSize(1);
        assertThat(postings.balance(acct)).isEqualTo(500);
    }

    @Test
    void malformedPayloadGoesToDlt() throws Exception {
        String marker = UUID.randomUUID().toString();
        send("ledger.commands", marker, "{\"eventId\":\"" + UUID.randomUUID()
                + "\",\"type\":\"LedgerPostRequested\",\"payload\":{},\"x\":\"" + marker + "\"}");
        send("ledger.commands", marker, "{\"type\":\"LedgerPostRequested\",\"payload\":{}}");

        var dlt = read("ledger.commands.DLT", null, 2);
        assertThat(dlt.stream().filter(r -> r.key().equals(marker))).hasSize(2);

        // the consumer is not stuck: a valid command afterwards is still processed
        UUID saga = UUID.randomUUID(), acct = UUID.randomUUID();
        send("ledger.commands", CASH_IN.toString(), mapper.writeValueAsString(postCmd(saga, CASH_IN, acct, 700)));
        assertThat(read("ledger.events", saga.toString(), 1)).hasSize(1);
    }
}
