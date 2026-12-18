package com.pixwallet.payments.saga;

import com.pixwallet.messaging.EventEnvelope;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.TestComponent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

/** Plays the fraud service: approves every check unless the payer was told to be rejected or ignored. */
@TestComponent
public class FraudStub {

    private static final Set<UUID> REJECT = ConcurrentHashMap.newKeySet();
    private static final Set<UUID> SILENT = ConcurrentHashMap.newKeySet();
    private static final List<UUID> SEEN = new CopyOnWriteArrayList<>();

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper mapper = JsonMapper.builder().build();

    public FraudStub(@Qualifier("outboxKafkaTemplate") KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    public static void reject(UUID payer) { REJECT.add(payer); }

    public static void silence(UUID payer) { SILENT.add(payer); }

    /** Sagas this stub received a check for, including repeats. */
    public static List<UUID> seen() { return List.copyOf(SEEN); }

    public static void reset() {
        REJECT.clear();
        SILENT.clear();
        SEEN.clear();
    }

    @KafkaListener(topics = "fraud.commands", groupId = "fraud-stub")
    void onCommand(String value) throws Exception {
        var env = mapper.readValue(value, EventEnvelope.class);
        var p = env.payload();
        UUID saga = UUID.fromString(p.path("sagaId").asString());
        UUID payer = UUID.fromString(p.path("payerAccountId").asString());
        SEEN.add(saga);
        if (SILENT.contains(payer)) return;
        EventEnvelope reply = REJECT.contains(payer)
                ? EventEnvelope.of("FraudRejected", saga.toString(),
                        Map.of("sagaId", saga, "score", 100, "reasons", List.of("VELOCITY")))
                : EventEnvelope.of("FraudApproved", saga.toString(), Map.of("sagaId", saga, "score", 0));
        kafka.send("fraud.events", payer.toString(), mapper.writeValueAsString(reply)).get();
    }
}
