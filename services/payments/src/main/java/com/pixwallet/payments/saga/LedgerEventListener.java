package com.pixwallet.payments.saga;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.messaging.inbox.Inbox;
import com.pixwallet.messaging.outbox.OutboxWriter;
import com.pixwallet.payments.transfer.TransferRepository;
import com.pixwallet.payments.transfer.TransferRepository.Transfer;
import com.pixwallet.payments.transfer.TransferStatus;
import java.util.HashMap;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Applies ledger outcomes to sagas. Inbox dedupe, the conditional status update, its side effects
 * (compensation) and the outgoing event commit together; the offset is committed only after that transaction.
 */
@Component
public class LedgerEventListener {

    private static final Logger log = LoggerFactory.getLogger(LedgerEventListener.class);

    private final TransferRepository transfers;
    private final OutboxWriter outbox;
    private final Inbox inbox;
    private final TransactionTemplate tx;
    private final JsonMapper mapper;
    private final SagaSideEffects sideEffects;

    public LedgerEventListener(TransferRepository transfers, OutboxWriter outbox, Inbox inbox, TransactionTemplate tx,
                               JsonMapper mapper, SagaSideEffects sideEffects) {
        this.transfers = transfers;
        this.outbox = outbox;
        this.inbox = inbox;
        this.tx = tx;
        this.mapper = mapper;
        this.sideEffects = sideEffects;
    }

    @KafkaListener(topics = KafkaConfig.LEDGER_EVENTS, groupId = "payments")
    public void onEvent(String value) {
        EventEnvelope env = mapper.readValue(value, EventEnvelope.class);
        if (env.eventId() == null || env.type() == null || env.payload() == null) {
            throw new IllegalArgumentException("malformed envelope");
        }
        JsonNode saga = env.payload().path("sagaId");
        if (!saga.isString()) throw new IllegalArgumentException("missing sagaId in " + env.type());
        UUID sagaId = UUID.fromString(saga.asString());
        var target = switch (env.type()) {
            case "LedgerPosted" -> TransferStatus.COMPLETED;
            case "LedgerRejected" -> TransferStatus.REJECTED_FUNDS;
            case "LedgerCancelled" -> TransferStatus.FAILED;
            default -> throw new IllegalArgumentException("unknown event type " + env.type());
        };
        String reason = switch (target) {
            case REJECTED_FUNDS -> env.payload().path("reason").asString("INSUFFICIENT_FUNDS");
            case FAILED -> "TIMEOUT";
            default -> null;
        };
        MDC.put("saga_id", sagaId.toString());
        MDC.put("transfer_id", sagaId.toString());
        try {
            tx.executeWithoutResult(s -> {
                if (!inbox.markProcessed("payments", env.eventId())) {
                    log.info("duplicate ledger event skipped type={} eventId={}", env.type(), env.eventId());
                    return;
                }
                transfers.finish(sagaId, target, reason).ifPresentOrElse(
                        t -> {
                            sideEffects.onTerminal(t);
                            emit(t, env);
                        },
                        () -> log.info("ledger event {} ignored: saga unknown or already terminal eventId={}",
                                env.type(), env.eventId()));
            });
        } finally {
            MDC.remove("saga_id");
            MDC.remove("transfer_id");
        }
    }

    private void emit(Transfer t, EventEnvelope cause) {
        String id = t.id().toString();
        var payload = new HashMap<String, Object>(); // chargeId is null for non-charge sagas
        payload.put("transferId", t.id());
        payload.put("kind", t.kind());
        payload.put("chargeId", t.chargeId());
        if (t.status() == TransferStatus.COMPLETED) {
            payload.put("payerAccountId", t.payerAccountId());
            payload.put("payeeAccountId", t.payeeAccountId());
            payload.put("amountCents", t.amountCents());
        } else {
            payload.put("status", t.status().name());
            payload.put("reason", t.failureReason());
        }
        EventEnvelope event = EventEnvelope.of(
                t.status() == TransferStatus.COMPLETED ? "TransferCompleted" : "TransferFailed", id, payload);
        outbox.enqueue(KafkaConfig.PAYMENTS_EVENTS, id, event);
        log.info("saga {} on {} eventId={}", t.status(), cause.type(), cause.eventId());
    }
}
