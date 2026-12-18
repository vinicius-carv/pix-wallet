package com.pixwallet.payments.saga;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.messaging.inbox.Inbox;
import com.pixwallet.messaging.outbox.OutboxWriter;
import com.pixwallet.payments.transfer.TransferRepository;
import com.pixwallet.payments.transfer.TransferService;
import com.pixwallet.payments.transfer.TransferStatus;
import java.time.Duration;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Applies fraud verdicts to sagas in FRAUD_PENDING. Inbox dedupe, the conditional status update and its follow-up
 * (the first ledger command, or the rejection's compensation) commit together. A verdict for a saga that already
 * left FRAUD_PENDING (late or duplicate) updates 0 rows and is ignored.
 */
@Component
public class FraudEventListener {

    private static final Logger log = LoggerFactory.getLogger(FraudEventListener.class);

    private final TransferRepository transfers;
    private final OutboxWriter outbox;
    private final Inbox inbox;
    private final TransactionTemplate tx;
    private final JsonMapper mapper;
    private final SagaSideEffects sideEffects;
    private final Duration retryAfter;

    public FraudEventListener(TransferRepository transfers, OutboxWriter outbox, Inbox inbox, TransactionTemplate tx,
                              JsonMapper mapper, SagaSideEffects sideEffects,
                              @Value("${saga.retry-after:5s}") Duration retryAfter) {
        this.transfers = transfers;
        this.outbox = outbox;
        this.inbox = inbox;
        this.tx = tx;
        this.mapper = mapper;
        this.sideEffects = sideEffects;
        this.retryAfter = retryAfter;
    }

    @KafkaListener(topics = KafkaConfig.FRAUD_EVENTS, groupId = "payments-fraud")
    public void onEvent(String value) {
        EventEnvelope env = mapper.readValue(value, EventEnvelope.class);
        if (env.eventId() == null || env.type() == null || env.payload() == null) {
            throw new IllegalArgumentException("malformed envelope");
        }
        JsonNode saga = env.payload().path("sagaId");
        if (!saga.isString()) throw new IllegalArgumentException("missing sagaId in " + env.type());
        UUID sagaId = UUID.fromString(saga.asString());
        boolean approved = switch (env.type()) {
            case "FraudApproved" -> true;
            case "FraudRejected" -> false;
            default -> throw new IllegalArgumentException("unknown event type " + env.type());
        };
        MDC.put("saga_id", sagaId.toString());
        MDC.put("transfer_id", sagaId.toString());
        try {
            tx.executeWithoutResult(s -> {
                if (!inbox.markProcessed("payments", env.eventId())) {
                    log.info("duplicate fraud event skipped type={} eventId={}", env.type(), env.eventId());
                    return;
                }
                var moved = approved
                        ? transfers.approveFraud(sagaId, retryAfter)
                        : transfers.finishFraud(sagaId, TransferStatus.REJECTED_FRAUD, "FRAUD_SUSPECTED");
                moved.ifPresentOrElse(t -> {
                    if (approved) {
                        // key = debit account, like every ledger command of this payer
                        outbox.enqueue(KafkaConfig.LEDGER_COMMANDS, t.payerAccountId().toString(),
                                TransferService.postRequested(t.id(), t.payerAccountId(), t.payeeAccountId(), t.amountCents()));
                    } else {
                        sideEffects.onTerminal(t);
                    }
                    log.info("saga {} on {} eventId={}", t.status(), env.type(), env.eventId());
                }, () -> log.info("fraud event {} ignored: saga unknown or no longer FRAUD_PENDING eventId={}",
                        env.type(), env.eventId()));
            });
        } finally {
            MDC.remove("saga_id");
            MDC.remove("transfer_id");
        }
    }
}
