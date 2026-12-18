package com.pixwallet.payments.saga;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.messaging.outbox.OutboxWriter;
import com.pixwallet.payments.charge.ChargeRepository;
import com.pixwallet.payments.limit.NightLimitRepository;
import com.pixwallet.payments.transfer.TransferRepository.Transfer;
import com.pixwallet.payments.transfer.TransferStatus;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Compensation, follow-ups and the TransferCompleted/TransferFailed event of a saga's single terminal transition.
 * Called by the ledger and fraud listeners and the timeout scheduler inside their transaction, right after the
 * conditional update returned the transfer, so it runs exactly once per saga.
 */
@Component
public class SagaSideEffects {

    private static final Logger log = LoggerFactory.getLogger(SagaSideEffects.class);

    private final NightLimitRepository nightLimit;
    private final ChargeRepository charges;
    private final OutboxWriter outbox;

    public SagaSideEffects(NightLimitRepository nightLimit, ChargeRepository charges, OutboxWriter outbox) {
        this.nightLimit = nightLimit;
        this.charges = charges;
        this.outbox = outbox;
    }

    // Global lock order: transfer -> night_limit_usage -> charge (start transactions lock a charge only while it is PENDING).
    public void onTerminal(Transfer t) {
        compensate(t);
        emit(t);
    }

    private void compensate(Transfer t) {
        boolean completed = t.status() == TransferStatus.COMPLETED;
        if (!completed && t.limitWindow() != null) {
            nightLimit.release(t.payerAccountId(), t.limitWindow(), t.amountCents());
        }
        if ("REFUND".equals(t.kind()) && !completed) {
            // guarded release: a CHECK violation here would poison the listener
            if (!charges.releaseRefunded(t.chargeId(), t.amountCents())) {
                log.error("refund {} release would make charge {} negative", t.id(), t.chargeId());
            }
            return;
        }
        if (!"CHARGE_PAYMENT".equals(t.kind())) return;
        if (!completed) {
            if (!charges.backToPending(t.chargeId(), t.id())) log.warn("charge {} was not held by this saga", t.chargeId());
            return;
        }
        if (!charges.markPaid(t.chargeId(), t.id())) {
            // cannot happen while PAYING is only left through this saga; the ledger already moved the money
            log.error("charge {} not PAYING for its completed saga", t.chargeId());
            return;
        }
        String id = t.chargeId().toString();
        outbox.enqueue(KafkaConfig.PAYMENTS_EVENTS, id, EventEnvelope.of("ChargePaid", id, Map.of(
                "chargeId", t.chargeId(), "merchantAccountId", t.payeeAccountId(),
                "payerAccountId", t.payerAccountId(), "amountCents", t.amountCents())));
    }

    private void emit(Transfer t) {
        String id = t.id().toString();
        var payload = new HashMap<String, Object>(); // chargeId is null for non-charge sagas
        payload.put("transferId", t.id());
        payload.put("kind", t.kind());
        payload.put("chargeId", t.chargeId());
        payload.put("payerAccountId", t.payerAccountId());
        payload.put("payeeAccountId", t.payeeAccountId());
        payload.put("amountCents", t.amountCents());
        boolean completed = t.status() == TransferStatus.COMPLETED;
        if (!completed) {
            payload.put("status", t.status().name());
            payload.put("reason", t.failureReason());
        }
        outbox.enqueue(KafkaConfig.PAYMENTS_EVENTS, id,
                EventEnvelope.of(completed ? "TransferCompleted" : "TransferFailed", id, payload));
    }
}
