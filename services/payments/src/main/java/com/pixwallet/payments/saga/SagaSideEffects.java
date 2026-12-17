package com.pixwallet.payments.saga;

import com.pixwallet.messaging.EventEnvelope;
import com.pixwallet.messaging.outbox.OutboxWriter;
import com.pixwallet.payments.charge.ChargeRepository;
import com.pixwallet.payments.limit.NightLimitRepository;
import com.pixwallet.payments.transfer.TransferRepository.Transfer;
import com.pixwallet.payments.transfer.TransferStatus;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Compensation and follow-ups of a saga's single terminal transition. Called by the ledger listener inside
 * its transaction, right after {@code finish(...)} returned the transfer, so it runs exactly once per saga.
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
}
