package com.pixwallet.payments.charge;

import com.pixwallet.payments.charge.ChargeRepository.Charge;
import com.pixwallet.payments.idempotency.IdempotencyService;
import com.pixwallet.payments.idempotency.StoredResponse;
import com.pixwallet.payments.transfer.TransferService;
import java.util.UUID;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;

/**
 * Partial refunds of a PAID charge: an ordinary saga merchant → original payer. The amount is reserved on the
 * charge row under its lock, in the saga's start transaction; a failed refund saga releases it (SagaSideEffects).
 */
@Service
public class RefundService {

    private final TransferService saga;
    private final ChargeRepository charges;

    public RefundService(TransferService saga, ChargeRepository charges) {
        this.saga = saga;
        this.charges = charges;
    }

    public StoredResponse refund(String key, UUID chargeId, JsonNode body) {
        StoredResponse invalid = saga.validate(key, body);
        if (invalid != null) return invalid;
        long amount = body.path("amountCents").asLong();

        return saga.idempotent(key, IdempotencyService.requestHash("POST", "/charges/" + chargeId + "/refunds", body), () -> {
            // PAID is final and fixes merchant and payer, so this read only picks the parties; the bound is
            // decided again under the row lock below
            var known = charges.find(chargeId);
            if (known.isEmpty()) return saga.store(key, saga.error(404, "CHARGE_NOT_FOUND", "Charge not found"));
            if (known.get().status() != ChargeStatus.PAID) return saga.store(key, notRefundable());
            Charge c = known.get();
            return saga.start(key, "REFUND", c.merchantAccountId(), c.paidByAccountId(), amount, chargeId, false,
                    (transferId, now) -> {
                        Charge locked = charges.lockForRefund(chargeId).orElseThrow();
                        if (locked.status() != ChargeStatus.PAID) return notRefundable();
                        if (locked.refundedCents() + amount > locked.amountCents()) {
                            return saga.error(422, "REFUND_EXCEEDS_PAID", "Refunds would exceed the paid amount");
                        }
                        charges.addRefunded(chargeId, amount);
                        return null;
                    });
        });
    }

    private StoredResponse notRefundable() {
        return saga.error(422, "CHARGE_NOT_REFUNDABLE", "Only paid charges can be refunded");
    }
}
