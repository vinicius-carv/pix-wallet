package com.pixwallet.payments.saga;

import com.pixwallet.payments.limit.NightLimitRepository;
import com.pixwallet.payments.transfer.TransferRepository.Transfer;
import com.pixwallet.payments.transfer.TransferStatus;
import org.springframework.stereotype.Component;

/**
 * Compensation and follow-ups of a saga's single terminal transition. Called by the ledger listener inside
 * its transaction, right after {@code finish(...)} returned the transfer, so it runs exactly once per saga.
 */
@Component
public class SagaSideEffects {

    private final NightLimitRepository nightLimit;

    public SagaSideEffects(NightLimitRepository nightLimit) {
        this.nightLimit = nightLimit;
    }

    public void onTerminal(Transfer t) {
        if (t.status() != TransferStatus.COMPLETED && t.limitWindow() != null) {
            nightLimit.release(t.payerAccountId(), t.limitWindow(), t.amountCents());
        }
    }
}
