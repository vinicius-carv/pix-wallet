package com.pixwallet.payments.transfer;

/** Saga states. TRANSFER and CHARGE_PAYMENT start in FRAUD_PENDING; the other kinds start in POST_REQUESTED. */
public enum TransferStatus {
    FRAUD_PENDING,
    POST_REQUESTED,
    CANCEL_REQUESTED,
    COMPLETED,
    REJECTED_FUNDS,
    REJECTED_FRAUD,
    FAILED
}
