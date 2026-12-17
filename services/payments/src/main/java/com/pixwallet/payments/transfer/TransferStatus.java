package com.pixwallet.payments.transfer;

/** Saga states. Slices 2/3 insert LIMIT_RESERVED and FRAUD_* before POST_REQUESTED. */
public enum TransferStatus {
    POST_REQUESTED,
    CANCEL_REQUESTED,
    COMPLETED,
    REJECTED_FUNDS,
    FAILED
}
