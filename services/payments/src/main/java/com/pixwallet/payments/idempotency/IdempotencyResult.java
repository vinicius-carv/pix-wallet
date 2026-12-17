package com.pixwallet.payments.idempotency;

public sealed interface IdempotencyResult {
    /** Caller owns the key and must run the business logic, then complete() or abandon(). */
    record Proceed() implements IdempotencyResult {}
    /** Same key and request already completed: return the stored response. */
    record Replay(StoredResponse response) implements IdempotencyResult {}
    /** Same key is being processed by another request (maps to 409 IN_PROGRESS). */
    record InProgress() implements IdempotencyResult {}
    /** Same key reused with a different request (maps to 422 IDEMPOTENCY_KEY_REUSED). */
    record HashMismatch() implements IdempotencyResult {}
}
