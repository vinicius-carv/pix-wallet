package com.pixwallet.payments.saga;

import com.pixwallet.messaging.outbox.OutboxWriter;
import com.pixwallet.payments.transfer.TransferRepository;
import com.pixwallet.payments.transfer.TransferService;
import com.pixwallet.payments.transfer.TransferStatus;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Re-drives sagas whose fraud or ledger reply is overdue. Re-emitting is safe because the ledger answers a repeated
 * saga with its existing outcome. A saga with a ledger command in flight is never failed here: after max attempts
 * it asks the ledger to cancel, and only the ledger's LedgerCancelled reply fails it (a late post wins over a
 * timeout). A FRAUD_PENDING saga has no ledger command, so after max attempts it is failed here (FRAUD_TIMEOUT).
 */
@Component
public class SagaTimeoutScheduler {

    private static final Logger log = LoggerFactory.getLogger(SagaTimeoutScheduler.class);
    private static final int BATCH = 100;

    private final TransferRepository transfers;
    private final OutboxWriter outbox;
    private final TransactionTemplate tx;
    private final Duration retryAfter;
    private final int maxAttempts;
    private final SagaSideEffects sideEffects;

    public SagaTimeoutScheduler(TransferRepository transfers, OutboxWriter outbox, TransactionTemplate tx,
                                SagaSideEffects sideEffects,
                                @Value("${saga.retry-after:5s}") Duration retryAfter,
                                @Value("${saga.max-attempts:3}") int maxAttempts) {
        this.transfers = transfers;
        this.outbox = outbox;
        this.tx = tx;
        this.retryAfter = retryAfter;
        this.maxAttempts = maxAttempts;
        this.sideEffects = sideEffects;
    }

    @Scheduled(fixedDelay = 1000)
    public void tick() {
        try {
            // locks, status changes and re-emitted commands commit together; SKIP LOCKED lets replicas share the work
            tx.executeWithoutResult(s -> transfers.lockDue(BATCH).forEach(this::redrive));
        } catch (RuntimeException e) {
            log.warn("saga timeout pass failed, retrying next tick: {}", e.toString());
        }
    }

    /** No ledger command exists yet: ask fraud again, and fail the saga (no money moved) once attempts run out. */
    private void redriveFraud(TransferRepository.Transfer t, String key) {
        if (t.attempts() < maxAttempts) {
            outbox.enqueue(KafkaConfig.FRAUD_COMMANDS, key, TransferService.fraudCheckRequested(
                    t.id(), t.kind(), t.payerAccountId(), t.payeeAccountId(), t.amountCents(), t.createdAt()));
            transfers.reschedule(t.id(), TransferStatus.FRAUD_PENDING, t.attempts() + 1, retryAfter);
            log.info("fraud reply overdue, check re-emitted attempt={}", t.attempts() + 1);
        } else {
            transfers.finishFraud(t.id(), TransferStatus.FAILED, "FRAUD_TIMEOUT").ifPresent(failed -> {
                sideEffects.onTerminal(failed);
                log.warn("fraud reply overdue after {} attempts, saga failed", t.attempts());
            });
        }
    }

    private void redrive(TransferRepository.Transfer t) {
        MDC.put("saga_id", t.id().toString());
        MDC.put("transfer_id", t.id().toString());
        try {
            String key = t.payerAccountId().toString();
            if (t.status() == TransferStatus.FRAUD_PENDING) {
                redriveFraud(t, key);
                return;
            }
            if (t.status() == TransferStatus.POST_REQUESTED && t.attempts() < maxAttempts) {
                outbox.enqueue(KafkaConfig.LEDGER_COMMANDS, key, TransferService.postRequested(
                        t.id(), t.payerAccountId(), t.payeeAccountId(), t.amountCents()));
                transfers.reschedule(t.id(), TransferStatus.POST_REQUESTED, t.attempts() + 1, retryAfter);
                log.info("ledger reply overdue, post re-emitted attempt={}", t.attempts() + 1);
            } else {
                outbox.enqueue(KafkaConfig.LEDGER_COMMANDS, key, TransferService.cancelRequested(t.id()));
                transfers.reschedule(t.id(), TransferStatus.CANCEL_REQUESTED, t.attempts(), retryAfter);
                log.warn("ledger reply overdue after {} attempts, cancel requested", t.attempts());
            }
        } finally {
            MDC.remove("saga_id");
            MDC.remove("transfer_id");
        }
    }
}
