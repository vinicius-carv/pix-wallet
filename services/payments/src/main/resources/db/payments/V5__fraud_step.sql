-- Fraud check before any ledger command: FRAUD_PENDING -> POST_REQUESTED | REJECTED_FRAUD | FAILED (FRAUD_TIMEOUT).
ALTER TABLE transfers DROP CONSTRAINT transfers_status_check;
ALTER TABLE transfers ADD CONSTRAINT transfers_status_check CHECK (status IN
    ('FRAUD_PENDING', 'POST_REQUESTED', 'CANCEL_REQUESTED', 'COMPLETED', 'REJECTED_FUNDS', 'REJECTED_FRAUD', 'FAILED'));

DROP INDEX transfers_due_idx;
CREATE INDEX transfers_due_idx ON transfers (next_attempt_at)
    WHERE status IN ('FRAUD_PENDING', 'POST_REQUESTED', 'CANCEL_REQUESTED');
