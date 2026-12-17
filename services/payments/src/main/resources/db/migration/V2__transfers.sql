-- One row per saga (saga id = transfer id). Slices 2/3 add LIMIT_RESERVED / FRAUD_* statuses.
CREATE TABLE transfers (
    id               UUID PRIMARY KEY,
    kind             TEXT        NOT NULL CHECK (kind IN ('TRANSFER', 'DEPOSIT')),
    payer_account_id UUID        NOT NULL,
    payee_account_id UUID        NOT NULL,
    amount_cents     BIGINT      NOT NULL CHECK (amount_cents > 0),
    status           TEXT        NOT NULL CHECK (status IN
                         ('POST_REQUESTED', 'CANCEL_REQUESTED', 'COMPLETED', 'REJECTED_FUNDS', 'FAILED')),
    attempts         INT         NOT NULL DEFAULT 1,
    next_attempt_at  TIMESTAMPTZ NOT NULL,
    failure_reason   TEXT        NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    version          BIGINT      NOT NULL DEFAULT 0,
    -- the ledger drops debit == credit posts, so it must never be requested
    CHECK (payer_account_id <> payee_account_id)
);

-- the timeout scheduler only scans non-terminal sagas
CREATE INDEX transfers_due_idx ON transfers (next_attempt_at)
    WHERE status IN ('POST_REQUESTED', 'CANCEL_REQUESTED');
