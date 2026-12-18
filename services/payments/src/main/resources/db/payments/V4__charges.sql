-- QR charges. Every status change is one conditional UPDATE (see ChargeRepository): 0 rows = lost the race.
CREATE TABLE charges (
    id                  UUID PRIMARY KEY,
    merchant_account_id UUID        NOT NULL,
    amount_cents        BIGINT      NOT NULL CHECK (amount_cents > 0),
    description         TEXT        NULL,
    status              TEXT        NOT NULL CHECK (status IN ('PENDING', 'PAYING', 'PAID', 'EXPIRED')),
    expires_at          TIMESTAMPTZ NOT NULL,
    br_code             TEXT        NOT NULL,
    paid_by_account_id  UUID        NULL,
    paying_transfer_id  UUID        NULL,
    refunded_cents      BIGINT      NOT NULL DEFAULT 0 CHECK (refunded_cents BETWEEN 0 AND amount_cents),
    created_at          TIMESTAMPTZ NOT NULL,
    version             BIGINT      NOT NULL DEFAULT 0
);

CREATE INDEX charges_merchant_idx ON charges (merchant_account_id, created_at DESC);
-- the expiry job only scans pending charges
CREATE INDEX charges_pending_expiry_idx ON charges (expires_at) WHERE status = 'PENDING';
