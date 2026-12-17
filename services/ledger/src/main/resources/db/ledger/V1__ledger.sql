CREATE TABLE balances (
    account_id     UUID PRIMARY KEY,
    balance_cents  BIGINT  NOT NULL DEFAULT 0,
    allow_negative BOOLEAN NOT NULL DEFAULT FALSE,
    version        BIGINT  NOT NULL DEFAULT 0,
    CHECK (allow_negative OR balance_cents >= 0)
);

CREATE TABLE postings (
    id         UUID PRIMARY KEY,
    saga_id    UUID NOT NULL UNIQUE,
    status     TEXT NOT NULL CHECK (status IN ('POSTED', 'REJECTED', 'CANCELLED')),
    reason     TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE entries (
    id           BIGSERIAL PRIMARY KEY,
    posting_id   UUID   NOT NULL REFERENCES postings (id),
    account_id   UUID   NOT NULL,
    amount_cents BIGINT NOT NULL
);
CREATE INDEX entries_posting_idx ON entries (posting_id);
CREATE INDEX entries_account_idx ON entries (account_id);
