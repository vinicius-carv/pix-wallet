-- Night-limit reservations per PERSON payer per night window (window_start = local date of the opening 20:00).
CREATE TABLE night_limit_usage (
    account_id     UUID   NOT NULL,
    window_start   DATE   NOT NULL,
    reserved_cents BIGINT NOT NULL CHECK (reserved_cents >= 0),
    version        BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (account_id, window_start)
);

-- limit_window: set only when the saga reserved night limit, so compensation knows what to release
ALTER TABLE transfers
    ADD COLUMN limit_window DATE NULL,
    ADD COLUMN charge_id    UUID NULL,
    DROP CONSTRAINT transfers_kind_check,
    ADD CONSTRAINT transfers_kind_check CHECK (kind IN ('TRANSFER', 'DEPOSIT', 'CHARGE_PAYMENT', 'REFUND'));

-- transfer history: keyset pages per account, newest first, on either side of the transfer
CREATE INDEX transfers_payer_history_idx ON transfers (payer_account_id, created_at DESC, id DESC);
CREATE INDEX transfers_payee_history_idx ON transfers (payee_account_id, created_at DESC, id DESC);
