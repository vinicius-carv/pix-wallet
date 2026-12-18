CREATE TABLE notifications (
    id           UUID PRIMARY KEY,
    account_id   UUID        NOT NULL,
    type         TEXT        NOT NULL,
    amount_cents BIGINT      NOT NULL,
    transfer_id  UUID        NULL,
    charge_id    UUID        NULL,
    reason       TEXT        NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX notifications_account_idx ON notifications (account_id, created_at DESC);

CREATE TABLE webhook_endpoints (
    merchant_account_id UUID PRIMARY KEY,
    url                 TEXT        NOT NULL,
    secret              TEXT        NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- body is TEXT, not jsonb: the HMAC signature covers these exact bytes
CREATE TABLE webhook_deliveries (
    id                  UUID PRIMARY KEY,
    merchant_account_id UUID        NOT NULL,
    event_type          TEXT        NOT NULL,
    body                TEXT        NOT NULL,
    status              TEXT        NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'DELIVERED', 'DEAD', 'DISCARDED')),
    attempts            INT         NOT NULL DEFAULT 0,
    last_status_code    INT         NULL,
    last_error          TEXT        NULL,
    next_attempt_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    enqueued            BOOLEAN     NOT NULL DEFAULT FALSE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at        TIMESTAMPTZ NULL
);
CREATE INDEX webhook_deliveries_due_idx ON webhook_deliveries (next_attempt_at)
    WHERE status = 'PENDING' AND NOT enqueued;
CREATE INDEX webhook_deliveries_merchant_idx ON webhook_deliveries (merchant_account_id, created_at DESC);
