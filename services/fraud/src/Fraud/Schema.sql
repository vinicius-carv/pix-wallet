CREATE TABLE IF NOT EXISTS decisions (
    saga_id      UUID        PRIMARY KEY,
    payer        UUID        NOT NULL,
    payee        UUID        NOT NULL,
    kind         TEXT        NOT NULL,
    amount_cents BIGINT      NOT NULL,
    approved     BOOLEAN     NOT NULL,
    score        INT         NOT NULL,
    reasons      TEXT[]      NOT NULL,
    requested_at TIMESTAMPTZ NOT NULL,
    decided_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS decisions_payer_requested_idx ON decisions (payer, requested_at);

CREATE TABLE IF NOT EXISTS outbox (
    id         BIGSERIAL PRIMARY KEY,
    topic      TEXT        NOT NULL,
    msg_key    TEXT        NOT NULL,
    envelope   JSONB       NOT NULL,
    headers    JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at    TIMESTAMPTZ NULL
);
CREATE INDEX IF NOT EXISTS outbox_unsent_idx ON outbox (id) WHERE sent_at IS NULL;
