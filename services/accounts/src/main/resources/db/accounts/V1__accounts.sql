CREATE TABLE accounts (
    id          UUID PRIMARY KEY,
    holder_name TEXT        NOT NULL,
    cpf         CHAR(11)    NOT NULL,
    type        TEXT        NOT NULL DEFAULT 'PERSON',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT accounts_cpf_uk UNIQUE (cpf)
);

CREATE TABLE pix_keys (
    id         UUID PRIMARY KEY,
    account_id UUID        NOT NULL REFERENCES accounts (id),
    key_type   TEXT        NOT NULL CHECK (key_type IN ('CPF', 'EMAIL', 'PHONE', 'RANDOM')),
    key_value  TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pix_keys_value_uk UNIQUE (key_value)
);
CREATE INDEX pix_keys_account_idx ON pix_keys (account_id);
