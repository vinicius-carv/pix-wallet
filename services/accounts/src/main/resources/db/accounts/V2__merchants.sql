ALTER TABLE accounts ALTER COLUMN cpf DROP NOT NULL;
ALTER TABLE accounts ADD COLUMN cnpj CHAR(14) NULL;
ALTER TABLE accounts ADD CONSTRAINT accounts_cnpj_uk UNIQUE (cnpj);
ALTER TABLE accounts ADD CONSTRAINT accounts_type_doc_ck CHECK (
    (type = 'PERSON' AND cpf IS NOT NULL AND cnpj IS NULL)
 OR (type = 'MERCHANT' AND cnpj IS NOT NULL AND cpf IS NULL));
CREATE INDEX accounts_created_idx ON accounts (created_at DESC, id DESC);
