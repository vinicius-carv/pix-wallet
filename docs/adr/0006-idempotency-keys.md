# ADR 0006: Idempotency keys

Status: accepted (slice 1)

## Context

Clients retry on timeouts and users double-click. Each money-moving POST must produce at most one transfer, and
a retry must see the original result.

## Options

- **Redis only** (`SET NX`). Fast, but Redis can lose data or be unavailable, and a lost key means a second debit.
- **Database row only.** Authoritative, but every replay hits Postgres.
- **Database row as authority + Redis read-through cache of completed responses.**
- **Natural idempotency** (client-chosen transfer id). Possible, but the key header is the industry norm
  and also covers requests whose body would otherwise differ.

## Decision

`Idempotency-Key` header (1 to 64 chars of `[A-Za-z0-9_-]`) is required on `POST /transfers` and `POST /deposits`;
missing or malformed returns `400`. The `idempotency_keys` table in the payments database (`key` primary key,
`request_hash`, `status`, stored response) decides every race.

Flow: `begin(key, hash)` first checks Redis, then inserts `IN_PROGRESS ... ON CONFLICT DO NOTHING`.
- Inserted: proceed.
- Existing, different hash: `422 IDEMPOTENCY_KEY_REUSED`.
- Existing `COMPLETED`: replay the stored status and body.
- Existing `IN_PROGRESS`: `409 IN_PROGRESS` (client retries later), unless the lock is older than 30 s, in which
  case one caller takes it over with a conditional update.

`complete()` must join the business transaction (`Propagation.MANDATORY`), so the stored response commits
atomically with the transfer and its outbox row. Redis is written after commit only; any Redis error falls back
to the database. The hash covers method, path and canonical JSON (sorted keys). Request validation (amount
range, header format) runs before `begin`, so an invalid request stores nothing and can be corrected under the same key.
When key resolution in accounts is inconclusive (503), the key is released with `abandon()`; definitive
rejections such as `404 PIX_KEY_NOT_FOUND` are stored and replayed.

## Consequences

- Retries are cheap and safe; a client can retry blindly.
- A crashed request holds `IN_PROGRESS` for up to 30 s before takeover. If it crashed after commit the row is `COMPLETED`.
- Keys are global rather than scoped per client (no authentication yet); scoping by account arrives with auth.
- Rows are never expired in slice 1.
- Redis TTL is 24 h; the database row outlives it.
