# ADR 0009: Night limit as a reservation under a row lock

Status: accepted (slice 2)

## Context

Brazilian PIX rules limit transfers made at night (20:00 to 06:00); this project models it as R$ 1.000,00 per
person per night window, applied to `TRANSFER` and `CHARGE_PAYMENT` and never to deposits, refunds or merchant
payers. Concurrent requests from the same payer must not exceed it, even when they arrive in the same
millisecond, and a transfer that fails must give its share back.

## Options

- **Sum the payer's night transfers, then insert** (check-then-act). Two concurrent requests both read the same
  sum and both pass.
- **Serializable transactions.** Correct, but retries and aborts surface as errors to clients, and the
  guarantee is hidden in isolation settings.
- **Counter in the ledger.** The ledger would need to know about night rules, windows and kinds.
- **A reservation row per (payer, window) in payments, locked with `FOR UPDATE`.** The limit is decided where
  the saga starts and released where the saga ends.

## Decision

Table `night_limit_usage(account_id, window_start, reserved_cents)` with `CHECK (reserved_cents >= 0)`.
`NightLimitRepository#reserve` upserts the row at 0, runs `SELECT ... FOR UPDATE` and adds the amount only if
`reserved + amount <= limit` (100_000 cents, configurable as `night-limit.cents`). It runs in the same
transaction as the saga row, the outbox command and the stored idempotent response, so a reservation exists if
and only if its saga exists.

The window key is the local date (`America/Sao_Paulo`) of the 20:00 that opens it (`NightWindow#of`): 23:59 on
the 17th and 05:59 on the 18th are both window 17th; 06:00 to 19:59 belong to no window and are unlimited. The
decision uses the saga's creation time from the injected `java.time.Clock`, never `Instant.now()` or the
database clock, so tests move time and the answer for a request does not depend on how long it waited.

If the reservation is refused, no saga row and no outbox row are written; the answer is a synchronous,
idempotently stored `422 NIGHT_LIMIT_EXCEEDED`. The same key replays the same 422 even after the window
closes, as with any stored refusal. There is therefore no `LIMIT_RESERVED` saga status and no `REJECTED_LIMIT`
row (the spec lists them; slice 3 can add them if the fraud check splits creating a saga from posting it).

The saga row stores `limit_window` only when it reserved. When a saga ends in any status other than
`COMPLETED` (rejected for funds, or failed), `SagaSideEffects#onTerminal` calls `release` for exactly that
amount and window; completed sagas keep their reservation.

## Consequences

- Concurrent requests serialize on one row per payer and window; others are not blocked. 20 concurrent requests
  of R$ 70,00 give 14 accepted and 6 refused, with 98_000 reserved (`NightLimitIT#concurrentTransfersNeverExceedLimit`).
- A failed transfer returns its share exactly once (inbox plus conditional `finish`), tested with a duplicate
  rejection event (`NightLimitIT#failedSagaReleasesReservation`).
- The limit counts attempts in flight, not just completed money: a transfer that will later be rejected still
  holds its share until the saga ends. This is deliberately conservative.
- A refused request can leave nothing behind (the start transaction is rolled back), so refusals do not
  accumulate rows.
- The window boundaries and the zone are fixed by configuration; daylight saving is handled by `java.time` (Brazil
  has not used it since 2019, but the code does not assume that).
- Changing the limit while sagas are in flight is safe: only `reserve` reads it.
