# ADR 0005: Money as `long` centavos

Status: accepted (slice 1)

## Context

BRL has two decimal places. Binary floating point cannot represent most decimal amounts exactly, and payment
systems must not round implicitly.

## Options

- **`double`/`float`.** Rejected: representation error.
- **`BigDecimal`/`NUMERIC`.** Exact, but needs scale and rounding rules everywhere and invites accidental scale mismatches.
- **Integer minor units (`long` centavos, `BIGINT`).** Exact, fast, trivial to compare and sum; no fractions of a centavo exist.

## Decision

All money is `long amountCents` in BRL: HTTP bodies, database columns (`BIGINT`), events. No `double` or
`BigDecimal` in the domain. The API accepts only integral JSON numbers for `amountCents` so a fractional value
is rejected (`400 INVALID_AMOUNT`) instead of being truncated into a different amount. Range is 1 to
10,000,000,000 cents (R$ 100 million), far below `Long.MAX_VALUE`, so sums cannot overflow in practice.

## Consequences

- Clients and docs must say "cents"; the field name carries the unit.
- Anything that needs fractions (interest, FX) would need a new decision; not in scope.
- Display formatting is a front-end concern.
- Only BRL exists; a currency field would be an additive change.
