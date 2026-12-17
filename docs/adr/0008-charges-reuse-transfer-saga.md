# ADR 0008: Charge payments and refunds reuse the transfer saga

Status: accepted (slice 2)

## Context

Slice 2 adds QR charges (a merchant asks for an amount, a person pays it) and refunds (the merchant returns
part or all of it). Both move money between two accounts, so both need what a transfer already has:
idempotency, an outbox command to the ledger, the timeout and cancel protocol, and a terminal status the
client can read. A charge also has its own lifecycle (`PENDING`, `PAYING`, `PAID`, `EXPIRED`) that must not
let two payers pay it, and must not let a payment and the expiry both win.

## Options

- **A separate saga per feature** (charge-payment saga, refund saga, each with its own table and listener).
  Clear on paper, but duplicates the delicate part (ledger replies, retries, cancel, inbox) three times.
- **A charge service that owns the money movement.** Moves a second saga-like state machine next to the
  ledger path and adds a service hop, for a feature that is just "a transfer with a reason".
- **Reuse the transfer saga; model the charge as a small state machine around it.** The saga row gets a
  `kind` (`CHARGE_PAYMENT`, `REFUND`) and a nullable `charge_id`; the charge row has its own conditional
  updates.

## Decision

Option three. A charge payment is a `transfers` row of kind `CHARGE_PAYMENT` and a refund one of kind `REFUND`,
both with `charge_id`, running through exactly the same path as a transfer: one start transaction writes the
saga row, the `LedgerPostRequested` outbox row and the stored idempotent response; the ledger answers on
`ledger.events`; `LedgerEventListener` finishes the saga with one conditional update. The ledger is unchanged:
a refund is an ordinary posting from the merchant to the original payer under a new saga id.

The charge is kept consistent by hooking the saga's start and end:

- At start, a guard runs inside the start transaction. For a payment it is `ChargeRepository#markPaying`
  (`PENDING` to `PAYING` where `status='PENDING' AND expires_at > now`); for a refund it is the reservation
  under `SELECT ... FOR UPDATE` (see [architecture.md](../architecture.md#refunds)). If the guard refuses, the
  start transaction is rolled back and only the refusal is stored for the idempotency key.
- At the end, `SagaSideEffects#onTerminal` runs in the listener's transaction, right after the single
  conditional `finish`: a completed payment becomes `PAID` (and enqueues `ChargePaid`); any other end puts the
  charge back to `PENDING` and releases the night-limit reservation; a refund that does not complete releases
  its reserved cents. Because the inbox and the conditional `finish` make the terminal transition happen once,
  so do these effects.

Every charge transition is one `UPDATE ... WHERE id=? AND status=?` (plus `paying_transfer_id` and, for
payment, the time condition). Zero rows means this caller lost the race; there is no read-then-write.

## Consequences

- No new messaging path: delivery guarantees, the cancel protocol ([ADR 0007](0007-post-cancel-resolution.md))
  and idempotency ([ADR 0006](0006-idempotency-keys.md)) apply to charges and refunds for free.
- A charge held in `PAYING` is released only by the saga that holds it (`paying_transfer_id`), so a stale reply
  from another saga cannot move it.
- A payment that is stuck in `CANCEL_REQUESTED` keeps the charge `PAYING` until the ledger resolves it; the
  charge cannot be paid twice meanwhile, and it is not expired (expiry only touches `PENDING`). This favours
  safety over availability of that one charge.
- Because the charge update and the ledger posting are in different databases, "the ledger posted but the
  charge update is lost" is prevented only by running the update in the same transaction as the saga's finish.
  `ChargeRepository#markPaid` returning false (called from `SagaSideEffects`) is logged, not retried; it cannot happen while only the holding
  saga leaves `PAYING` (no metric for it until slice 4).
- Rejected refunds and payments show up as ordinary terminal statuses (`REJECTED_FUNDS`, `FAILED`) on the
  transfer; there are no refund-specific events in this slice (`TransferCompleted` and `TransferFailed` carry
  `kind` and `chargeId`).
- The start path is now shared by three kinds and takes a guard; the cost is one more parameter in
  `TransferService#start`.
