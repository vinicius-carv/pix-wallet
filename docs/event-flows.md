# Event flows (slice 2)

## Topics

| Topic | Producer | Consumers | Key | Types |
|---|---|---|---|---|
| `ledger.commands` | payments | ledger | debit account id | `LedgerPostRequested`, `LedgerCancelRequested` |
| `ledger.events` | ledger | payments | saga id | `LedgerPosted`, `LedgerRejected`, `LedgerCancelled` |
| `payments.events` | payments | none yet (slice 3+) | transfer id (charge id for charge events) | `TransferCompleted`, `TransferFailed`, `ChargePaid`, `ChargeExpired` |
| `ledger.commands.DLT` | ledger error handler | none (manual) | original | poison commands |
| `ledger.events.DLT` | payments error handler | none (manual) | original | poison ledger events |

All topics have 6 partitions, 1 replica (local). Every record is the JSON envelope
`{eventId, type, schemaVersion, aggregateId, occurredAt, payload}`; a `traceparent` header is
copied from the outbox `headers` column when present (filled in slice 4).

Keying `ledger.commands` by the debit account keeps all commands for one payer ordered on one
partition. In particular the `LedgerPostRequested` for a saga always precedes its
`LedgerCancelRequested` ([ADR 0007](adr/0007-post-cancel-resolution.md)). Correctness does not depend on
this: ledger locks do ([ADR 0004](adr/0004-ledger-lock-ordering.md)).

## Payloads

| Type | Payload |
|---|---|
| `LedgerPostRequested` | `{sagaId, debitAccountId, creditAccountId, amountCents}` |
| `LedgerCancelRequested` | `{sagaId}` |
| `LedgerPosted` | `{sagaId, postingId}` |
| `LedgerRejected` | `{sagaId, reason}` (`INSUFFICIENT_FUNDS`) |
| `LedgerCancelled` | `{sagaId}` |
| `TransferCompleted` | `{transferId, kind, chargeId, payerAccountId, payeeAccountId, amountCents}` (`chargeId` nullable) |
| `TransferFailed` | `{transferId, kind, chargeId, status, reason}` |
| `ChargePaid` | `{chargeId, merchantAccountId, payerAccountId, amountCents}` |
| `ChargeExpired` | `{chargeId}` |

The saga id is the transfer id. A deposit is a transfer from the cash-in account; before it starts, payments checks
that the target account exists (`GET /accounts/{id}` on accounts) and answers `404 ACCOUNT_NOT_FOUND` otherwise.

## Saga state machine (payments)

```mermaid
stateDiagram-v2
    [*] --> POST_REQUESTED: POST /transfers or /deposits (202)
    POST_REQUESTED --> POST_REQUESTED: no reply after retry-after, attempts < max: re-emit post
    POST_REQUESTED --> CANCEL_REQUESTED: attempts exhausted: ask ledger to cancel
    CANCEL_REQUESTED --> CANCEL_REQUESTED: still no reply: re-send cancel (no cap)
    POST_REQUESTED --> COMPLETED: LedgerPosted
    POST_REQUESTED --> REJECTED_FUNDS: LedgerRejected
    CANCEL_REQUESTED --> COMPLETED: LedgerPosted (post won the race)
    CANCEL_REQUESTED --> FAILED: LedgerCancelled (reason TIMEOUT)
    CANCEL_REQUESTED --> REJECTED_FUNDS: LedgerRejected
    COMPLETED --> [*]
    REJECTED_FUNDS --> [*]
    FAILED --> [*]
```

Defaults: `saga.retry-after=5s`, `saga.max-attempts=3` (the first emission counts as attempt 1, so
the post is sent up to 3 times). Terminal states ignore later ledger replies: the update is
conditional on the status being `POST_REQUESTED` or `CANCEL_REQUESTED`. Charge payments and refunds run through this same machine (kind `CHARGE_PAYMENT` / `REFUND`). The night limit
adds no state: a refused reservation is a stored 422 before any saga row exists ([ADR 0009](adr/0009-night-limit-reservation.md)).
Slice 3 may insert fraud states before `POST_REQUESTED`.

## Sequence: transfer success

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant P as payments
    participant A as accounts
    participant K as Kafka
    participant L as ledger
    C->>P: POST /transfers (Idempotency-Key)
    P->>A: GET /pix-keys/{value}
    A-->>P: accountId
    Note over P: one DB tx: transfers row (POST_REQUESTED),<br/>outbox LedgerPostRequested, idempotency COMPLETED
    P-->>C: 202 {transferId, POST_REQUESTED}
    P->>K: relay publishes LedgerPostRequested (key = payer)
    K->>L: LedgerPostRequested
    Note over L: one DB tx: inbox mark, lock balances in id order,<br/>postings POSTED, 2 entries, outbox LedgerPosted
    L->>K: relay publishes LedgerPosted (key = saga id)
    K->>P: LedgerPosted
    Note over P: one DB tx: inbox mark, transfers COMPLETED,<br/>outbox TransferCompleted
    P->>K: relay publishes TransferCompleted
    C->>P: GET /transfers/{id}
    P-->>C: 200 status COMPLETED
```

## Sequence: insufficient funds

A payer that never received money has no balance row; the ledger treats that as balance 0, so the
result is the same: `REJECTED_FUNDS`, not an error.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant P as payments
    participant K as Kafka
    participant L as ledger
    C->>P: POST /transfers
    P-->>C: 202 POST_REQUESTED
    P->>K: LedgerPostRequested
    K->>L: LedgerPostRequested
    Note over L: balance - amount < 0 and account not cash-in:<br/>postings row REJECTED (INSUFFICIENT_FUNDS), no entries
    L->>K: LedgerRejected {reason: INSUFFICIENT_FUNDS}
    K->>P: LedgerRejected
    Note over P: transfers REJECTED_FUNDS, outbox TransferFailed
    C->>P: GET /transfers/{id}
    P-->>C: status REJECTED_FUNDS, failureReason INSUFFICIENT_FUNDS
```

The rejection is recorded in `postings` with the saga id, so a re-delivered or re-emitted post gets
the same answer.

## Sequence: timeout, cancel and the late-post race

The scheduler (`SagaTimeoutScheduler`, every second) re-emits the post while `attempts < max-attempts`,
then switches to `CANCEL_REQUESTED` and sends `LedgerCancelRequested`. Payments never marks a saga
`FAILED` on its own; only the ledger's `LedgerCancelled` does that. The ledger resolves post versus
cancel through the single `postings` row per saga: first writer wins, the other command is answered
with the existing outcome.

```mermaid
sequenceDiagram
    autonumber
    participant P as payments
    participant K as Kafka (ledger.commands, same partition)
    participant L as ledger
    P->>K: LedgerPostRequested (attempt 1)
    Note over L: ledger down or slow: no reply
    P->>K: LedgerPostRequested (attempt 2, new eventId)
    P->>K: LedgerPostRequested (attempt 3, new eventId)
    P->>K: LedgerCancelRequested (status CANCEL_REQUESTED, re-sent every retry-after)
    alt cancel is processed first (post never reached the ledger, e.g. dead-lettered)
        K->>L: LedgerCancelRequested
        Note over L: postings row CANCELLED, no entries
        L->>P: LedgerCancelled
        Note over P: FAILED (reason TIMEOUT), no debit
        K->>L: late LedgerPostRequested
        Note over L: row exists: answered with CANCELLED, no money moves
    else post is processed first (normal after a ledger restart: it is earlier on the partition)
        K->>L: LedgerPostRequested
        Note over L: postings row POSTED, 2 entries
        L->>P: LedgerPosted
        Note over P: COMPLETED, exactly one debit
        K->>L: LedgerCancelRequested
        Note over L: row exists: answered with POSTED (cancel is a no-op)
        L->>P: LedgerPosted again (ignored, saga already terminal)
    end
```

With the commands keyed by the payer, the post is always ahead of the cancel in the log, so after a
plain ledger outage the second branch happens: the queued post is processed first and the transfer
ends `COMPLETED` with one debit. The first branch is reachable when the post is lost without being
processed (for example it was sent to the DLT) or when the two commands land on the ledger
concurrently and the cancel's insert wins the row. Both outcomes are safe: money moves at most once, and
only if the saga ends `COMPLETED`. Tests: [failure-modes.md](failure-modes.md#ledger-down-cancel-protocol).

## Sequence: charge payment, success

```mermaid
sequenceDiagram
    autonumber
    participant C as Payer client
    participant P as payments
    participant K as Kafka
    participant L as ledger
    C->>P: POST /charge-payments {payerAccountId, brCode} (Idempotency-Key)
    Note over P: parse BR Code (CRC, TLV), compare amount with the stored charge
    Note over P: one DB tx: night-limit reserve, charges PENDING to PAYING (not expired),<br/>transfers CHARGE_PAYMENT, outbox LedgerPostRequested, idempotency COMPLETED
    P-->>C: 202 {transferId, POST_REQUESTED, chargeId}
    P->>K: LedgerPostRequested (payer to merchant)
    K->>L: LedgerPostRequested
    L->>K: LedgerPosted
    K->>P: LedgerPosted
    Note over P: one DB tx: transfers COMPLETED, charges PAYING to PAID,<br/>outbox TransferCompleted + ChargePaid
    C->>P: GET /charges/{id}
    P-->>C: status PAID
```

## Sequence: charge payment, funds failure returns to PENDING

```mermaid
sequenceDiagram
    autonumber
    participant C as Payer client
    participant P as payments
    participant K as Kafka
    participant L as ledger
    C->>P: POST /charge-payments
    Note over P: reserve limit, charge PENDING to PAYING, saga row
    P-->>C: 202 POST_REQUESTED
    P->>K: LedgerPostRequested
    K->>L: LedgerPostRequested
    Note over L: balance too low: postings REJECTED, no entries
    L->>K: LedgerRejected {INSUFFICIENT_FUNDS}
    K->>P: LedgerRejected
    Note over P: one DB tx: transfers REJECTED_FUNDS, night-limit released,<br/>charges PAYING to PENDING (only for this saga), outbox TransferFailed
    C->>P: GET /charges/{id}
    P-->>C: status PENDING, payable again
```

## Sequence: payment racing expiry

Both sides use one conditional update on the same row; whichever commits first wins. Time comes from the
injected clock. Verified in `ChargeConcurrencyIT#paymentRacingExpiry` (see [failure-modes.md](failure-modes.md)).

```mermaid
sequenceDiagram
    autonumber
    participant C as Payer client
    participant P as payments (request)
    participant J as payments (ChargeExpiryJob)
    participant DB as charges row
    C->>P: POST /charge-payments (near expires_at)
    par payment
        P->>DB: UPDATE ... SET PAYING WHERE status=PENDING AND expires_at > now
    and expiry
        J->>DB: UPDATE ... SET EXPIRED WHERE status=PENDING AND expires_at <= now (SKIP LOCKED)
    end
    alt payment wins (1 row)
        P-->>C: 202, saga starts, charge PAYING, job finds no PENDING row
    else expiry wins, or now is past expires_at
        P-->>C: 409 CHARGE_NOT_PAYABLE, nothing reserved, no saga row
        J->>J: outbox ChargeExpired
    end
```

## Sequence: refund

```mermaid
sequenceDiagram
    autonumber
    participant M as Merchant client
    participant P as payments
    participant K as Kafka
    participant L as ledger
    M->>P: POST /charges/{id}/refunds {amountCents} (Idempotency-Key)
    Note over P: one DB tx: SELECT charge FOR UPDATE, check PAID and<br/>refunded + amount <= paid, refunded_cents += amount,<br/>transfers REFUND, outbox LedgerPostRequested
    P-->>M: 202 {transferId, POST_REQUESTED, chargeId}
    P->>K: LedgerPostRequested (merchant to original payer)
    K->>L: LedgerPostRequested
    alt merchant has the money
        L->>K: LedgerPosted
        K->>P: LedgerPosted
        Note over P: transfers COMPLETED, refunded_cents stays
    else merchant balance too low
        L->>K: LedgerRejected {INSUFFICIENT_FUNDS}
        K->>P: LedgerRejected
        Note over P: transfers REJECTED_FUNDS, refunded_cents -= amount (released)
    end
```

A refund that would exceed the paid amount never reaches Kafka: the guard refuses it under the row lock with a
stored `422 REFUND_EXCEEDS_PAID`.

## Delivery guarantees

- Outbox relay to Kafka is at-least-once: rows are published in id order in batches of 100 inside one
  transaction, and marked `sent_at` only after the send is acknowledged. A failed send rolls the batch
  back and it is retried.
- Consumers deduplicate on `(consumer, eventId)` in the `inbox` table, in the same transaction as the
  side effect ([ADR 0003](adr/0003-inbox-deduplication.md)). Re-emitted commands carry a new `eventId`
  and are made idempotent by the ledger's `saga_id UNIQUE` instead.
- Consumer errors: 3 retries at 1 s, then `<topic>.DLT` on the same partition. Malformed envelopes and
  JSON errors are not retried.
