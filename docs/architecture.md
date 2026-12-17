# Architecture (slice 1)

Slice 1 implements the core money path: accounts and PIX keys, deposits, transfers by PIX key, and
a double-entry ledger. Fraud check, limits, charges, refunds, webhooks, auth and observability are
later slices (see the [design spec](superpowers/specs/2026-12-17-pix-wallet-design.md)).

## Context

```mermaid
flowchart LR
    user([Client: curl / future front end])
    wallet[PIX wallet<br/>accounts + payments + ledger]
    user -->|HTTP REST| wallet
```

No external systems are involved in slice 1. There is no real PIX/SPI integration; "PIX" here is the
shape of the product (keys, instant transfers), not a connection to the Brazilian payment network.

## Containers

```mermaid
flowchart TB
    client([Client])
    subgraph compose[docker compose --profile core]
        accounts[accounts :8081<br/>Spring Boot]
        payments[payments :8082<br/>Spring Boot]
        ledger[ledger :8083<br/>Spring Boot]
        pg[(PostgreSQL 17<br/>DBs: accounts, payments, ledger)]
        kafka[[Kafka 3.9, KRaft]]
        redis[(Redis 7)]
    end
    client --> accounts
    client --> payments
    client --> ledger
    payments -- "GET /pix-keys/{value} (sync)" --> accounts
    payments -- "ledger.commands (async)" --> kafka
    kafka -- "ledger.commands" --> ledger
    ledger -- "ledger.events (async)" --> kafka
    kafka -- "ledger.events" --> payments
    payments -- "payments.events (no consumer yet)" --> kafka
    accounts --- pg
    payments --- pg
    ledger --- pg
    payments --- redis
```

The three databases live on one Postgres instance in compose only for convenience
(`infra/postgres/init.sql` creates them). Each service has its own database and credentials in
configuration; no service reads another's tables.

## Services and boundaries

| Service | Owns | Exposes | Talks to |
|---|---|---|---|
| accounts | `accounts`, `pix_keys` | `POST /accounts`, `POST /accounts/{id}/pix-keys`, `GET /pix-keys/{value}` | nobody |
| payments | `transfers` (the saga state), `idempotency_keys`, `outbox`, `inbox` | `POST /transfers`, `POST /deposits`, `GET /transfers/{id}` | accounts (sync HTTP), Kafka, Redis |
| ledger | `balances`, `postings`, `entries`, `outbox`, `inbox` | `GET /accounts/{id}/balance`, `GET /accounts/{id}/entries` | Kafka |

Money lives only in the ledger. Payments never touches a balance; it asks the ledger to post and
reacts to the answer. Accounts does not use Kafka or the outbox.

## Sync versus async

- **Synchronous**: client to each service over REST, and payments to accounts for key resolution.
  Resolution has to be answered before a transfer can be accepted, and accounts holds no money, so a
  synchronous call is the simplest correct choice. Only a definitive answer is stored: 404
  `PIX_KEY_NOT_FOUND`, 422 `AMBIGUOUS_KEY`, 400 `INVALID_KEY`. Any other 4xx, a 5xx or a timeout
  becomes `503 ACCOUNTS_UNAVAILABLE` and the idempotency key is released so the client can retry.
- **Asynchronous**: everything that moves money. `POST /transfers` returns `202` once the transfer
  row, the `LedgerPostRequested` outbox row and the stored idempotent response commit in one
  transaction. The ledger outcome arrives later on `ledger.events`.

## Data ownership and consistency

- One database per service; schema managed by Flyway (`db/accounts`, `db/payments`, `db/ledger`, plus
  `db/messaging` for the outbox/inbox tables in payments and ledger).
- Cross-service consistency is not transactional. It comes from the saga state machine in payments,
  the outbox (no lost events), the inbox (no double effects) and the ledger's `postings.saga_id UNIQUE`
  row (one outcome per saga). See [event-flows.md](event-flows.md) and [failure-modes.md](failure-modes.md).
- Money is `long` cents everywhere ([ADR 0005](adr/0005-money-as-long-centavos.md)).
- The system cash-in account `00000000-0000-0000-0000-000000000001` is the source of deposits and the only
  account allowed to go negative.

## Cross-cutting

- **Events**: JSON envelope `{eventId, type, schemaVersion, aggregateId, occurredAt, payload}`.
  Producer settings `enable.idempotence=true`, `acks=all`. Consumers commit offsets only after their
  DB transaction. Poison messages go to `<topic>.DLT` after retries (immediately for malformed input).
- **Logs**: structured JSON (ECS) on the console. MDC keys `saga_id` and `transfer_id` appear where known.
  CPFs and PIX keys are masked to their last 2 characters.
- **Security**: none yet. Services bind to `127.0.0.1` in compose. Authentication arrives in slice 5.
- **Packaging**: one Dockerfile per service (multi-stage, JDK 21 build, JRE 21 runtime, non-root user).

## Why these technologies

| Choice | Reason |
|---|---|
| Orchestrated saga | One place holds the transfer's state and every failure path; easier to prove complete than choreography ([ADR 0001](adr/0001-orchestrated-saga.md)) |
| PostgreSQL | Needed for `SELECT ... FOR UPDATE`, `SKIP LOCKED`, unique constraints and `CHECK` constraints that the correctness story relies on |
| Kafka | Ordered per-key delivery (all commands for a payer on one partition), replay, and it is the stack gap this project exists to close |
| Transactional outbox with a polling relay | No lost events without a CDC dependency ([ADR 0002](adr/0002-transactional-outbox-polling-relay.md)) |
| Redis | Read-through cache for completed idempotent responses only; the database stays the authority ([ADR 0006](adr/0006-idempotency-keys.md)) |
| Spring Boot 4 / Java 21 | Familiar, and Testcontainers-based integration testing is straightforward |
| Gradle multi-project | One repository, shared `libs/messaging`, one `./gradlew build` |

## Code map

```
libs/messaging   EventEnvelope, OutboxWriter, OutboxRelay, Inbox (+ Flyway V1000 outbox/inbox)
services/accounts   account/, pixkey/ (normalizer, key resolution)
services/payments   transfer/ (API, TransferService, TransferRepository, AccountsClient),
                    idempotency/, saga/ (LedgerEventListener, SagaTimeoutScheduler, KafkaConfig)
services/ledger     posting/ (PostingService, InvariantChecker), messaging/ (LedgerCommandListener), api/
tests/system        SystemHarness, MoneyPathSystemTest
```
