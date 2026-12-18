# Architecture (slice 3)

Slice 1 implemented the core money path: accounts and PIX keys, deposits, transfers by PIX key, and
a double-entry ledger. Slice 2 added merchant accounts, QR charges, refunds, the night limit and a web UI.
Slice 3 adds a fraud check before the ledger (a separate .NET service), a notifications service (in-app
notifications and signed merchant webhooks delivered through SQS) and the matching web screens.
Auth and observability are
later slices (see the [design spec](superpowers/specs/2026-12-17-pix-wallet-design.md)).

## Context

```mermaid
flowchart LR
    user([Client: curl / browser])
    wallet[PIX wallet<br/>accounts + payments + ledger]
    user -->|HTTP REST| wallet
```

No external systems are involved. The BR Code is simulated and not registered with any PSP ([ADR 0010](adr/0010-br-code-format.md)). There is no real PIX/SPI integration; "PIX" here is the
shape of the product (keys, instant transfers), not a connection to the Brazilian payment network.

## Containers

```mermaid
flowchart TB
    client([Client])
    subgraph compose[docker compose --profile core]
        web[web :8080<br/>nginx + React]
        accounts[accounts :8081<br/>Spring Boot]
        payments[payments :8082<br/>Spring Boot]
        ledger[ledger :8083<br/>Spring Boot]
        fraud[fraud<br/>.NET 10 worker]
        notifications[notifications :8084<br/>Spring Boot]
        pg[(PostgreSQL 17<br/>DBs: accounts, payments, ledger,<br/>fraud, notifications)]
        kafka[[Kafka 3.9, KRaft]]
        redis[(Redis 7)]
        sqs[[ElasticMQ :9324<br/>SQS-compatible]]
    end
    merchant([Merchant endpoint])
    client --> web
    web --> accounts
    web --> payments
    web --> ledger
    web --> notifications
    client --> accounts
    client --> payments
    client --> ledger
    client --> notifications
    payments -- "GET /pix-keys/{value} (sync)" --> accounts
    payments -- "ledger.commands (async)" --> kafka
    kafka -- "ledger.commands" --> ledger
    ledger -- "ledger.events (async)" --> kafka
    kafka -- "ledger.events" --> payments
    payments -- "fraud.commands (async)" --> kafka
    kafka -- "fraud.commands" --> fraud
    fraud -- "fraud.events (async)" --> kafka
    kafka -- "fraud.events" --> payments
    payments -- "payments.events" --> kafka
    kafka -- "payments.events" --> notifications
    notifications -- "GET /accounts/{id} (sync)" --> accounts
    notifications -- "webhook-deliveries (work queue + DLQ)" --> sqs
    sqs --> notifications
    notifications -- "signed POST" --> merchant
    accounts --- pg
    payments --- pg
    ledger --- pg
    fraud --- pg
    notifications --- pg
    payments --- redis
```

The databases live on one Postgres instance in compose only for convenience
(`infra/postgres/init.sql` creates them). Each service has its own database and credentials in
configuration; no service reads another's tables.

## Services and boundaries

| Service | Owns | Exposes | Talks to |
|---|---|---|---|
| accounts | `accounts` (PERSON or MERCHANT), `pix_keys` | `POST /accounts`, `GET /accounts`, `GET /accounts/{id}`, `POST /accounts/{id}/pix-keys`, `GET /accounts/{id}/pix-keys`, `GET /pix-keys/{value}` | nobody |
| payments | `transfers` (the saga state, kinds TRANSFER, DEPOSIT, CHARGE_PAYMENT, REFUND), `charges`, `night_limit_usage`, `idempotency_keys`, `outbox`, `inbox` | `POST /transfers`, `POST /deposits`, `GET /transfers`, `GET /transfers/{id}`, `POST /charges`, `GET /charges`, `GET /charges/{id}`, `GET /charges/{id}/qr.png`, `POST /charge-payments`, `POST /charges/{id}/refunds` | accounts (sync HTTP), Kafka, Redis |
| ledger | `balances`, `postings`, `entries`, `outbox`, `inbox` | `GET /accounts/{id}/balance`, `GET /accounts/{id}/entries` | Kafka |
| fraud | `decisions` (one per saga), `outbox` | health endpoint only; works through Kafka | Kafka |
| notifications | `notifications`, `webhook_endpoints`, `webhook_deliveries`, `inbox` | `GET /accounts/{id}/notifications`, `PUT`/`GET`/`DELETE /merchants/{id}/webhook`, `GET /merchants/{id}/webhook/deliveries` | accounts (sync HTTP, to check that a webhook owner is a merchant), Kafka, SQS, merchant endpoints (outbound HTTP) |

Money lives only in the ledger. Payments never touches a balance; it asks the ledger to post and
reacts to the answer. Accounts does not use Kafka or the outbox. Fraud and notifications never touch money:
fraud answers yes or no, and notifications only reads events and tells people about them.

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
- **Security**: none yet. Services bind to `127.0.0.1` in compose and the web app lets you choose any account. Authentication arrives in slice 5.
- **Time**: payments takes decisions (night window, charge expiry) from an injected `java.time.Clock`, never from the database clock, so tests can move time.
- **Packaging**: one Dockerfile per service (multi-stage, JDK 21 build, JRE 21 runtime, non-root user; the fraud
  service builds on the .NET 10 SDK and runs on the ASP.NET 10 runtime image).

## Why these technologies

| Choice | Reason |
|---|---|
| Orchestrated saga | One place holds the transfer's state and every failure path; easier to prove complete than choreography ([ADR 0001](adr/0001-orchestrated-saga.md)) |
| PostgreSQL | Needed for `SELECT ... FOR UPDATE`, `SKIP LOCKED`, unique constraints and `CHECK` constraints that the correctness story relies on |
| Kafka | Ordered per-key delivery (all commands for a payer on one partition), replay, and it is the stack gap this project exists to close |
| Transactional outbox with a polling relay | No lost events without a CDC dependency ([ADR 0002](adr/0002-transactional-outbox-polling-relay.md)) |
| Redis | Read-through cache for completed idempotent responses only; the database stays the authority ([ADR 0006](adr/0006-idempotency-keys.md)) |
| Spring Boot 4 / Java 21 | Familiar, and Testcontainers-based integration testing is straightforward |
| .NET 10 (LTS) for fraud | A real second runtime behind a Kafka boundary. The spec said .NET 8, whose support ended on 2026-11-10 ([ADR 0011](adr/0011-dotnet-fraud-service.md)) |
| SQS for webhook delivery | A work queue with redrive to a DLQ, while the database keeps the schedule and history ([ADR 0013](adr/0013-webhook-delivery-sqs.md)) |
| ElasticMQ locally | LocalStack images need an account token since 2026.03; code uses the plain AWS SDK v2 `SqsClient`, and unsetting `aws.sqs.endpoint` points it at real AWS ([ADR 0014](adr/0014-elasticmq-instead-of-localstack.md)) |
| Gradle multi-project | One repository, shared `libs/messaging`, one `./gradlew build` |

## Charge state machine

A charge is a row in `charges` with its own small state machine around the transfer saga
([ADR 0008](adr/0008-charges-reuse-transfer-saga.md)).

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /charges
    PENDING --> PAYING: payment accepted (not expired)
    PAYING --> PAID: saga COMPLETED
    PAYING --> PENDING: saga REJECTED_FUNDS or FAILED
    PENDING --> EXPIRED: expiry job (expires_at passed)
    PAID --> [*]
    EXPIRED --> [*]
```

Every transition is one conditional `UPDATE ... WHERE id=? AND status=?`; zero rows updated means the caller
lost the race and does nothing. `PENDING` to `PAYING` also requires `expires_at > now`, and the later steps
require `paying_transfer_id` to be the saga that holds the charge. Because the first payment moves the row out
of `PENDING`, a second payer gets `409 CHARGE_NOT_PAYABLE`; because expiry also requires `PENDING`, payment and
expiry cannot both win. A failed payment returns the charge to `PENDING` so the payer (or another) can retry.

**Expiry job.** `ChargeExpiryJob` runs every second and expires due `PENDING` charges in batches of 100 in one
statement (`FOR UPDATE SKIP LOCKED`: a row held by an in-flight payment is skipped, and expired on a later pass
if that payment fails). The status change and the `ChargeExpired` outbox row commit together. Between
`expires_at` and the next job pass the charge is still `PENDING` but the payment guard already refuses it
(`expires_at > now`), so there is no window in which an expired charge can be paid. Time comes from the
injected `Clock`.

## Fraud check

Transfers and charge payments are checked before any ledger command exists
([ADR 0012](adr/0012-fraud-before-ledger.md)). Payments creates the saga in `FRAUD_PENDING` and emits
`FraudCheckRequested` on `fraud.commands` (keyed by the payer); the fraud service ([ADR 0011](adr/0011-dotnet-fraud-service.md))
stores one decision per saga and answers `FraudApproved` or `FraudRejected` on `fraud.events`. Scoring is additive
and rejects at 100 points or more (thresholds in `appsettings.json`, section `Fraud`):

| Rule | Condition | Points | Reason |
|---|---|---|---|
| Amount | above `MaxAmountCents` (500000, R$ 5.000,00) | 100 | `AMOUNT_ABOVE_LIMIT` |
| | else above `HighAmountCents` (200000) | 40 | `HIGH_AMOUNT` |
| Velocity | this payer's decisions in the 60 s before the request, at least `VelocityMaxPerMinute` (5) | 100 | `VELOCITY` |
| | else at least `VelocityWarnPerMinute` (3) | 40 | `VELOCITY_WARN` |
| New payee | no earlier approved decision to this payee and amount above `HighAmountCents` | 30 | `NEW_PAYEE` |

The payer sees only `FRAUD_SUSPECTED` (status `REJECTED_FRAUD`); rule names and scores stay in the fraud service
and its events so the rules are not revealed to someone probing them. Fraud being unreachable ends the saga
`FAILED` with `FRAUD_TIMEOUT` after `saga.max-attempts` unanswered checks (fail closed). Deposits and refunds skip
the check. Because the commands are keyed by payer, a partition is handled serially and the velocity count never
races with itself. The rules are deliberately simple; this is a portfolio demonstration of the integration,
not a fraud model. Fraud may record an approval for a saga that payments already failed by `FRAUD_TIMEOUT`; that
approval later makes the payee count as "known" for `NEW_PAYEE`. This is an accepted limit.

## Notifications and webhooks

The notifications service consumes `payments.events` (inbox dedupe in the same transaction as its inserts;
unknown event types are skipped so the service stays forward-compatible). It does two things:

- **In-app notifications** (`GET /accounts/{id}/notifications`): `TRANSFER_SENT`, `TRANSFER_RECEIVED`,
  `DEPOSIT_RECEIVED`, `CHARGE_PAID`, `CHARGE_RECEIVED`, `CHARGE_EXPIRED`, `REFUND_SENT`, `REFUND_RECEIVED`,
  `TRANSFER_FAILED`, each with amount and, for failures, the reason.
- **Merchant webhooks**: a merchant account registers one URL (`PUT /merchants/{id}/webhook`). The response
  carries a fresh secret that is shown once; later reads show only the URL. Events `charge.paid`,
  `charge.expired`, `refund.completed` and `refund.failed` become delivery rows that a dispatcher moves onto an SQS
  queue and a worker POSTs with retries, backoff up to 1 h and a 24 h give-up window. Details, the signature scheme
  and the failure paths: [ADR 0013](adr/0013-webhook-delivery-sqs.md) and [event-flows.md](event-flows.md).

On first start the notifications consumer group reads `payments.events` from the earliest offset. Events from before
slice 3 that lack the new fields go to the DLT, and older `TransferCompleted` events create notifications dated at
consumption time. Acceptable for a demo; there is no released data. Transient errors (database down) are retried
until recovery rather than dead-lettered.

The URL is validated by the service (the web app sends what was typed), including a check that the host does not
resolve to an internal address.

**Honest limits.** The webhook secret is stored in plaintext in the notifications database (slice 6 moves it to
Secrets Manager or KMS envelope encryption). The check against internal addresses is repeated at send time, but
the HTTP client resolves the host again when it connects, so a DNS rebind between the check and the connect is not
caught. Nothing is authenticated until slice 5, so anyone who can reach port 8084 can register a webhook for any merchant.

## Night limit

PERSON payers may reserve at most R$ 1.000,00 (`100_000` cents) of `TRANSFER` and `CHARGE_PAYMENT` per night
window (20:00 to 06:00 `America/Sao_Paulo`, keyed by the local date of the 20:00 that opens it). The reservation
is a row in `night_limit_usage` locked with `SELECT ... FOR UPDATE` in the same transaction that creates the saga,
so concurrent requests serialize per payer and cannot exceed the limit; a saga that does not complete releases
its share. A refused reservation is a stored synchronous `422 NIGHT_LIMIT_EXCEEDED`, not a saga status. Deposits,
refunds and merchant payers are exempt. Details and alternatives: [ADR 0009](adr/0009-night-limit-reservation.md).

## Refunds

A refund is an ordinary saga (kind `REFUND`) posting from the merchant to the original payer; the ledger is
unchanged. Total refunded must never exceed the charge amount, so at creation the service runs
`SELECT ... FOR UPDATE` on the charge row ( `ChargeRepository#lockForRefund`), checks `refunded_cents + amount <=
amount_cents`, adds the amount to `refunded_cents` and creates the saga in the same transaction. Concurrent
refunds of one charge queue on that row lock; the excess gets `422 REFUND_EXCEEDS_PAID`. If the refund saga does
not complete (for example the merchant has spent the money and the ledger rejects it), the reservation is
released. A `CHECK (refunded_cents BETWEEN 0 AND amount_cents)` is the last line of defence. No fraud check and no
night limit apply to refunds. `refundableCents` is computed by payments from the same row (`amount - refunded`
when `PAID`, else 0), so it already reflects refunds in flight.

## Thin client

The web app (`web/`, React + TypeScript, served by nginx which also proxies `/api/accounts`, `/api/payments` and
`/api/ledger`) only sends what the user typed and renders what the backend returns. All validation, limits and
decisions live in the services: the browser never checks amounts, night limits, balances, expiry, refundable
amounts, charge transitions or BR Code contents, and never decides which status is final. Anything the UI
must decide comes as a backend field: `terminal` on transfers (stop polling), `refundableCents` on charges (show
"Devolver" and its default value). Text it cannot turn into the request type (`"abc"` as an amount) is sent as
`null` so the backend answers `INVALID_AMOUNT`.

Allowed in the browser: rendering, Brazilian Portuguese labels for backend codes and statuses, formatting money as
`R$ 1.234,56`, turning typed text into cents, generating one `Idempotency-Key` per submission (`crypto.randomUUID()`,
reused when the user retries that submission) and polling. A test (`web/src/thinClient.test.ts`) greps the sources
for business constants.

Why: with a second client (a mobile app, a script, or someone using `curl`) nothing is lost, because the rules are
enforced where the money is; the UI cannot drift from the backend; and the security story stays in one place when
authentication arrives. The cost is that errors come from a round trip and the UI cannot disable a button on a
predicted failure.

## Code map

```
libs/messaging   EventEnvelope, OutboxWriter, OutboxRelay, Inbox (+ Flyway V1000 outbox/inbox)
services/accounts   account/, pixkey/ (normalizer, key resolution)
services/payments   transfer/ (API, TransferService, TransferRepository, AccountsClient),
                    charge/ (ChargeService, RefundService, ChargeRepository, ChargeExpiryJob, BrCode, Crc16, QrImage),
                    limit/ (NightWindow, NightLimitRepository),
                    idempotency/, saga/ (LedgerEventListener, SagaSideEffects, SagaTimeoutScheduler, KafkaConfig)
services/ledger     posting/ (PostingService, InvariantChecker), messaging/ (LedgerCommandListener), api/
services/fraud     (C#) Scoring/RiskScorer, Messaging/ (FraudCommandConsumer, DecisionStore, OutboxRelay), Schema.sql
services/notifications  inapp/ (PaymentsEventListener, NotificationController), webhook/ (DeliveryDispatcher, DeliveryWorker,
                    WebhookSigner, WebhookUrlValidator, WebhookEndpointService, SqsConfig)
web                 src/wallet (incl. Notifications), src/merchant (incl. WebhookConfig, WebhookDeliveries), api.ts, messages.ts (React app, nginx image)
tests/system        SystemHarness, MoneyPathSystemTest, ChargeSystemTest, FraudAndWebhookSystemTest
```
