# Slice 3 — Fraud (.NET) and Notifications/Webhooks Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every person-to-person transfer and charge payment is scored by a C# fraud service before money moves. A new notifications service gives in-app notifications to both parties and signed webhooks to merchants, delivered through an SQS queue with retries and a DLQ. Failure tests 10, 13 and 14 prove the behaviour, a small web UI exposes it, and the docs explain it.

**Architecture:** The payments saga gains one step in front of the ledger. `TRANSFER` and `CHARGE_PAYMENT` sagas start in `FRAUD_PENDING` and emit `FraudCheckRequested` on `fraud.commands`. The fraud service (ASP.NET Core, .NET 10) decides once per saga id, stores the decision, and answers `FraudApproved|FraudRejected` on `fraud.events` through its own outbox. On approval, payments moves to `POST_REQUESTED` and the slice 1 ledger flow runs unchanged. On rejection or fraud timeout, the saga ends without any ledger command, so no money can move.

The notifications service (Spring Boot) consumes `payments.events`. In the same transaction it writes in-app notifications and webhook delivery rows. A dispatcher puts due deliveries on an SQS queue, and a worker POSTs them with an HMAC signature. ElasticMQ emulates SQS locally.

`DEPOSIT` and `REFUND` skip fraud: deposits come from the system cash-in account, and refunds skip fraud per spec §7.

**Tech Stack:** Slice 1–2 stack, plus:
- .NET 10 SDK (LTS), ASP.NET Core minimal hosting, `Confluent.Kafka` 2.x, `Npgsql` 9.x, xUnit, `Testcontainers.PostgreSql` / `Testcontainers.Kafka` 4.x
- AWS SDK for Java v2 `software.amazon.awssdk:sqs` (BOM 2.x)
- `softwaremill/elasticmq-native:1.6.x`
- Testcontainers `GenericContainer` / `ImageFromDockerfile` for the fraud image and ElasticMQ

**Spec:** `docs/superpowers/specs/2026-12-17-pix-wallet-design.md`. Read §5 (capabilities 7–8), §6, §7, §8.5, §8.7, §8.8 tests 10/13/14, §10, §12 (webhook config + delivery log), §13 and §14 slice 3.

## Prerequisite (executor, before Task 1)

This machine has .NET runtimes but no SDK.
- Install it with `winget install --id Microsoft.DotNet.SDK.10 -e --accept-source-agreements --accept-package-agreements`.
- Check that `dotnet --list-sdks` shows `10.0.x`.
- Docker Desktop must be running; all integration tests need it.

## Global Constraints

- All slice 1–2 Global Constraints still apply:
  - money as `long` centavos
  - `Idempotency-Key` rules
  - own DB per service
  - the `EventEnvelope` JSON shape `{eventId, type, schemaVersion, aggregateId, occurredAt, payload}` (camelCase, ISO-8601 UTC instants)
  - ECS/JSON logs with masking
  - thin client
  - no auth until slice 5
  - commit attribution lines
- **.NET version (designer's call, overrides spec "ASP.NET Core 8"):** .NET 10 LTS. .NET 8 support ended on 2026-11-10.
- **SQS emulator (designer's call, overrides spec "LocalStack"):** ElasticMQ. Since LocalStack 2026.03 every LocalStack image needs an account auth token, and the owner has no account. The code uses the plain AWS SDK v2 `SqsClient`. The only difference from real AWS is `aws.sqs.endpoint`: when it is set, static dummy credentials `local/local` and region `us-east-1` are used; when it is unset, the SDK default provider chain is used.
- Saga statuses after this slice:
  - `FRAUD_PENDING → POST_REQUESTED → (CANCEL_REQUESTED) → COMPLETED`
  - terminal: `COMPLETED`, `REJECTED_FUNDS`, `REJECTED_FRAUD`, `FAILED`
  - `terminal()` is true exactly for those four.
- A saga leaves `FRAUD_PENDING` only by one of these conditional updates (`WHERE status='FRAUD_PENDING'`; 0 rows means a late or duplicate reply, which is ignored):
  - `FraudApproved` → `POST_REQUESTED`
  - `FraudRejected` → `REJECTED_FRAUD` (reason `FRAUD_SUSPECTED`)
  - timeout after `saga.max-attempts` → `FAILED` (reason `FRAUD_TIMEOUT`)

  Payments never sends a ledger command for a saga before approval.
- Rejection and timeout reasons sent to clients are only `FRAUD_SUSPECTED` and `FRAUD_TIMEOUT`. Rule names and scores stay inside the fraud service, so the rules are not revealed to callers.
- Topics, each with 6 partitions:

  | Topic | Key | Created by |
  |---|---|---|
  | `fraud.commands` | payer account id | payments |
  | `fraud.events` | payer account id | payments |
  | `fraud.events.DLT` | — | payments |
  | `fraud.commands.DLT` | — | fraud (AdminClient at startup, if missing) |
  | `payments.events.DLT` | — | notifications |

- Fraud scoring (builder's call, all thresholds configurable under `Fraud:` in `appsettings.json`):
  - Decision: reject when `score >= 100`.
  - `amount > MaxAmountCents` (default `500000`) adds `+100` with reason `AMOUNT_ABOVE_LIMIT`. Otherwise, `amount > HighAmountCents` (`200000`) adds `+40` with reason `HIGH_AMOUNT`.
  - `recent >= VelocityMaxPerMinute` (`5`) adds `+100` with reason `VELOCITY`. Otherwise, `recent >= VelocityWarnPerMinute` (`3`) adds `+40` with reason `VELOCITY_WARN`. `recent` is the number of this payer's decisions whose `requested_at` is in `[requestedAt − 60 s, requestedAt)`, excluding this saga.
  - When the payer has no earlier approved decision to this payee and `amount > HighAmountCents`, add `+30` with reason `NEW_PAYEE`.
  - Decisions are idempotent per `sagaId`. A repeated request re-emits the stored decision and never re-scores.
  - `fraud.commands` is keyed by payer, and one consumer handles a partition serially, so two checks of one payer never race on the velocity count.
- Webhooks (spec §8.7):
  - Delivered from SQS queue `webhook-deliveries`. The queue's redrive policy sends a message to `webhook-deliveries-dlq` after `maxReceiveCount=5`, which catches consumer crashes and poison messages.
  - Headers: `X-Delivery-Id` (the delivery row id, stable across retries), `X-Event-Type`, and `X-Signature: t=<unix seconds>,v1=<lowercase hex HMAC-SHA256(secret, t + "." + rawBody)>`.
  - Backoff before attempt n+1 is `webhooks.backoff-base × 2^(n−1)`, capped at `webhooks.backoff-cap`. Defaults: `30s`, `1h`.
  - When the next attempt would fall after `created_at + webhooks.give-up-after` (default `24h`), the delivery becomes `DEAD` and its id is also sent to `webhook-deliveries-dlq`.
  - HTTP: connect timeout 2 s, request timeout 5 s, redirects not followed. 2xx means delivered; anything else, or a timeout, is a failed attempt.
- Webhook URL validation, done by notifications (the thin client sends what was typed):
  - absolute `http`/`https`, ≤ 2048 chars, no user-info, host present;
  - when `webhooks.allow-private-targets=false` (the default), the host must not resolve to a loopback, site-local, link-local, any-local or multicast address;
  - compose and tests set the flag to `true`.
- Webhook secret: 32 random bytes from `SecureRandom`, base64url without padding, prefixed `whsec_`. It is generated on every `PUT` and returned only in that response. It is stored in the notifications DB and never logged.
  - `// shortcut: secret stored in plaintext in the notifications DB, move to AWS Secrets Manager/KMS envelope encryption in slice 6`
- Notifications consume `payments.events` with inbox dedupe (`consumer = "notifications"`) in the same transaction as their inserts. Unknown event types are skipped with a debug log, not sent to the DLT, so that consumers stay forward-compatible.

## Contracts

**Fraud command** `FraudCheckRequested` payload: `{sagaId, kind, payerAccountId, payeeAccountId, amountCents, requestedAt}`. `requestedAt` is the saga's `created_at`.

**Fraud events:**
- `FraudApproved` payload: `{sagaId, score}`
- `FraudRejected` payload: `{sagaId, score, reasons: [..]}`
- For both, `aggregateId = sagaId`.

**Payments event changes** (additive, `schemaVersion` stays 1):
- `TransferFailed` now always carries `payerAccountId`, `payeeAccountId` and `amountCents`, like `TransferCompleted`.
- `ChargeExpired` gains `merchantAccountId` and `amountCents`.

**Notifications mapping** (in-app type → account):

| Event | In-app | Webhook (`X-Event-Type`, to merchant) |
|---|---|---|
| `TransferCompleted` kind `DEPOSIT` | payee `DEPOSIT_RECEIVED` | — |
| `TransferCompleted` kind `TRANSFER` | payer `TRANSFER_SENT`, payee `TRANSFER_RECEIVED` | — |
| `TransferCompleted` kind `CHARGE_PAYMENT` | payer `CHARGE_PAID`, payee `CHARGE_RECEIVED` | — |
| `TransferCompleted` kind `REFUND` | payer `REFUND_SENT`, payee `REFUND_RECEIVED` | `refund.completed` to payer (the merchant) |
| `TransferFailed` (payer ≠ CASH_IN) | payer `TRANSFER_FAILED` (with reason) | kind `REFUND` → `refund.failed` to payer |
| `ChargePaid` | — | `charge.paid` |
| `ChargeExpired` | merchant `CHARGE_EXPIRED` | `charge.expired` |

Webhook body: `{"type": "<event type>", "occurredAt": "<event occurredAt>", "data": {...}}`.

| Webhook | `data` |
|---|---|
| `charge.paid` | `{chargeId, amountCents, payerAccountId}` |
| `charge.expired` | `{chargeId, amountCents}` |
| `refund.completed` | `{chargeId, refundTransferId, amountCents}` |
| `refund.failed` | `{chargeId, refundTransferId, amountCents, reason}` |

A delivery row is created only when the merchant has a webhook configured at that moment.

**Notifications API** (port 8084 in compose, nginx `/api/notifications/`):

| Method & path | Body / query | Success |
|---|---|---|
| `GET /accounts/{id}/notifications` | `?limit=` (1–50, default 20) | 200 `[{notificationId, type, amountCents, transferId, chargeId, reason, createdAt}]` newest first |
| `PUT /merchants/{id}/webhook` | `{url}` | 200 `{url, secret, updatedAt}` |
| `GET /merchants/{id}/webhook` | — | 200 `{url, updatedAt}`, or 404 `WEBHOOK_NOT_CONFIGURED` |
| `DELETE /merchants/{id}/webhook` | — | 204 (also when none) |
| `GET /merchants/{id}/webhook/deliveries` | `?limit=` (1–100, default 50) | 200 `[{deliveryId, eventType, status, attempts, lastStatusCode, lastError, nextAttemptAt, createdAt, deliveredAt}]` newest first |

- Error codes: `INVALID_WEBHOOK_URL` (400), `ACCOUNT_NOT_FOUND` (404), `NOT_A_MERCHANT` (422), `WEBHOOK_NOT_CONFIGURED` (404), `ACCOUNTS_UNAVAILABLE` (503), `INVALID_REQUEST` (400).
- Delivery statuses:
  - `PENDING`
  - `DELIVERED`
  - `DEAD`
  - `DISCARDED`: the webhook was removed before the attempt; the delivery is not retried.

## Review Focus

1. **Late fraud approval after a timeout.** A `FraudApproved` that arrives after payments already failed the saga with `FRAUD_TIMEOUT` is ignored. No ledger command is emitted and no money moves. Test in Task 2.
2. **Internal or malformed webhook URLs.** With `allow-private-targets=false`, the following all return `400 INVALID_WEBHOOK_URL` and store nothing:
   - `http://127.0.0.1/x`
   - `http://169.254.169.254/latest`
   - `http://localhost:8080/`
   - `ftp://example.com`
   - `https://user:pw@example.com`
   - a 2049-character URL

   Test in Task 3.
3. **Redelivered payments event.** The same event delivered twice produces exactly one in-app notification per party and one webhook delivery row. Test in Task 3.
4. **Webhook removed after the delivery row was created.** The next attempt marks the delivery `DISCARDED`, makes no HTTP call, and does not retry. Test in Task 4.
5. **Hanging webhook endpoint.** An endpoint that never answers fails that attempt after the 5 s request timeout and is rescheduled. A second merchant's delivery in the same batch is still delivered. Test in Task 4.

---

### Task 1: Fraud service (.NET 10)

**Files:**
- Create: `services/fraud/Fraud.slnx`, `services/fraud/src/Fraud/Fraud.csproj`, `Program.cs`, `appsettings.json`, `Schema.sql` (embedded resource)
- Create: `services/fraud/src/Fraud/Scoring/RiskScorer.cs`, `services/fraud/src/Fraud/Messaging/{Envelope.cs,FraudCommandConsumer.cs,OutboxRelay.cs,DecisionStore.cs}`
- Create: `services/fraud/tests/Fraud.Tests/Fraud.Tests.csproj`, `RiskScorerTests.cs`, `FraudServiceIT.cs`
- Create: `services/fraud/Dockerfile` (context `services/fraud`; `mcr.microsoft.com/dotnet/sdk:10.0` build → `aspnet:10.0` runtime), `services/fraud/.dockerignore` (`bin/`, `obj/`)
- Modify: `infra/postgres/init.sql` (add `CREATE DATABASE fraud;`), `docker-compose.yml` (service `fraud`, profile `core`, env `ConnectionStrings__Fraud`, `Kafka__BootstrapServers=kafka:19092`, depends on healthy postgres+kafka, no healthcheck), `.github/workflows/ci.yml` (job `fraud`: `actions/setup-dotnet@v4` `10.0.x`, `dotnet test services/fraud/Fraud.slnx`)

**Interfaces:**
- Produces:
  - `RiskScorer.Score(CheckRequest req, int recentCount, bool knownPayee) → Decision(bool Approved, int Score, IReadOnlyList<string> Reasons)` (pure)
  - the Kafka contract in **Contracts**
  - DB tables:
    - `decisions(saga_id uuid PK, payer uuid, payee uuid, kind text, amount_cents bigint, approved bool, score int, reasons text[], requested_at timestamptz, decided_at timestamptz)` with an index on `(payer, requested_at)`
    - `outbox`, same columns as the Java messaging lib's table
  - `GET /health` (`MapHealthChecks`)
  - Config keys:
    - `ConnectionStrings:Fraud`
    - `Kafka:BootstrapServers`
    - `Fraud:MaxAmountCents`, `HighAmountCents`, `VelocityMaxPerMinute`, `VelocityWarnPerMinute`
    - `Outbox:IntervalMs` (default 200)

- [ ] **Step 1: Write the failing scorer tests** in `RiskScorerTests.cs` (default thresholds):
  - `SmallAmountIsApproved`: 10_000, recent 0, knownPayee false → approved, score 0.
  - `AboveLimitIsRejected`: 500_001 → rejected, reasons contain `AMOUNT_ABOVE_LIMIT`.
  - `HighAmountNewPayeeWithVelocityWarnIsRejected`: 250_000, recent 3, knownPayee false → score 110, rejected.
  - `HighAmountKnownPayeeIsApproved`: 250_000, recent 0, knownPayee true → score 40, approved.
  - `VelocityIsRejected`: 100, recent 5 → rejected with `VELOCITY`.
  - `ExactlyAtThresholdsIsNotAbove`: 200_000 and recent 2 → score 0.
- [ ] **Step 2: Run** `dotnet test services/fraud/Fraud.slnx --filter RiskScorerTests`. Expected: FAIL (types missing).
- [ ] **Step 3: Implement `RiskScorer`** per Global Constraints; thresholds come from `IOptions<FraudOptions>`.
- [ ] **Step 4: Run the same filter.** Expected: PASS.
- [ ] **Step 5: Write the failing integration tests** `FraudServiceIT`. They use `WebApplicationFactory<Program>`, Testcontainers Postgres 17 and `apache/kafka:3.9.1`, and a test producer/consumer with fresh payer ids per test.
  - `ApprovesSmallTransfer`: one `FraudCheckRequested` → one `FraudApproved` on `fraud.events` with key = payer, `aggregateId = sagaId`.
  - `RejectsAboveLimit` → `FraudRejected` with `AMOUNT_ABOVE_LIMIT` in `reasons`.
  - `DuplicateRequestReEmitsSameDecision`: the same command twice → two events with the same type and score, one `decisions` row.
  - `VelocityCountsPerPayer`: 5 approvals for payer A within 60 s of `requestedAt`; the 6th for A is rejected with `VELOCITY`, while payer B is approved.
  - `PoisonMessageGoesToDltAndOthersFlow` (**failure test 14**): publish `"not json"`, then an envelope with type `FraudCheckRequested` and payload missing `sagaId`, then a valid request. The first two appear on `fraud.commands.DLT`, the valid one is approved, and the consumer keeps committing.
- [ ] **Step 6: Run** `dotnet test services/fraud/Fraud.slnx`. Expected: FAIL.
- [ ] **Step 7: Implement the service.**
  - `Schema.sql` runs at startup under `pg_advisory_lock` and uses `CREATE TABLE IF NOT EXISTS`. Mark it with `// shortcut: no migration tool; adopt DbUp when the schema changes twice`.
  - The consumer `BackgroundService` uses group `fraud`, `EnableAutoCommit=false`, `AutoOffsetReset=Earliest`, `IsolationLevel=ReadCommitted`.
  - Invalid input (unparseable JSON, wrong type, missing or invalid `sagaId`, payer, payee, `amountCents <= 0`, `requestedAt`) → produce the raw value to `fraud.commands.DLT` (same key, header `dlt-reason`), then commit.
  - Valid input → one Npgsql transaction:
    1. read any existing decision;
    2. otherwise count recent and known payee, score, then `INSERT … ON CONFLICT (saga_id) DO NOTHING` and re-read;
    3. insert the outbox row, copying the incoming `traceparent` header into its headers JSON;
    4. commit the DB, then commit the offset.
  - Transient DB or Kafka errors → log, wait 1 s, retry the same message. Never send it to the DLT.
  - Producer: `Acks.All`, `EnableIdempotence=true`.
  - `OutboxRelay` publishes unsent rows `FOR UPDATE SKIP LOCKED LIMIT 100` and marks them sent after the delivery report, in one transaction.
  - Logs: JSON console. Every decision log line carries `saga_id`, `approved`, `score` and `reasons`, and never full account ids (mask to the last 4 characters).
- [ ] **Step 8: Run** `dotnet test services/fraud/Fraud.slnx`. Expected: all PASS.
- [ ] **Step 9: Check the image and compose config.** Run `docker build -t pix-fraud services/fraud` and `docker compose --profile core config -q`. Expected: both exit 0.
- [ ] **Step 10: Commit** with message `Add .NET fraud scoring service`.

### Task 2: Payments — fraud step in the saga

**Files:**
- Create: `services/payments/src/main/resources/db/payments/V5__fraud_step.sql`, `services/payments/src/main/java/com/pixwallet/payments/saga/FraudEventListener.java`
- Modify: `TransferStatus.java`, `TransferRepository.java`, `TransferService.java`, `saga/KafkaConfig.java`, `saga/SagaSideEffects.java`, `saga/LedgerEventListener.java`, `saga/SagaTimeoutScheduler.java`, `charge/ChargeExpiryJob.java`
- Test: create `src/test/java/com/pixwallet/payments/saga/FraudStub.java`, `saga/FraudStepIT.java`; adapt existing ITs that drive ledger replies so they first wait for `POST_REQUESTED`.

**Interfaces:**
- Consumes: the fraud contract from Task 1.
- Produces:
  - `TransferStatus.FRAUD_PENDING`, `TransferStatus.REJECTED_FRAUD`
  - `TransferRepository.approveFraud(UUID id, Duration retryAfter): Optional<Transfer>` (`FRAUD_PENDING→POST_REQUESTED`, attempts=1, reschedules)
  - `TransferRepository.finishFraud(UUID id, TransferStatus to, String reason): Optional<Transfer>` (from `FRAUD_PENDING` only)
  - `TransferService.fraudCheckRequested(UUID sagaId, String kind, UUID payer, UUID payee, long amountCents, Instant requestedAt): EventEnvelope` (static, like `postRequested`; the scheduler passes the row's `createdAt`)
  - `SagaSideEffects.onTerminal(Transfer t)`, which now also enqueues `TransferCompleted|TransferFailed` with the full payload. `LedgerEventListener.emit` moves here.
  - The payloads in **Contracts**
  - `KafkaConfig.FRAUD_COMMANDS = "fraud.commands"`, `FRAUD_EVENTS = "fraud.events"`

- [ ] **Step 1: Write `FraudStub`.** It is a `@TestComponent` imported by `AbstractPaymentsIT`, a `@KafkaListener` on `fraud.commands` (group `fraud-stub`).
  - By default it replies `FraudApproved` with score 0.
  - `FraudStub.reject(UUID payer)` makes it reply `FraudRejected` for that payer; `FraudStub.silence(UUID payer)` makes it never reply.
  - `FraudStub.reset()` runs in `@AfterEach`.
- [ ] **Step 2: Write the failing tests** in `FraudStepIT`:
  - `transferWaitsForFraudThenPosts`: 202 with status `FRAUD_PENDING`; `ledger.commands` gets no message for the saga before the approval and exactly one `LedgerPostRequested` after it.
  - `fraudRejectionEndsSagaWithoutLedgerCommand`: rejected payer → status `REJECTED_FRAUD`, `failureReason=FRAUD_SUSPECTED`, `terminal=true`. No ledger command, and `TransferFailed` carries payer, payee and amount.
  - `rejectedChargePaymentReturnsChargeToPending`: the charge is `PENDING` again and payable by another payer.
  - `rejectionReleasesNightLimit`: `MutableClock` at 21:00 São Paulo, PERSON payer 60_000 rejected → a following 100_000 transfer is accepted.
  - `fraudTimeoutFailsAndReleasesLimit` (**failure test 10, service level**): silenced payer at night, `saga.retry-after=1s`, `saga.max-attempts=3`. Three `FraudCheckRequested` are emitted, then `FAILED` / `FRAUD_TIMEOUT`, the reservation is released, and no ledger command is sent.
  - `lateApprovalAfterTimeoutIsIgnored` (Review Focus 1): after the previous scenario, publish `FraudApproved` for that saga. The status stays `FAILED` and no `LedgerPostRequested` appears within 3 s.
  - `depositAndRefundSkipFraud`: they go straight to `POST_REQUESTED`, and `FraudStub` sees no command for them.
  - `chargeExpiredCarriesMerchantAndAmount`.
- [ ] **Step 3: Run** `./gradlew :services:payments:test --tests '*FraudStepIT'`. Expected: FAIL.
- [ ] **Step 4: Implement.**
  - V5 recreates the status CHECK with `FRAUD_PENDING` and `REJECTED_FRAUD`, and adds `FRAUD_PENDING` to the partial index `transfers_due_idx`.
  - `start()` handles kinds `TRANSFER` and `CHARGE_PAYMENT`: insert with `FRAUD_PENDING` and enqueue `FraudCheckRequested` (key = payer) instead of the ledger command. The accepted body's `status` reflects the inserted status. `insert` gets a status parameter.
  - `FraudEventListener` follows `LedgerEventListener`'s shape: envelope validation, inbox `"payments"`, MDC `saga_id`, one transaction, DLT via the existing error handler. Add the `NewTopic`s for `fraud.commands`, `fraud.events` and `fraud.events.DLT`.
  - `lockDue` includes `FRAUD_PENDING`. In `redrive`, a `FRAUD_PENDING` saga with `attempts < max` re-emits the check and increments `attempts`. Otherwise it calls `finishFraud(FAILED, "FRAUD_TIMEOUT")` and then `sideEffects.onTerminal`.
- [ ] **Step 5: Run** `./gradlew :services:payments:test`. Expected: all payments tests PASS, including the adapted slice 1–2 ITs.
- [ ] **Step 6: Commit** with message `Add fraud check step to payment saga`.

### Task 3: Notifications service — in-app notifications and webhook config

**Files:**
- Create: `services/notifications/{build.gradle,Dockerfile}`, `src/main/resources/{notifications.yml,db/notifications/V1__notifications.sql}`
- Create: `src/main/java/com/pixwallet/notifications/{NotificationsApplication,ApiExceptionHandler,AccountsClient}.java`, `inapp/{PaymentsEventListener,NotificationRepository,NotificationController}.java`, `webhook/{WebhookEndpointService,WebhookEndpointController,WebhookUrlValidator,DeliveryRepository}.java`
- Test: `src/test/java/com/pixwallet/notifications/{AbstractNotificationsIT,PaymentsEventListenerIT,WebhookEndpointIT,WebhookUrlValidatorTest}.java`
- Modify: `settings.gradle` (`include 'services:notifications'`), `infra/postgres/init.sql` (`CREATE DATABASE notifications;`)

**Interfaces:**
- Consumes: the `payments.events` payloads from Task 2, and accounts `GET /accounts/{id}`.
- Produces:
  - Tables:
    - `notifications(id uuid PK, account_id, type, amount_cents, transfer_id, charge_id, reason, created_at)`, indexed `(account_id, created_at DESC)`
    - `webhook_endpoints(merchant_account_id uuid PK, url, secret, updated_at)`
    - `webhook_deliveries(id uuid PK, merchant_account_id, event_type, body jsonb, status, attempts int default 0, last_status_code int null, last_error text null, next_attempt_at, enqueued bool default false, created_at, delivered_at null)`, with `CHECK status IN ('PENDING','DELIVERED','DEAD','DISCARDED')` and a partial index on `(next_attempt_at) WHERE status='PENDING' AND NOT enqueued`
  - `DeliveryRepository` methods used by Task 4:
    - `lockDue(int limit)`
    - `markEnqueued(UUID)`
    - `lockForAttempt(UUID): Optional<Delivery>` (`FOR UPDATE SKIP LOCKED`, `PENDING` only)
    - `recordSuccess(UUID, int status)`
    - `recordFailure(UUID, Integer status, String error, Instant next)`
    - `markDead(UUID, Integer status, String error)`
    - `markDiscarded(UUID)`
  - `WebhookEndpointService.find(UUID merchant): Optional<Endpoint(url, secret)>`
  - the API in **Contracts**

- [ ] **Step 1: Write `WebhookUrlValidatorTest`.**
  - Every Review Focus 2 input is invalid when private targets are disallowed.
  - With private targets disallowed, `https://example.com/hook` is valid. Inject a resolver that maps `example.com` to `93.184.215.14`; the test does no DNS.
  - With the flag on, `http://localhost:9000/x` is valid.
- [ ] **Step 2: Write the failing ITs.** `AbstractNotificationsIT` starts Postgres 17 + Kafka and stubs accounts with a JDK `HttpServer`. `PaymentsEventListenerIT` publishes envelopes to `payments.events` and covers:
  - each row of the mapping table → the expected notification rows;
  - `TransferFailed` of a deposit → no notification;
  - `redeliveredEventIsProcessedOnce` (Review Focus 3, same envelope twice);
  - `webhookDeliveryCreatedOnlyWhenConfigured`;
  - `unknownEventTypeIsSkipped`;
  - `malformedEnvelopeGoesToDlt` on `payments.events.DLT`.

  `WebhookEndpointIT` covers:
  - `PUT` returns a secret matching `^whsec_[A-Za-z0-9_-]{43}$`, and a second `PUT` returns a different secret;
  - `GET` never contains `secret`;
  - a PERSON account → 422 `NOT_A_MERCHANT`;
  - an unknown account → 404;
  - accounts down → 503;
  - `DELETE` → 204, then `GET` → 404;
  - the notifications list is ordered newest first and the `limit` bounds are validated.
- [ ] **Step 3: Run** `./gradlew :services:notifications:test`. Expected: FAIL.
- [ ] **Step 4: Implement.**
  - The listener uses the slice 1 listener shape: inbox `"notifications"` and one transaction for the notifications and delivery rows.
  - Webhook bodies are built from the event at consumption time and stored in `body`.
  - Error handler: the same DLT recoverer pattern as payments `KafkaConfig`, plus a `NewTopic` for `payments.events.DLT`.
  - Logs mask account ids and never include the secret or full URL query strings.
- [ ] **Step 5: Run** `./gradlew :services:notifications:test`. Expected: PASS.
- [ ] **Step 6: Commit** with message `Add notifications service with in-app notifications and webhook config`.

### Task 4: Webhook delivery via SQS (ElasticMQ)

**Files:**
- Create: `services/notifications/src/main/java/com/pixwallet/notifications/webhook/{SqsConfig,DeliveryDispatcher,DeliveryWorker,WebhookSigner}.java`
- Test: `WebhookSignerTest.java`, `WebhookDeliveryIT.java`
- Modify: `services/notifications/build.gradle` (AWS SDK v2 BOM + `sqs`), `AbstractNotificationsIT` (adds an `elasticmq-native` container), `notifications.yml`

**Interfaces:**
- Consumes: `DeliveryRepository` and `WebhookEndpointService` from Task 3.
- Produces:
  - `WebhookSigner.sign(String secret, long unixSeconds, String body): String`, which returns the full header value `t=…,v1=…`
  - Config keys:
    - `aws.sqs.endpoint` (optional)
    - `webhooks.queue=webhook-deliveries`, `webhooks.dlq=webhook-deliveries-dlq`
    - `webhooks.backoff-base`, `webhooks.backoff-cap`, `webhooks.give-up-after`
    - `webhooks.allow-private-targets`
    - `webhooks.poll-wait=1s`

- [ ] **Step 1: Write `WebhookSignerTest`.** Secret `whsec_test`, t=`1700000000`, body `{"a":1}`. The expected value is computed in the test with JDK `Mac` and must equal `sign(...)`. Also check the output format `^t=1700000000,v1=[0-9a-f]{64}$`.
- [ ] **Step 2: Write the failing `WebhookDeliveryIT` tests.** They use ElasticMQ, a JDK `HttpServer` merchant stub, `backoff-base=200ms`, `give-up-after=3s`.
  - `failsThenSucceedsWithSameDeliveryId` (**failure test 13**): the stub returns 500, then 200. It receives exactly 2 requests with the same `X-Delivery-Id`, each with a valid signature for its own `t`. The delivery ends `DELIVERED` with `attempts=2` and `lastStatusCode=200`.
  - `givesUpAfterWindowAndSendsToDlq`: the stub always returns 503 → `DEAD`, and the delivery id is in `webhook-deliveries-dlq`.
  - `removedEndpointDiscardsDelivery` (Review Focus 4): no HTTP call is made and the status is `DISCARDED`.
  - `hangingEndpointDoesNotBlockOthers` (Review Focus 5): merchant A's stub sleeps 30 s, merchant B's returns 200. B is `DELIVERED` within 10 s; A has `attempts>=1`, a `lastError` containing `timeout`, and is still `PENDING`.
  - `duplicateQueueMessageDoesNotDoublePost`: send the same delivery id to the queue twice → one HTTP request.
- [ ] **Step 3: Run** `./gradlew :services:notifications:test --tests '*WebhookDeliveryIT'`. Expected: FAIL.
- [ ] **Step 4: Implement.**
  - `SqsConfig` creates both queues at startup if missing (`createQueue` is idempotent) and sets the `RedrivePolicy` with `maxReceiveCount=5`.
  - `DeliveryDispatcher` runs `@Scheduled(fixedDelay=500)`. In one transaction it runs `lockDue(50)`, `sendMessage(body=deliveryId)` and `markEnqueued`. A send failure throws, so the transaction rolls back and is retried on the next tick.
  - `DeliveryWorker` runs `@Scheduled(fixedDelay=100)` and calls `receiveMessage` (max 10 messages, wait `poll-wait`, visibility 30 s). Each message is handled in its own transaction:
    - `lockForAttempt` returns empty → delete the message;
    - no endpoint → `markDiscarded`;
    - otherwise POST with the JDK `HttpClient` (`Redirect.NEVER`) and record the attempt. Record `lastError` truncated to 200 characters; it must never contain the secret.

    Delete the message after the transaction commits. Messages are processed in parallel on a bounded executor of 4 threads, so one hanging endpoint does not block the others. Mark this with `// shortcut: holds the row lock during the HTTP call (≤7 s); use a lease column if attempts get slow or numerous`.
- [ ] **Step 5: Run** `./gradlew :services:notifications:test`. Expected: PASS.
- [ ] **Step 6: Commit** with message `Deliver signed merchant webhooks through SQS with retries and DLQ`.

### Task 5: System tests and compose

**Files:**
- Modify: `tests/system/build.gradle` (add `:services:notifications`; Testcontainers is already present), `SystemHarness.java`, `MoneyPathSystemTest.java` / `ChargeSystemTest.java` (only where amounts or velocity collide), `docker-compose.yml`, `web/nginx.conf`, `.dockerignore`
- Create: `tests/system/src/test/java/com/pixwallet/system/FraudAndWebhookSystemTest.java`

**Interfaces:**
- Consumes: everything above.
- Produces:
  - `SystemHarness.Service.NOTIFICATIONS`, `SystemHarness.notifications()`
  - `SystemHarness.stopFraud()` / `startFraud()`
  - compose services `elasticmq` (`127.0.0.1:9324`), `fraud`, `notifications` (`127.0.0.1:8084`, env `AWS_SQS_ENDPOINT=http://elasticmq:9324`, `WEBHOOKS_ALLOW_PRIVATE_TARGETS=true`), all in profile `core`; `web` depends on `notifications`

- [ ] **Step 1: Update `SystemHarness`.**
  - Add one shared `Network`. Postgres gets alias `postgres`; Kafka gets alias `kafka` plus `withListener("kafka:19092")`.
  - The fraud container is built with `ImageFromDockerfile` from `../../services/fraud`. Its env: `ConnectionStrings__Fraud=Host=postgres;Port=5432;Database=fraud;Username=pix;Password=pix`, `Kafka__BootstrapServers=kafka:19092`, `Fraud__MaxAmountCents=5000000`, `Fraud__VelocityMaxPerMinute=100000`, `Fraud__VelocityWarnPerMinute=100000`. The raised velocity thresholds keep slice 1's 100-concurrent-transfer test valid.
  - Add an ElasticMQ container. Start notifications in-process with `aws.sqs.endpoint`, `webhooks.allow-private-targets=true`, `webhooks.backoff-base=200ms`.
  - Grep the existing system tests for single transfers above 5_000_000 cents and lower them.
- [ ] **Step 2: Write the failing tests** in `FraudAndWebhookSystemTest`:
  - `transferPassesFraudAndCompletes`.
  - `transferAboveFraudLimitIsRejectedAndMovesNoMoney`: 6_000_000 cents after a deposit of 7_000_000 → `REJECTED_FRAUD`; balances unchanged; the invariant check passes; the payer has a `TRANSFER_FAILED` notification.
  - `fraudDownFailsSagaThenRecovers` (**failure test 10, system level**):
    1. `stopFraud()`, then transfer → `FAILED` / `FRAUD_TIMEOUT` within 15 s; balances unchanged.
    2. `startFraud()`, then a new transfer → `COMPLETED`.
  - `paidChargeSendsSignedWebhook`: the merchant configures its webhook to a JDK stub. A paid charge → the stub gets `charge.paid` with a valid signature for the returned secret. Both parties get in-app notifications.
- [ ] **Step 3: Run** `./gradlew :tests:system:test`. Expected: FAIL first, then PASS after the harness and fixes.
- [ ] **Step 4: Bring compose up.** Run `docker compose --profile core up -d --build`, then `curl -fs localhost:8084/actuator/health`. Expected: `UP`. Then run `docker compose --profile core down`.
- [ ] **Step 5: Commit** with message `System tests for fraud step and webhooks; compose services`.

### Task 6: Web — notifications, webhook config, fraud statuses

**Files:**
- Create: `web/src/wallet/Notifications.tsx` (+ test), `web/src/merchant/WebhookConfig.tsx` (+ test), `web/src/merchant/WebhookDeliveries.tsx`
- Modify: `web/src/api.ts`, `web/src/messages.ts`, `web/src/wallet/Wallet.tsx`, `web/src/merchant/Merchant.tsx`

**Interfaces:**
- Consumes: the notifications API, and `status` / `failureReason` from payments.
- Produces: pt-BR labels:
  - statuses `FRAUD_PENDING` "Em análise de segurança", `REJECTED_FRAUD` "Recusada pela análise de segurança"
  - reasons `FRAUD_SUSPECTED`, `FRAUD_TIMEOUT`
  - every notification type and delivery status
  - error codes `INVALID_WEBHOOK_URL`, `NOT_A_MERCHANT`, `WEBHOOK_NOT_CONFIGURED`

- [ ] **Step 1: Write the failing tests.**
  - `Notifications.test.tsx`: renders the backend list with pt-BR labels and money formatting.
  - `WebhookConfig.test.tsx`:
    - sends the typed URL unchanged (no client validation) and shows the backend's `INVALID_WEBHOOK_URL` message;
    - after a successful save, shows the secret once with "Copiar" and a warning that it will not be shown again;
    - a reload shows only the URL.
- [ ] **Step 2: Run** `npm test` in `web`. Expected: FAIL.
- [ ] **Step 3: Implement.** Notifications and deliveries poll every 5 s. The thin-client rule applies: the front never decides delivery or retry state.
- [ ] **Step 4: Run** `npm test && npm run build`. Expected: PASS.
- [ ] **Step 5: Commit** with message `Web: notifications, merchant webhook config and delivery log`.

### Task 7: Documentation

**Files:**
- Modify: `README.md` (scope, run, services table, pt-BR summary), `docs/README.pt-BR.md`, `docs/architecture.md` (fraud, notifications, ElasticMQ; .NET rationale), `docs/event-flows.md` (fraud command/events, the changed payloads, sequence diagrams for the fraud step, fraud timeout and webhook delivery), `docs/failure-modes.md` (tests 10, 13, 14 move from "planned" to full entries; the Review Focus cases become a short "Edge cases" list)
- Create ADRs:
  - `docs/adr/0011-dotnet-fraud-service.md`
  - `0012-fraud-before-ledger.md`: timeout fails without a cancel round-trip because no ledger command exists yet
  - `0013-webhook-delivery-sqs.md`: DB schedule + SQS work queue + redrive DLQ + signature scheme
  - `0014-elasticmq-instead-of-localstack.md`

- [ ] **Step 1: Write the docs.** Every failure entry names its test exactly, for example `FraudStepIT#fraudTimeoutFailsAndReleasesLimit`, `FraudAndWebhookSystemTest#fraudDownFailsSagaThenRecovers`, `WebhookDeliveryIT#failsThenSucceedsWithSameDeliveryId`, `FraudServiceIT.PoisonMessageGoesToDltAndOthersFlow`. The webhook section shows how a merchant verifies `X-Signature`.
- [ ] **Step 2: Check names and links.** Every test name cited in the docs must exist (`grep` each). Check relative links with the slice 1 link-check script.
- [ ] **Step 3: Final full build.** Run `./gradlew build`, `dotnet test services/fraud/Fraud.slnx`, and `npm test && npm run build` in `web`. Expected: all green.
- [ ] **Step 4: Commit** with message `Docs for slice 3: fraud step, notifications, webhooks`.
