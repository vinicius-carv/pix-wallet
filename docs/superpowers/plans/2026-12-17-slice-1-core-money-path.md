# Slice 1 — Core Money Path Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Accounts with PIX keys, simulated deposits and PIX transfers between wallets, moved by an orchestrated saga over Kafka with outbox/inbox and idempotency, proven by failure tests 1–4, 7–9 and 15, and documented.

**Architecture:** Three Spring Boot services (accounts, payments, ledger), each with its own Postgres database, and a shared `libs/messaging` library for the event envelope, transactional outbox and inbox. Payments resolves the PIX key synchronously from accounts, then drives the saga by commands to the ledger over Kafka. The ledger posts double-entry atomically under ordered row locks and answers with events. A `tests/system` module runs all three services in one JVM against shared Testcontainers to prove the cross-service failure cases.

**Tech Stack:** Java 21, Spring Boot 4.0.x (latest patch; Spring Web, JDBC `JdbcClient`, spring-kafka, Spring Data Redis, Validation, Actuator), Flyway, PostgreSQL 17, Apache Kafka 3.9+ (KRaft), Redis 7, Gradle multi-project (Groovy DSL, wrapper), JUnit 5, AssertJ, Awaitility, Testcontainers.

**Spec:** `docs/superpowers/specs/2026-12-17-pix-wallet-design.md` (read §5, §7, §8, §13, §14 before starting).

## Global Constraints

- Money is `long amountCents` in BRL everywhere: API, DB (`BIGINT`), events. Never `double`/`BigDecimal` in the domain.
- Every money-moving POST requires an `Idempotency-Key` header (1–64 chars, `[A-Za-z0-9_-]`); missing or invalid → `400`.
- Each service owns its own database (`accounts`, `payments`, `ledger`); no service reads another's tables.
- Events: JSON envelope `{eventId: UUID, type: String, schemaVersion: int, aggregateId: String, occurredAt: ISO-8601, payload: object}`; Kafka key = partition key named per topic below; record header `traceparent` copied from the outbox `headers` column when present (filled in slice 4).
- Producer config: `enable.idempotence=true`, `acks=all`. Consumers commit offsets only after their DB transaction commits.
- Structured JSON console logs (`logging.structured.format.console=ecs`); MDC keys `saga_id`, `transfer_id` when known; never log CPF or PIX key values in clear — mask all but the last 2 characters.
- System cash-in account id: `00000000-0000-0000-0000-000000000001` (the only ledger account allowed to go negative).
- No authentication in this slice (Keycloak arrives in slice 5); services bind to localhost via compose.
- Base package `com.pixwallet.<service>`; shared library package `com.pixwallet.messaging`.
- Commits end with the two attribution lines: `Generated with AI` and `Co-Authored-By: AI <ai@example.com>`.

## Topics (fixed for this slice)

| Topic | Producer | Consumers | Key | Types |
|---|---|---|---|---|
| `ledger.commands` | payments | ledger | debit account id | `LedgerPostRequested`, `LedgerCancelRequested` |
| `ledger.events` | ledger | payments | saga id | `LedgerPosted`, `LedgerRejected`, `LedgerCancelled` |
| `payments.events` | payments | (none yet; slice 3+) | transfer id | `TransferCompleted`, `TransferFailed` |

Payloads: `LedgerPostRequested{sagaId, debitAccountId, creditAccountId, amountCents}`, `LedgerCancelRequested{sagaId}`, `LedgerPosted{sagaId, postingId}`, `LedgerRejected{sagaId, reason}` (`INSUFFICIENT_FUNDS`), `LedgerCancelled{sagaId}`, `TransferCompleted{transferId, payerAccountId, payeeAccountId, amountCents}`, `TransferFailed{transferId, status, reason}`.

## Review Focus

1. Amount `0`, negative, or above `10_000_000_000` (R$ 100 milhões) → `400 INVALID_AMOUNT`. Validation runs before `IdempotencyService.begin`, so no record is stored and a corrected body with the same key is accepted. Test in Task 6.
2. Transfer where the payer and payee are the same account → `422 SAME_ACCOUNT`. Test in Task 6.
3. PIX keys typed in different formats (`Ana@Mail.com` vs `ana@mail.com`, `+55 (11) 98888-7777` vs `+5511988887777`) must resolve to the same key and can't be registered twice. Test in Task 4.
4. A payer that never received money (no ledger balance row) → transfer ends `REJECTED_FUNDS`, not an error. Test in Task 2.
5. Unknown PIX key → `404 PIX_KEY_NOT_FOUND`. Retrying with the same `Idempotency-Key` replays the same 404, and the same request with a new key is evaluated again. Test in Task 6.

---

### Task 1: Repository scaffold and messaging library (envelope, outbox, inbox)

**Files:**
- Create: `settings.gradle`, `build.gradle`, `gradle.properties`, Gradle wrapper, `.gitignore`, `.gitattributes` (`* text=auto eol=lf`, `*.bat eol=crlf`)
- Create: `docker-compose.yml` (profile `core`: `postgres:17` with `infra/postgres/init.sql` creating DBs `accounts`, `payments`, `ledger`; `apache/kafka:3.9.0` KRaft single node; `redis:7`)
- Create: `.github/workflows/ci.yml` (`./gradlew build` on ubuntu-latest, Java 21 Temurin)
- Create: `libs/messaging/src/main/java/com/pixwallet/messaging/EventEnvelope.java`
- Create: `libs/messaging/src/main/java/com/pixwallet/messaging/outbox/OutboxWriter.java`, `OutboxRelay.java`, `OutboxProperties.java`
- Create: `libs/messaging/src/main/java/com/pixwallet/messaging/inbox/Inbox.java`
- Create: `libs/messaging/src/main/java/com/pixwallet/messaging/MessagingAutoConfiguration.java` (+ `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`)
- Create: `libs/messaging/src/main/resources/db/messaging/V1000__outbox_inbox.sql` (Flyway location each service adds)
- Test: `libs/messaging/src/test/java/com/pixwallet/messaging/OutboxInboxIT.java`

**Interfaces:**
- Produces:
  - `record EventEnvelope(UUID eventId, String type, int schemaVersion, String aggregateId, Instant occurredAt, JsonNode payload)` with `static EventEnvelope of(String type, String aggregateId, Object payload)` and `<T> T payloadAs(Class<T>)`.
  - `OutboxWriter.enqueue(String topic, String key, EventEnvelope event)`: must be called inside an existing transaction (`Propagation.MANDATORY`).
  - `OutboxRelay`: `@Scheduled` every `outbox.relay.interval` (default `200ms`). Each run takes up to 100 unsent rows with `SELECT … FOR UPDATE SKIP LOCKED ORDER BY id`, sends them synchronously (`send(...).get(10s)`) and sets `sent_at`, all in one transaction. A send failure rolls the batch back. Test hooks `pause()` / `resume()` / `isPaused()`; when `outbox.relay.enabled=false` it starts paused.
  - `Inbox.markProcessed(String consumer, UUID eventId) -> boolean`: inserts into `inbox` with `ON CONFLICT DO NOTHING`; returns `false` for duplicates. Requires a transaction (`MANDATORY`).
  - Tables: `outbox(id BIGSERIAL PK, topic TEXT, msg_key TEXT, envelope JSONB, headers JSONB, created_at TIMESTAMPTZ, sent_at TIMESTAMPTZ NULL)` with a partial index on unsent rows; `inbox(consumer TEXT, event_id UUID, processed_at TIMESTAMPTZ, PRIMARY KEY(consumer, event_id))`.

- [ ] **Step 1: Write `OutboxInboxIT`** (Testcontainers Postgres + Kafka, minimal `@SpringBootApplication` test app inside the test sources)
  - `enqueuedEventIsPublishedOnceCommitted`: in a tx enqueue to `test.topic` key `k1`; Awaitility (10s) consumes exactly 1 record with key `k1` and matching `eventId`; the outbox row has `sent_at` set.
  - `rolledBackTransactionPublishesNothing`: enqueue then throw; after 2s 0 records and 0 outbox rows.
  - `pausedRelayKeepsEventUntilResumed`: `pause()`, enqueue, 1s → 0 records, `sent_at` null; `resume()` → 1 record.
  - `inboxRejectsDuplicate`: `markProcessed("c", id)` → `true`, again → `false`.
- [ ] **Step 2: Run** `./gradlew :libs:messaging:test` → FAIL (classes missing).
- [ ] **Step 3: Implement** the scaffold, the compose file and the library as specified in Interfaces.
- [ ] **Step 4: Run** `./gradlew :libs:messaging:test` → PASS; `docker compose --profile core up -d` → all three containers healthy.
- [ ] **Step 5: Commit** `build: scaffold monorepo and messaging library (outbox, inbox)`.

### Task 2: Ledger posting engine (double-entry, locking, cancel protocol, invariants)

**Files:**
- Create: `services/ledger/build.gradle`, `services/ledger/src/main/java/com/pixwallet/ledger/LedgerApplication.java`
- Create: `services/ledger/src/main/resources/db/migration/V1__ledger.sql`
- Create: `services/ledger/src/main/java/com/pixwallet/ledger/posting/PostingService.java`, `PostingOutcome.java`, `InvariantChecker.java`
- Test: `services/ledger/src/test/java/com/pixwallet/ledger/posting/PostingServiceIT.java`

**Interfaces:**
- Consumes: nothing from Task 1 yet (the outcomes are published in Task 3).
- Produces:
  - Tables: `balances(account_id UUID PK, balance_cents BIGINT, allow_negative BOOLEAN, version BIGINT, CHECK (allow_negative OR balance_cents >= 0))`; `postings(id UUID PK, saga_id UUID UNIQUE, status TEXT CHECK IN ('POSTED','REJECTED','CANCELLED'), reason TEXT NULL, created_at)`; `entries(id BIGSERIAL, posting_id UUID FK, account_id UUID, amount_cents BIGINT)`.
  - `sealed interface PostingOutcome permits Posted(UUID sagaId, UUID postingId), Rejected(UUID sagaId, String reason), Cancelled(UUID sagaId)`.
  - `PostingService.post(UUID sagaId, UUID debitAccountId, UUID creditAccountId, long amountCents) -> PostingOutcome` and `PostingService.cancel(UUID sagaId) -> PostingOutcome`, both `@Transactional`.
  - `InvariantChecker.violations() -> List<String>` (empty = healthy).
  - `PostingService.balance(UUID accountId) -> long` (0 when there is no row).

Algorithm for `post` (one transaction; this ordering is the point of the task):
```
existing = SELECT * FROM postings WHERE saga_id = ? FOR UPDATE  → if found return its outcome
upsert balances rows for both ids (INSERT … ON CONFLICT DO NOTHING; allow_negative = (id == CASH_IN))
lock both rows: SELECT … FROM balances WHERE account_id IN (?,?) ORDER BY account_id FOR UPDATE
INSERT INTO postings (saga_id, …) ON CONFLICT (saga_id) DO NOTHING; if 0 rows → re-read and return the existing outcome
if debit balance - amount < 0 and not allow_negative → status REJECTED reason INSUFFICIENT_FUNDS
else insert two entries (-amount, +amount), update both balances (version+1) → POSTED
```
`cancel`: `INSERT … status CANCELLED ON CONFLICT (saga_id) DO NOTHING`, then return whatever status the row holds.

- [ ] **Step 1: Write `PostingServiceIT`** (Testcontainers Postgres; `@AfterEach` asserts `invariantChecker.violations()` is empty — **test 15**)
  - `depositFromCashInCreditsAccount`: post(CASH_IN→A, 10_000) → `Posted`; `balance(A)==10_000`; `balance(CASH_IN)==-10_000`.
  - `insufficientFundsRejected` (Review Focus 4): post(B→A, 1) with B never seen → `Rejected("INSUFFICIENT_FUNDS")`; `balance(B)==0`.
  - `sameSagaTwiceIsOnePosting` (**test 8**): post twice, same sagaId → both return equal `Posted`, `entries` count 2, balance moved once.
  - `hundredConcurrentPostingsOneAccount` (**test 3**, ledger level): A funded 3_700; 100 threads post(A→B, 100) with distinct sagaIds through a `CountDownLatch` start gate → exactly 37 `Posted`, 63 `Rejected`, `balance(A)==0`.
  - `crossTransfersDoNotDeadlock` (**test 4**): A and B funded 100_000 each; 50 threads A→B and 50 threads B→A of 100, all complete within 30s with no exception; `balance(A)+balance(B)==200_000`.
  - `cancelBeforePostWins`: cancel(s) → `Cancelled`; then post(s, …) → `Cancelled`, no entries.
  - `postBeforeCancelWins`: post(s) → `Posted`; cancel(s) → `Posted`.
  - `concurrentPostAndCancelSingleOutcome`: 50 iterations, each racing post(s) and cancel(s) in two threads → both calls return the same outcome type, and entries exist iff that outcome is `Posted`.
- [ ] **Step 2: Run** `./gradlew :services:ledger:test` → FAIL.
- [ ] **Step 3: Implement** the migration, `PostingService` (algorithm above) and `InvariantChecker`. Invariants: sum of all `entries.amount_cents` = 0; each `balances.balance_cents` = `SUM(entries)` for that account; each POSTED posting has exactly 2 entries summing to 0; non-POSTED postings have none.
- [ ] **Step 4: Run** `./gradlew :services:ledger:test` → PASS.
- [ ] **Step 5: Commit** `feat(ledger): double-entry posting with ordered locks and cancel protocol`.

### Task 3: Ledger messaging and read API

**Files:**
- Create: `services/ledger/src/main/java/com/pixwallet/ledger/messaging/LedgerCommandListener.java`
- Create: `services/ledger/src/main/java/com/pixwallet/ledger/api/LedgerController.java`
- Modify: `services/ledger/src/main/resources/application.yml` (Flyway locations `classpath:db/migration,classpath:db/messaging`; consumer group `ledger`)
- Test: `services/ledger/src/test/java/com/pixwallet/ledger/messaging/LedgerCommandListenerIT.java`, `services/ledger/src/test/java/com/pixwallet/ledger/api/LedgerControllerIT.java`

**Interfaces:**
- Consumes: `PostingService`, `OutboxWriter`, `Inbox`, `EventEnvelope`.
- Produces:
  - Listener on `ledger.commands`. In one transaction: `inbox.markProcessed("ledger", eventId)`; on a duplicate, skip. Otherwise call `post`/`cancel` and enqueue the matching outcome to `ledger.events` with key = sagaId: `LedgerPosted`, `LedgerRejected` or `LedgerCancelled`. A duplicate *command* with a new eventId (a re-emission from a saga timeout) still produces an outcome event, because `post`/`cancel` are idempotent by sagaId.
  - Kafka error handling: `DefaultErrorHandler` with 3 retries and 1s backoff, then `DeadLetterPublishingRecoverer` to `ledger.commands.DLT`.
  - `GET /accounts/{id}/balance` → `{accountId, balanceCents}`; `GET /accounts/{id}/entries?limit=50&before={entryId}` → newest-first list `{entryId, postingId, amountCents, createdAt}`.

- [ ] **Step 1: Write the tests**
  - `postCommandYieldsPostedEvent`: publish `LedgerPostRequested` (CASH_IN→A, 500) → within 10s one `LedgerPosted` on `ledger.events` with key sagaId.
  - `duplicateEventIdProcessedOnce`: publish the same envelope twice → exactly one `LedgerPosted`, one posting.
  - `reemittedCommandNewEventIdRepliesSameOutcome`: same sagaId, 2 different eventIds → 2 `LedgerPosted` with the same postingId, balance moved once.
  - `malformedPayloadGoesToDlt`: publish `{"type":"LedgerPostRequested","payload":{}}` → one record on `ledger.commands.DLT`, and a valid command published afterwards is still processed.
  - `LedgerControllerIT.balanceAndEntries`: after one deposit, balance 500 and 1 entry.
- [ ] **Step 2: Run** `./gradlew :services:ledger:test` → FAIL.
- [ ] **Step 3: Implement** the listener, error handler and controller.
- [ ] **Step 4: Run** `./gradlew :services:ledger:test` → PASS.
- [ ] **Step 5: Commit** `feat(ledger): command listener with inbox dedupe, DLT and read API`.

### Task 4: Accounts service (accounts, CPF, PIX keys, key resolution)

**Files:**
- Create: `services/accounts/build.gradle`, `AccountsApplication.java`, `db/migration/V1__accounts.sql`
- Create: `services/accounts/src/main/java/com/pixwallet/accounts/account/AccountController.java`, `AccountService.java`, `Cpf.java`
- Create: `services/accounts/src/main/java/com/pixwallet/accounts/pixkey/PixKeyController.java`, `PixKeyService.java`, `PixKeyNormalizer.java`
- Test: `services/accounts/src/test/java/com/pixwallet/accounts/CpfTest.java`, `PixKeyNormalizerTest.java`, `AccountsApiIT.java`

**Interfaces:**
- Produces (HTTP, used by payments in Task 6):
  - `POST /accounts {holderName, cpf}` → `201 {accountId, holderName, type:"PERSON"}`; invalid CPF → `400 INVALID_CPF`; duplicate CPF → `409 ACCOUNT_EXISTS`.
  - `POST /accounts/{id}/pix-keys {type: CPF|EMAIL|PHONE|RANDOM, value?}` → `201 {keyType, keyValue}`. For RANDOM the server generates a UUID. A CPF key must equal the account's CPF (`422 CPF_MISMATCH`). Keys are unique system-wide (`409 PIX_KEY_TAKEN`); max 5 keys per account (`422 KEY_LIMIT`).
  - `GET /pix-keys/{value}` → `200 {accountId, holderNameMasked}` or `404 PIX_KEY_NOT_FOUND`. The value is normalized before lookup.
  - `Cpf.isValid(String) -> boolean` (strips non-digits; rejects all-same-digit sequences; checks both check digits).
  - `PixKeyNormalizer.normalize(KeyType, String) -> String`: EMAIL trim + lowercase; PHONE digits only with `+55` prefix (11 national digits required); CPF digits only; RANDOM lowercase UUID.

- [ ] **Step 1: Write the tests**
  - `CpfTest`: `529.982.247-25` valid; `52998224724` invalid; `111.111.111-11` invalid; `123` invalid.
  - `PixKeyNormalizerTest` (Review Focus 3): `Ana@Mail.com ` → `ana@mail.com`; `+55 (11) 98888-7777`, `11988887777`, `5511988887777` → `+5511988887777`; `1198888777` → `IllegalArgumentException`.
  - `AccountsApiIT`: create account; register EMAIL `Ana@Mail.com`; a second account registering `ana@mail.com` → 409; `GET /pix-keys/ANA@mail.com` resolves to the first account; CPF key with a different CPF → 422; 6th key → 422; unknown key → 404.
- [ ] **Step 2: Run** `./gradlew :services:accounts:test` → FAIL.
- [ ] **Step 3: Implement** as specified (unique index on `pix_keys.key_value`, unique on `accounts.cpf`).
- [ ] **Step 4: Run** `./gradlew :services:accounts:test` → PASS.
- [ ] **Step 5: Commit** `feat(accounts): accounts, CPF validation and PIX key registry`.

### Task 5: Payments idempotency store

**Files:**
- Create: `services/payments/build.gradle`, `PaymentsApplication.java`, `db/migration/V1__idempotency.sql`
- Create: `services/payments/src/main/java/com/pixwallet/payments/idempotency/IdempotencyService.java`, `IdempotencyResult.java`, `StoredResponse.java`
- Test: `services/payments/src/test/java/com/pixwallet/payments/idempotency/IdempotencyServiceIT.java`

**Interfaces:**
- Produces:
  - Table `idempotency_keys(key TEXT PK, request_hash TEXT, status TEXT CHECK IN ('IN_PROGRESS','COMPLETED'), response_status INT NULL, response_body JSONB NULL, locked_at TIMESTAMPTZ, completed_at TIMESTAMPTZ NULL)`.
  - `IdempotencyService.begin(String key, String requestHash) -> IdempotencyResult` where `sealed interface IdempotencyResult permits Proceed, Replay(StoredResponse), InProgress, HashMismatch`. An `IN_PROGRESS` row whose `locked_at` is older than `idempotency.stale-after` (default `30s`) is taken over (`UPDATE … WHERE locked_at < now()-interval RETURNING`) → `Proceed`.
  - `complete(String key, StoredResponse response)` (`MANDATORY` tx, so it commits with the business write) also writes Redis `idem:{key}` with TTL 24h *after commit* (`TransactionSynchronization.afterCommit`).
  - `abandon(String key)`: deletes the IN_PROGRESS row (used when the request fails with 5xx before any business write).
  - `record StoredResponse(int status, JsonNode body)`.
  - Request hash = SHA-256 of `method + path + canonical JSON body`.
  - Redis lookups go first; a Redis outage is logged and falls back to the DB (never fails the request).

- [ ] **Step 1: Write `IdempotencyServiceIT`** (Postgres + Redis containers)
  - `firstCallProceedsSecondReplays`: begin → `Proceed`; complete(201,{a:1}); begin same → `Replay` with 201 and `{a:1}`.
  - `differentBodySameKey` (**test 2**): complete; begin with another hash → `HashMismatch`.
  - `concurrentSameKeyOnlyOneProceeds`: 20 threads begin(same key) → exactly 1 `Proceed`, 19 `InProgress`.
  - `staleInProgressIsTakenOver`: insert IN_PROGRESS with `locked_at = now()-1 min` → `Proceed`.
  - `redisDownFallsBackToDb`: stop Redis container; complete then begin → `Replay`.
- [ ] **Step 2: Run** `./gradlew :services:payments:test` → FAIL.
- [ ] **Step 3: Implement** as specified.
- [ ] **Step 4: Run** `./gradlew :services:payments:test` → PASS.
- [ ] **Step 5: Commit** `feat(payments): idempotency key store with Redis replay cache`.

### Task 6: Payments transfer and deposit saga

**Files:**
- Create: `services/payments/src/main/resources/db/migration/V2__transfers.sql`
- Create: `services/payments/src/main/java/com/pixwallet/payments/transfer/TransferController.java`, `TransferService.java`, `TransferStatus.java`, `TransferRepository.java`
- Create: `services/payments/src/main/java/com/pixwallet/payments/transfer/AccountsClient.java` (RestClient; connect timeout 1s, read 2s)
- Create: `services/payments/src/main/java/com/pixwallet/payments/saga/LedgerEventListener.java`, `SagaTimeoutScheduler.java`
- Test: `services/payments/src/test/java/com/pixwallet/payments/transfer/TransferApiIT.java`, `services/payments/src/test/java/com/pixwallet/payments/saga/SagaIT.java`

**Interfaces:**
- Consumes: `IdempotencyService` (Task 5), `OutboxWriter`, `Inbox`, `EventEnvelope` (Task 1), accounts `GET /pix-keys/{value}` (Task 4), ledger topics (Task 3).
- Produces:
  - `enum TransferStatus { POST_REQUESTED, CANCEL_REQUESTED, COMPLETED, REJECTED_FUNDS, FAILED }`. Slice 2/3 insert `LIMIT_RESERVED`, `FRAUD_*` before `POST_REQUESTED`.
  - Table `transfers(id UUID PK, kind TEXT CHECK IN ('TRANSFER','DEPOSIT'), payer_account_id UUID, payee_account_id UUID, amount_cents BIGINT CHECK (amount_cents > 0), status TEXT, attempts INT, next_attempt_at TIMESTAMPTZ, failure_reason TEXT NULL, created_at, updated_at, version BIGINT)`. sagaId = transfer id.
  - `POST /transfers {payerAccountId, pixKey, amountCents}` + `Idempotency-Key` → `202 {transferId, status}`. Validation: `1 ≤ amountCents ≤ 10_000_000_000` (`400 INVALID_AMOUNT`); payee resolved via accounts (`404 PIX_KEY_NOT_FOUND`, stored as completed); payee == payer → `422 SAME_ACCOUNT` (stored); accounts unreachable → `503 ACCOUNTS_UNAVAILABLE` and `abandon(key)`.
  - `POST /deposits {accountId, amountCents}` + `Idempotency-Key` → `202`: same saga with payer = CASH_IN.
  - `GET /transfers/{id}` → `{transferId, kind, status, amountCents, failureReason}`.
  - Creation transaction: insert the transfer (`POST_REQUESTED`, attempts 1, `next_attempt_at = now()+saga.retry-after`), enqueue `LedgerPostRequested` (key = payer account), `complete(key, 202 body)`.
  - `LedgerEventListener` on `ledger.events` (group `payments`). In one transaction: inbox dedupe, then a conditional status update `WHERE id=? AND status IN ('POST_REQUESTED','CANCEL_REQUESTED')`:
    - `LedgerPosted` → `COMPLETED` + `TransferCompleted`
    - `LedgerRejected` → `REJECTED_FUNDS` + `TransferFailed`
    - `LedgerCancelled` → `FAILED` (reason `TIMEOUT`) + `TransferFailed`
    - 0 rows updated → already terminal → ignore.
  - Kafka error handling as in Task 3: 3 retries, 1s backoff, then `ledger.events.DLT`.
  - `SagaTimeoutScheduler` every 1s, selects with `FOR UPDATE SKIP LOCKED` the non-terminal rows where `next_attempt_at < now()`:
    - `POST_REQUESTED` and `attempts < saga.max-attempts` (default 3) → re-enqueue `LedgerPostRequested` (new eventId), `attempts+1`
    - `POST_REQUESTED` at max → `CANCEL_REQUESTED` + enqueue `LedgerCancelRequested`
    - `CANCEL_REQUESTED` → re-enqueue `LedgerCancelRequested`
    - always set `next_attempt_at = now()+saga.retry-after` (default `5s`)
  - Payments **never** moves a saga to `FAILED` on its own; only `LedgerCancelled` does that (spec §7, late-post rule).

- [ ] **Step 1: Write `TransferApiIT`** (accounts mocked with WireMock; Postgres, Redis, Kafka containers; the test reads `ledger.commands`)
  - `createTransferEmitsPostCommand`: 202 `POST_REQUESTED`; one `LedgerPostRequested` with correct accounts/amount, key = payer.
  - `retriedRequestOneTransfer` (**test 1**): the same request + key sent 5 times → 5 identical 202 bodies, 1 row in `transfers`, 1 command.
  - `sameKeyDifferentBody` (**test 2**): → 422.
  - `invalidAmounts` (Review Focus 1): 0, -1, 10_000_000_001 → 400 `INVALID_AMOUNT`; then a valid amount with the same key → 202.
  - `sameAccount` (Review Focus 2): key resolves to the payer → 422 `SAME_ACCOUNT`.
  - `unknownKeyReplays404` (Review Focus 5): 404; same key again → 404 replay without calling WireMock (verify 1 call); new key → WireMock called again.
  - `accountsDownIs503AndRetryable`: WireMock fault → 503; WireMock fixed and same key → 202.
  - `missingIdempotencyKey` → 400.
- [ ] **Step 2: Write `SagaIT`** (fake ledger: the test publishes to `ledger.events` itself)
  - `postedCompletes`: publish `LedgerPosted` → status COMPLETED; one `TransferCompleted` on `payments.events`.
  - `rejectedFunds`: → `REJECTED_FUNDS`.
  - `duplicateLedgerEventIgnored`: the same envelope twice → one `TransferCompleted`.
  - `noReplyReemitsThenCancels` (retry-after 200ms, max-attempts 3): no reply → 3 `LedgerPostRequested` total, then 1+ `LedgerCancelRequested`, status `CANCEL_REQUESTED`; publish `LedgerCancelled` → `FAILED`.
  - `latePostedAfterCancelRequestCompletes`: in `CANCEL_REQUESTED`, publish `LedgerPosted` → `COMPLETED`.
- [ ] **Step 3: Run** `./gradlew :services:payments:test` → FAIL.
- [ ] **Step 4: Implement** as specified.
- [ ] **Step 5: Run** `./gradlew :services:payments:test` → PASS.
- [ ] **Step 6: Commit** `feat(payments): transfer and deposit saga with timeout, re-emission and cancel`.

### Task 7: System failure tests and runnable stack

**Files:**
- Create: `services/{accounts,payments,ledger}/Dockerfile` (multi-stage, `eclipse-temurin:21-jre`, non-root user)
- Modify: `docker-compose.yml` (add the three services to profile `core`, healthchecks on `/actuator/health`)
- Create: `tests/system/build.gradle` (depends on the three service modules)
- Create: `tests/system/src/test/java/com/pixwallet/system/SystemHarness.java` (starts one Postgres container with the three databases, one Kafka, one Redis; boots the three apps with `SpringApplicationBuilder` on random ports, wiring payments → accounts URL; exposes `stop(service)` / `start(service)`, `pauseKafka(Duration)`, `accounts()`, `payments()`, `ledger()` HTTP helpers)
- Test: `tests/system/src/test/java/com/pixwallet/system/MoneyPathSystemTest.java`

**Interfaces:**
- Consumes: the HTTP APIs from Tasks 3, 4 and 6; `InvariantChecker` (via ledger's Spring context).
- Produces: the `./gradlew :tests:system:test` suite. `@AfterEach` asserts `InvariantChecker.violations()` is empty (**test 15**).

- [ ] **Step 1: Write `MoneyPathSystemTest`**
  - `happyPath`: create Ana and Bia, register Bia's EMAIL key, deposit 10_000 to Ana, transfer 2_500 by key → Awaitility 15s `COMPLETED`; balances Ana 7_500, Bia 2_500.
  - `clientRetriesUnderTimeout` (**test 1**, end to end): the same transfer and key 5 times in parallel → 1 transfer id; Ana debited once.
  - `hundredConcurrentTransfers` (**test 3**, end to end): Ana funded 3_700; 100 parallel transfers of 100 with distinct keys → after 60s exactly 37 `COMPLETED`, 63 `REJECTED_FUNDS`; Ana's balance 0.
  - `crashBeforePublish` (**test 7**): pause the payments outbox relay, create the transfer (202), `stop("payments")`, then `start("payments")` with the relay enabled → transfer `COMPLETED`, debited once.
  - `kafkaDown30s` (**test 9**): start a transfer, `pauseKafka(30s)` right after the 202 → after unpause, `COMPLETED` within 60s and debited once.
  - `ledgerDownSettlesExactlyOnce` (retry-after 1s, max-attempts 3): stop ledger, transfer → `CANCEL_REQUESTED`; start ledger → `FAILED`, no debit.
- [ ] **Step 2: Run** `./gradlew :tests:system:test` → failures show what is missing; fix the harness until only real defects remain. Fix any real defects in the owning service, each with a regression test there.
- [ ] **Step 3: Run** `./gradlew build` → all modules PASS.
- [ ] **Step 4: Run** `docker compose --profile core up -d --build`, then the README's curl walkthrough (deposit → transfer → balance) → `COMPLETED` and the expected balances.
- [ ] **Step 5: Commit** `test(system): cross-service failure suite and runnable compose stack`.

### Task 8: Documentation for slice 1

**Files:**
- Create: `README.md` (opens with "Resumo em português"; then what it is, an honest scope note "AWS infrastructure: code only, not deployed — arrives in slice 6", one-command run, curl walkthrough, Mermaid container diagram, test commands, links)
- Create: `docs/README.pt-BR.md`, `docs/architecture.md`, `docs/event-flows.md`, `docs/failure-modes.md`
- Create: `docs/adr/0001-orchestrated-saga.md`, `0002-transactional-outbox-polling-relay.md`, `0003-inbox-deduplication.md`, `0004-ledger-lock-ordering.md`, `0005-money-as-long-centavos.md`, `0006-idempotency-keys.md`, `0007-post-cancel-resolution.md`
- Modify: `.github/workflows/ci.yml` (add the `lychee` link check on `*.md` and `docs/**`)

**Interfaces:**
- Consumes: the facts from Tasks 1–7 (topic table, state machine, test names).
- Produces: `failure-modes.md` entries for tests 1, 2, 3, 4, 7, 8, 9, 15 and ledger-down cancel. Each entry has: scenario, what happens, protecting mechanism, observable signals (log fields / DB state), how to reproduce locally, exact test class#method. Tests 5, 6 and 10–14 are listed as "planned — slice N".

- [ ] **Step 1: Write** the documents. ADRs use the context / options / decision / consequences format and pull options and trade-offs from spec §4 and §8. `event-flows.md` has Mermaid sequence diagrams for transfer success, insufficient funds, and timeout → cancel (with the late-post race).
- [ ] **Step 2: Verify** every test name cited in `failure-modes.md` exists: `grep` each `Class#method` in `tests/` and `services/` → all found.
- [ ] **Step 3: Run** `lychee --offline "**/*.md"` (or the CI job via `act`) → 0 broken links.
- [ ] **Step 4: Commit** `docs: architecture, ADRs, event flows and failure modes for slice 1`.
