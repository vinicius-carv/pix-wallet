# Slice 2 — Charges, Refunds, Night Limit and Web UI Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Merchants create QR charges (real BR Code EMV with CRC16), payers pay them by "copia e cola", merchants refund fully or partially, PERSON payers are bound by the R$ 1.000 night limit, all proven by failure tests 5, 6, 11 and 12, with a React wallet and merchant panel over REST, and documented.

**Architecture:** No new service. Charge payments and refunds reuse the slice 1 transfer saga unchanged on the ledger side: a charge payment is a `transfers` row of kind `CHARGE_PAYMENT` (payer → merchant), a refund is a row of kind `REFUND` (merchant → original payer). Payments owns the charge state machine, the refund reservation and the night-limit reservation; all three are taken in the same DB transaction that creates the saga row, and released by one compensation hook (`SagaSideEffects`) that runs in the transaction where the ledger reply finishes the saga. The web app is a Vite React SPA served by nginx, which proxies `/api/{accounts,payments,ledger}` to the three services.

**Tech Stack:** Slice 1 stack (Java 21, Spring Boot 4.0.x, JdbcClient, Flyway, Kafka, Redis, Testcontainers) + ZXing `com.google.zxing:core` and `javase` 3.5.x (QR PNG). Web: Node 22, Vite, React 19, TypeScript (strict), Vitest + React Testing Library, nginx 1.27-alpine.

**Spec:** `docs/superpowers/specs/2026-12-17-pix-wallet-design.md` (read §5, §7 "Charge payment", "Refund rules", "Night limit scope", §8.3, §8.4, §8.8 tests 5/6/11/12, §12, §14 slice 2).

## Global Constraints

- All slice 1 Global Constraints still apply (money as `long` centavos, `Idempotency-Key` rules, own DB per service, event envelope, ECS logs with masking, CASH_IN id, no auth, package names, commit attribution lines).
- Night limit: R$ 1.000,00 = `100_000` cents, total reserved per PERSON payer per night window; window 20:00–06:00 `America/Sao_Paulo`; window key = the local date of the 20:00 that opens it; decided by the saga's creation time. Applies to `TRANSFER` and `CHARGE_PAYMENT` only; never to `DEPOSIT`, `REFUND`, or MERCHANT payers.
- Time in payments comes from an injected `java.time.Clock` bean (system UTC in production); no `Instant.now()` / DB `now()` in decision logic, so tests can move time.
- Charge state machine: `PENDING → PAYING → PAID | EXPIRED`, `PAYING → PENDING` on payment failure. Every transition is one conditional `UPDATE … WHERE id=? AND status=?` (plus time condition where stated); 0 rows = lost the race.
- Refunds: total `refunded_cents` ≤ charge `amount_cents`, reserved under `SELECT … FOR UPDATE` on the charge row at refund creation, released by compensation. No fraud check, no night limit.
- BR Code: EMV MPM TLV (`ID` 2 digits + `LEN` 2 digits + value), CRC16/CCITT-FALSE (poly `0x1021`, init `0xFFFF`, no reflection, xorout `0`) over the whole payload including `6304`, rendered as 4 uppercase hex digits.
- Web UI copy in Brazilian Portuguese; money shown as `R$ 1.234,56` (`Intl.NumberFormat('pt-BR', {style:'currency', currency:'BRL'})`). Code, identifiers and comments in English.
- No `LIMIT_RESERVED` saga status and no `REJECTED_LIMIT` saga row: the reservation commits with the saga row, and a refused reservation is a synchronous, idempotently stored `422 NIGHT_LIMIT_EXCEEDED` (designer's call; spec §7 lists the states, slice 3 may add them when fraud splits creation from posting).
- A refund is an ordinary ledger posting merchant → original payer under a new saga id; the ledger needs no change in this slice.
- Merchant webhook config and delivery log (§12) arrive with notifications in slice 3.
- **Thin client (owner request):** the web app only sends what the user typed and shows what the backend returns. Every validation, business rule, calculation and security decision lives in the services. The front end never checks amounts, limits, balances, expiry, refundable amounts, charge status transitions or BR Code contents; it never decides which status is final. Allowed in the front end: rendering, pt-BR labels for backend codes/statuses, turning typed text into the request field type (e.g. `"12,34"` → `1234`; text it cannot convert is sent as `null` so the backend answers `INVALID_AMOUNT`), generating the `Idempotency-Key`, polling. Anything the UI needs to decide (show "Devolver"? stop polling? default refund value?) comes as a field computed by the backend.
- Each money-moving form in the web app generates one `Idempotency-Key` (`crypto.randomUUID()`) per submission and reuses it when the user retries that same submission.

## API added in this slice

| Service | Method & path | Body / query | Success |
|---|---|---|---|
| accounts | `POST /accounts` | `{holderName, type: "PERSON"\|"MERCHANT" (default PERSON), cpf?, cnpj?}` | 201 `Account` |
| accounts | `GET /accounts` | `?limit=` (1–100, default 50) | 200 `[Account]` newest first |
| accounts | `GET /accounts/{id}/pix-keys` | — | 200 `[{type, value}]` (value masked) |
| payments | `GET /transfers` | `?accountId=&limit=(1–50, def 20)&before=<transferId>` | 200 `[Transfer]` where account is payer or payee, newest first |
| payments | `POST /charges` | `{merchantAccountId, amountCents, description (≤ 72 chars), expiresInMinutes (1–1440, def 60)}` | 201 `Charge` |
| payments | `GET /charges/{id}` · `GET /charges?merchantAccountId=` | — | 200 `Charge` / `[Charge]` newest first, max 100 |
| payments | `GET /charges/{id}/qr.png` | — | 200 `image/png` 300×300 of `brCode` |
| payments | `POST /charge-payments` | `{payerAccountId, brCode}` | 202 `{transferId, status, chargeId}` |
| payments | `POST /charges/{id}/refunds` | `{amountCents}` | 202 `{transferId, status, chargeId}` |

`Account = {accountId, holderName, type}`. `Transfer` = the slice 1 `GET /transfers/{id}` shape plus `kind`, `chargeId` (nullable) and `terminal` (boolean, computed by payments: true for `COMPLETED`, `REJECTED_FUNDS`, `FAILED`). `Charge = {chargeId, merchantAccountId, amountCents, description, status, expiresAt, refundedCents, refundableCents, brCode, paidByAccountId (nullable)}` where `refundableCents` is computed by payments (`amountCents − refundedCents` when `PAID`, else `0`). All `POST`s in payments require `Idempotency-Key`. Errors use the slice 1 `{code, message}` shape.

New error codes: `INVALID_CNPJ` (400), `CNPJ_ALREADY_REGISTERED` (409), `CPF_KEY_NOT_ALLOWED` (422, merchant registering a CPF key), `ACCOUNT_NOT_FOUND` (404, unknown payer), `NOT_A_MERCHANT` (422), `NIGHT_LIMIT_EXCEEDED` (422), `INVALID_BR_CODE` (400), `CHARGE_NOT_FOUND` (404), `CHARGE_NOT_PAYABLE` (409), `CHARGE_NOT_REFUNDABLE` (422), `REFUND_EXCEEDS_PAID` (422), `INVALID_EXPIRY` (400), `INVALID_DESCRIPTION` (400).

## Events added (topic `payments.events`, key = charge id for charge events)

`ChargePaid{chargeId, merchantAccountId, payerAccountId, amountCents}`, `ChargeExpired{chargeId}`. `TransferCompleted` / `TransferFailed` payloads gain `kind` and `chargeId` (nullable); `schemaVersion` stays 1 (additive).

## Review Focus

1. A charge paid after `expiresAt` but before the expiry job has run must be refused with `409 CHARGE_NOT_PAYABLE` — the payment condition compares `expires_at` with the clock, not with the job's progress. Test in Task 4.
2. A tampered or mistyped "copia e cola" (one character changed, amount field edited, CRC removed, random text) → `400 INVALID_BR_CODE`, and a valid BR Code whose amount differs from the stored charge → `400 INVALID_BR_CODE`; nothing is stored under the idempotency key. Tests in Tasks 3 and 4.
3. A charge payment that fails for funds returns the charge to `PENDING` (payable again by someone with money) and releases the payer's night-limit reservation. Test in Task 4.
4. A refund that the ledger rejects because the merchant has already spent the money must release the refundable amount, so a later smaller refund can still succeed. Test in Task 5.
5. The merchant paying their own charge (`payer = merchant`) → `422 SAME_ACCOUNT`; a MERCHANT account creating a charge for another merchant id is not possible because charges are created only for `merchantAccountId` of type MERCHANT, and a PERSON id there → `422 NOT_A_MERCHANT`. Tests in Task 4.

---

### Task 1: Accounts — merchants, listing, keys per account

**Files:**
- Create: `services/accounts/src/main/resources/db/accounts/V2__merchants.sql`
- Create: `services/accounts/src/main/java/com/pixwallet/accounts/account/Cnpj.java`
- Modify: `AccountController.java`, `AccountService.java`, `PixKeyController.java`, `PixKeyService.java`
- Test: `CnpjTest.java`, `AccountsApiIT.java`

**Interfaces:**
- Produces: endpoints in the API table for accounts; `GET /accounts/{id}` now also serves MERCHANT accounts with `type: "MERCHANT"` (payments relies on `type`).
- Migration: `cpf` becomes nullable; add `cnpj CHAR(14) NULL UNIQUE`; `CHECK ((type='PERSON' AND cpf IS NOT NULL AND cnpj IS NULL) OR (type='MERCHANT' AND cnpj IS NOT NULL AND cpf IS NULL))`.
- `Cnpj.isValid(String raw) -> boolean` (accepts punctuation, validates both check digits, rejects all-same-digit), `Cnpj.digits(String) -> String`.

- [ ] **Step 1: Write tests**
  - `CnpjTest`: `11.222.333/0001-81` and `11222333000181` valid; `11222333000180` invalid; `00000000000000` invalid; 13 digits invalid.
  - `AccountsApiIT.createMerchant`: `POST {holderName:"Padaria Pão Bom", type:"MERCHANT", cnpj:"11.222.333/0001-81"}` → 201, `type=="MERCHANT"`; same CNPJ again → 409 `CNPJ_ALREADY_REGISTERED`; bad CNPJ → 400 `INVALID_CNPJ`; MERCHANT with `cpf` and no `cnpj` → 400 `INVALID_CNPJ`; unknown `type` → 400 `INVALID_REQUEST`.
  - `AccountsApiIT.listAccounts`: after creating 3, `GET /accounts?limit=2` → 2 items, newest first; `limit=0` → 400.
  - `AccountsApiIT.keysOfAccount`: register EMAIL + RANDOM keys → `GET /accounts/{id}/pix-keys` returns both with values masked (all but last 2 chars); unknown account → 404 `ACCOUNT_NOT_FOUND`.
  - `AccountsApiIT.merchantCannotRegisterCpfKey`: → 422 `CPF_KEY_NOT_ALLOWED`; EMAIL key for a merchant → 201.
- [ ] **Step 2: Run** `./gradlew :services:accounts:test` → new tests FAIL.
- [ ] **Step 3: Implement** migration, `Cnpj`, service/controller changes. PERSON creation keeps its current validation and error codes.
- [ ] **Step 4: Run** `./gradlew :services:accounts:test` → PASS (all old tests still green).
- [ ] **Step 5: Commit** `feat(accounts): merchant accounts with CNPJ, account listing, keys per account`.

### Task 2: Payments — clock, payer lookup, night limit, compensation hook, history

**Files:**
- Create: `services/payments/src/main/resources/db/payments/V3__night_limit.sql`
- Create: `services/payments/src/main/java/com/pixwallet/payments/limit/NightWindow.java`, `NightLimitRepository.java`
- Create: `services/payments/src/main/java/com/pixwallet/payments/saga/SagaSideEffects.java`
- Create: `services/payments/src/main/java/com/pixwallet/payments/ClockConfig.java`
- Modify: `AccountsClient.java`, `TransferService.java`, `TransferRepository.java`, `TransferController.java`, `LedgerEventListener.java`, `payments.yml`
- Test: `NightWindowTest.java`, `NightLimitIT.java`, `TransferApiIT.java`, `SagaIT.java`; test helper `MutableClock.java` in test sources

**Interfaces:**
- Consumes: `GET /accounts/{id}` (Task 1) returning `type`.
- Produces:
  - `@Bean Clock clock()` (`Clock.systemUTC()`); tests replace it with `MutableClock extends Clock` (`set(Instant)`, `advance(Duration)`) via `@TestConfiguration` / `@Primary`.
  - `AccountsClient.findAccount(UUID) -> Optional<AccountInfo>`, `record AccountInfo(UUID accountId, String holderName, String type)`; same failure classification as slice 1 `accountExists` (200 → present, 404 + `ACCOUNT_NOT_FOUND` → empty, anything else → `AccountsUnavailableException`). `accountExists` is removed; `deposit()` uses `findAccount(...).isPresent()`.
  - `NightWindow.of(Instant, ZoneId) -> Optional<LocalDate>`: local time ≥ 20:00 → that date; < 06:00 → previous date; otherwise empty.
  - `NightLimitRepository.reserve(UUID payer, LocalDate window, long cents, long limitCents) -> boolean` (upsert row, `SELECT … FOR UPDATE`, reserve only if `reserved + cents ≤ limit`; must run inside the caller's transaction) and `release(UUID payer, LocalDate window, long cents)`.
  - Table `night_limit_usage(account_id UUID, window_start DATE, reserved_cents BIGINT NOT NULL CHECK (reserved_cents >= 0), version BIGINT, PRIMARY KEY (account_id, window_start))`.
  - `transfers` gains `limit_window DATE NULL` (set when a reservation was made) and `charge_id UUID NULL`; `kind` CHECK becomes `('TRANSFER','DEPOSIT','CHARGE_PAYMENT','REFUND')`. `TransferRepository.Transfer` gains `kind`, `chargeId`, `limitWindow`.
  - `SagaSideEffects.onTerminal(Transfer t)`: called by `LedgerEventListener` inside its transaction right after `finish(...)` returns a transfer; when `t.status() != COMPLETED` and `t.limitWindow() != null` → `release(payer, limitWindow, amount)`. Tasks 4 and 5 add their kind branches here.
  - `TransferService.transfer`: payer looked up with `findAccount` inside the idempotent supplier; unknown payer → stored 404 `ACCOUNT_NOT_FOUND`; PERSON payer inside a night window → reservation in the same transaction as the saga row; refused → stored 422 `NIGHT_LIMIT_EXCEEDED`, no transfer row, no outbox row.
  - `GET /transfers?accountId=&limit=&before=` per API table (keyset pagination on `(created_at, id)`); both `GET /transfers` and `GET /transfers/{id}` include `kind`, `chargeId` and `terminal`.
  - Config `night-limit.cents: 100000`, `night-limit.zone: America/Sao_Paulo`.

- [ ] **Step 1: Write tests**
  - `NightWindowTest` (zone `America/Sao_Paulo`): 19:59:59 → empty; 20:00:00 on 2026-12-17 → 2026-12-17; 23:59 → 2026-12-17; 2026-12-18 05:59:59 → 2026-12-17; 06:00:00 → empty.
  - `NightLimitIT.concurrentTransfersNeverExceedLimit` (test 11): clock at 2026-12-17T23:30:00Z (20:30 local); PERSON payer stubbed in WireMock; 20 concurrent `POST /transfers` of 7_000 cents with distinct keys → exactly 14 return 202 (98_000 ≤ 100_000), 6 return 422 `NIGHT_LIMIT_EXCEEDED`; `reserved_cents == 98_000`.
  - `NightLimitIT.daytimeHasNoLimit`: clock 15:00 local → 2 transfers of 60_000 both 202, no `night_limit_usage` rows.
  - `NightLimitIT.merchantPayerHasNoLimit`: payer stubbed as MERCHANT at 21:00 local → 150_000 accepted.
  - `NightLimitIT.failedSagaReleasesReservation`: reserve 60_000 at night, publish `LedgerRejected` for it → status `REJECTED_FUNDS` and `reserved_cents == 0`; a new 90_000 transfer is then accepted.
  - `TransferApiIT.unknownPayerIs404`: payer lookup 404 `ACCOUNT_NOT_FOUND` → stored 404, replayed for same key.
  - `TransferApiIT.historyListsBothSidesNewestFirst`: 3 transfers where A is payer or payee → `GET /transfers?accountId=A&limit=2` → 2 newest; `before=<last id>` → the third; `limit=0` or `51` → 400 `INVALID_REQUEST`.
  - `TransferApiIT.terminalFlag`: `POST_REQUESTED` → `terminal=false`; after `LedgerPosted` → `terminal=true`.
- [ ] **Step 2: Run** `./gradlew :services:payments:test` → new tests FAIL.
- [ ] **Step 3: Implement** as specified in Interfaces. Existing transfer/deposit tests now stub the payer lookup (extend `AbstractPaymentsIT#stubAccount` with a type argument, default PERSON). `AbstractPaymentsIT` installs the `MutableClock` set to a daytime instant (2026-12-17T15:00:00Z) and resets it before each test, so module tests behave the same at any hour. `SystemHarness` boots payments with `--night-limit.cents=10000000000` so the slice 1 system tests (which reserve before the ledger answers) stay deterministic when run at night.
- [ ] **Step 4: Run** `./gradlew :services:payments:test` → PASS.
- [ ] **Step 5: Commit** `feat(payments): night limit reservation, payer lookup, transfer history`.

### Task 3: BR Code — encode, parse, CRC16, QR image

**Files:**
- Create: `services/payments/src/main/java/com/pixwallet/payments/charge/BrCode.java`, `Crc16.java`, `QrImage.java`
- Modify: `services/payments/build.gradle` (ZXing `core` + `javase`)
- Test: `Crc16Test.java`, `BrCodeTest.java`

**Interfaces:**
- Produces:
  - `Crc16.ccittFalse(byte[]) -> int`.
  - `BrCode.encode(UUID chargeId, long amountCents, String merchantName, String city) -> String`. Fields in order: `00`=`01`; `01`=`12` (single-use dynamic); `26` = { `00`=`br.gov.bcb.pix`, `25`=`pix.pixwallet.local/c/<chargeId>` }; `52`=`0000`; `53`=`986`; `54`= amount as `#0.00` with `.` (e.g. `123.45`); `58`=`BR`; `59`= merchant name upper-cased, accents stripped, non `[A-Z0-9 ]` removed, max 25 chars; `60`= city same rule, max 15 (`SAO PAULO`); `62` = { `05`=`***` }; `63`=CRC.
  - `BrCode.parse(String) -> Parsed` with `record Parsed(UUID chargeId, long amountCents)`; throws `BrCode.InvalidBrCodeException` on: bad TLV structure, missing `6304` at the end, CRC mismatch, GUI ≠ `br.gov.bcb.pix`, URL not matching `pix.pixwallet.local/c/<uuid>`, amount missing/not `\d+\.\d{2}`. Leading/trailing whitespace is trimmed before parsing.
  - `QrImage.png(String payload, int size) -> byte[]` (ZXing `QRCodeWriter`, error correction M, margin 2).

- [ ] **Step 1: Write tests**
  - `Crc16Test`: `"123456789"` → `0x29B1`.
  - `BrCodeTest.roundTrip`: encode(id, 12_345, "Padaria Pão Bom", "São Paulo") → parse returns same id and 12_345; payload contains `5409123.45`, `5915PADARIA PAO BOM`, `6009SAO PAULO`, ends with `6304` + 4 hex chars.
  - `BrCodeTest.rejectsTampering`: flip one char in the amount → exception; remove last 4 chars → exception; `"hello"` → exception; payload with GUI changed (and CRC recomputed) → exception.
  - `BrCodeTest.longNameTruncated`: 40-char name → field `59` value length 25.
  - `BrCodeTest.qrDecodes`: `QrImage.png(payload, 300)` decodes back (ZXing `MultiFormatReader`) to `payload`.
- [ ] **Step 2: Run** `./gradlew :services:payments:test --tests '*BrCode*' --tests '*Crc16*'` → FAIL.
- [ ] **Step 3: Implement** the three classes.
- [ ] **Step 4: Run** the same command → PASS.
- [ ] **Step 5: Commit** `feat(payments): BR Code EMV encoder/parser with CRC16 and QR image`.

### Task 4: Charges — create, pay by BR Code, expiry, state machine (tests 5 and 6)

**Files:**
- Create: `services/payments/src/main/resources/db/payments/V4__charges.sql`
- Create: `services/payments/src/main/java/com/pixwallet/payments/charge/ChargeController.java`, `ChargeService.java`, `ChargeRepository.java`, `ChargeStatus.java`, `ChargeExpiryJob.java`
- Modify: `SagaSideEffects.java`, `LedgerEventListener.java` (kind/chargeId in `TransferCompleted`/`TransferFailed`), `KafkaConfig.java` if needed
- Test: `ChargeApiIT.java`, `ChargeConcurrencyIT.java`

**Interfaces:**
- Consumes: `BrCode`, `QrImage` (Task 3); `findAccount`, `NightLimitRepository`, `SagaSideEffects`, `Clock`, `transfers.kind/charge_id/limit_window` (Task 2); `IdempotencyService` and the saga start path from slice 1.
- Produces:
  - Table `charges(id UUID PK, merchant_account_id UUID, amount_cents BIGINT CHECK > 0, description TEXT, status TEXT CHECK IN ('PENDING','PAYING','PAID','EXPIRED'), expires_at TIMESTAMPTZ, br_code TEXT, paid_by_account_id UUID NULL, paying_transfer_id UUID NULL, refunded_cents BIGINT NOT NULL DEFAULT 0 CHECK (refunded_cents BETWEEN 0 AND amount_cents), created_at TIMESTAMPTZ, version BIGINT)`; index `(merchant_account_id, created_at DESC)`; partial index on `expires_at WHERE status='PENDING'`.
  - `ChargeRepository.markPaying(UUID id, UUID payer, UUID transferId, Instant now) -> boolean`: `UPDATE … SET status='PAYING', paid_by_account_id, paying_transfer_id WHERE id=? AND status='PENDING' AND expires_at > :now`.
  - `ChargeRepository.markPaid(UUID id, UUID transferId) -> boolean` (`WHERE status='PAYING' AND paying_transfer_id=?`), `backToPending(UUID id, UUID transferId) -> boolean` (same guard; clears payer/transfer), `expireDue(Instant now, int limit) -> List<UUID>` (`UPDATE … SET status='EXPIRED' WHERE status='PENDING' AND expires_at <= :now … RETURNING id`, batch via `id IN (SELECT … FOR UPDATE SKIP LOCKED LIMIT n)`).
  - `ChargeService.create(key, body)`, `pay(key, body)`, `get`, `list` per API table. `pay`: parse BR Code (invalid → 400 `INVALID_BR_CODE`, not stored); load charge (missing → stored 404 `CHARGE_NOT_FOUND`); parsed amount ≠ stored amount → 400 `INVALID_BR_CODE` (not stored); payer lookup (unknown → stored 404 `ACCOUNT_NOT_FOUND`); payer = merchant → stored 422 `SAME_ACCOUNT`; then in ONE transaction: `markPaying` (false → stored 409 `CHARGE_NOT_PAYABLE`), night-limit reservation for PERSON payers (refused → rollback, roll back the charge and limit changes, then store 422 `NIGHT_LIMIT_EXCEEDED`), insert `transfers` row kind `CHARGE_PAYMENT` with `charge_id`, outbox `LedgerPostRequested`, stored 202.
  - `ChargeExpiryJob`: `@Scheduled(fixedDelay = 1000)` calls `expireDue(clock.instant(), 100)` in a transaction and enqueues `ChargeExpired` per id.
  - `SagaSideEffects` for `CHARGE_PAYMENT`: COMPLETED → `markPaid` + enqueue `ChargePaid`; any failure → `backToPending` (plus the Task 2 limit release).

- [ ] **Step 1: Write tests**
  - `ChargeApiIT.createAndGet`: merchant stubbed (MERCHANT, holderName "Padaria Pão Bom") → 201, `status PENDING`, `expiresAt = clock + 60min`, `refundableCents == 0`, `brCode` parses to the charge id and amount; `GET /charges/{id}/qr.png` → 200 `image/png`; `GET /charges?merchantAccountId=` lists it.
  - `ChargeApiIT.createValidation`: PERSON id → 422 `NOT_A_MERCHANT`; `expiresInMinutes` 0 or 1441 or `"abc"` → 400 `INVALID_EXPIRY`; description 73 chars → 400 `INVALID_DESCRIPTION`; amount 0 → 400 `INVALID_AMOUNT`.
  - `ChargeApiIT.payCompletes`: pay → 202 with `chargeId`; charge `PAYING`; publish `LedgerPosted` for the transfer → charge `PAID`, `paidByAccountId` = payer, `refundableCents == amountCents`, one `ChargePaid` outbox row.
  - `ChargeApiIT.failedPaymentReturnsToPending` (Review Focus 3): at night, pay → publish `LedgerRejected` → charge `PENDING`, payer `reserved_cents == 0`; a second payer can pay it.
  - `ChargeApiIT.badBrCodes` (Review Focus 2): one char changed → 400 `INVALID_BR_CODE`; valid code with recomputed CRC but different amount → 400 `INVALID_BR_CODE`; same `Idempotency-Key` then succeeds with the correct code (nothing stored).
  - `ChargeApiIT.selfPayment` (Review Focus 5): payer = merchant → 422 `SAME_ACCOUNT`.
  - `ChargeApiIT.paidAfterExpiryTimeBeforeJob` (Review Focus 1): pause scheduling or set clock past `expiresAt` without running the job → pay → 409 `CHARGE_NOT_PAYABLE`.
  - `ChargeConcurrencyIT.twoPayersOnePaid` (test 5): 2 payers, 20 rounds each on a fresh charge, both `POST /charge-payments` released together by a latch → each round exactly one 202 and one 409 `CHARGE_NOT_PAYABLE`; one `CHARGE_PAYMENT` transfer row per charge.
  - `ChargeConcurrencyIT.paymentRacingExpiry` (test 6): 50 rounds on fresh charges with `expires_at = T`; concurrently `markPaying(id, payer, tx, T.minusMillis(1))` and `expireDue(T, 100)` → each round exactly one returns success and the final status is `PAYING` xor `EXPIRED`.
  - `ChargeConcurrencyIT.expiryJobEmitsEvent`: advance clock past `expiresAt`, wait ≤ 3s → `EXPIRED` and one `ChargeExpired` outbox row.
- [ ] **Step 2: Run** `./gradlew :services:payments:test --tests '*Charge*'` → FAIL.
- [ ] **Step 3: Implement** as specified.
- [ ] **Step 4: Run** `./gradlew :services:payments:test` → PASS (whole module).
- [ ] **Step 5: Commit** `feat(payments): QR charges with conditional state machine and expiry`.

### Task 5: Refunds (test 12)

**Files:**
- Create: `services/payments/src/main/java/com/pixwallet/payments/charge/RefundService.java`
- Modify: `ChargeController.java`, `ChargeRepository.java`, `SagaSideEffects.java`
- Test: `RefundIT.java`

**Interfaces:**
- Consumes: charges (Task 4), saga start path, `SagaSideEffects`.
- Produces:
  - `ChargeRepository.lockForRefund(UUID id) -> Optional<Charge>` (`SELECT … FOR UPDATE`), `addRefunded(UUID id, long cents)`, `releaseRefunded(UUID id, long cents)`.
  - `RefundService.refund(key, chargeId, body)`: amount validated like transfers (before `begin`); in ONE transaction: lock charge (missing → stored 404 `CHARGE_NOT_FOUND`; status ≠ `PAID` → stored 422 `CHARGE_NOT_REFUNDABLE`; `refunded + amount > amount_cents` → stored 422 `REFUND_EXCEEDS_PAID`), `addRefunded`, insert `transfers` kind `REFUND` payer = merchant, payee = `paid_by_account_id`, `charge_id`, no night limit, outbox `LedgerPostRequested`, stored 202.
  - `SagaSideEffects` for `REFUND`: any non-COMPLETED terminal → `releaseRefunded(chargeId, amount)`.

- [ ] **Step 1: Write tests**
  - `RefundIT.concurrentRefundsNeverExceedPaid` (test 12): PAID charge of 10_000 (drive it via `LedgerPosted`); 10 concurrent refunds of 3_000 with distinct keys → exactly 3 × 202, 7 × 422 `REFUND_EXCEEDS_PAID`; `refunded_cents == 9_000`; 3 `REFUND` transfer rows with payer = merchant and payee = original payer.
  - `RefundIT.rejectedRefundReleasesAmount` (Review Focus 4): refund 10_000 → publish `LedgerRejected` → `refunded_cents == 0`, refund status `REJECTED_FUNDS`; a new refund of 4_000 → 202.
  - `RefundIT.notPaidNotRefundable`: PENDING charge → 422 `CHARGE_NOT_REFUNDABLE`; unknown id → 404 `CHARGE_NOT_FOUND`.
  - `RefundIT.partialRefundsAddUp`: 4_000 then 6_000 → both 202 and `refundableCents` goes 6_000 → 0; then 1 → 422 `REFUND_EXCEEDS_PAID`.
- [ ] **Step 2: Run** `./gradlew :services:payments:test --tests '*RefundIT*'` → FAIL.
- [ ] **Step 3: Implement** as specified.
- [ ] **Step 4: Run** `./gradlew :services:payments:test` → PASS.
- [ ] **Step 5: Commit** `feat(payments): partial refunds bounded by paid amount`.

### Task 6: System tests for charges and refunds

**Files:**
- Create: `tests/system/src/test/java/com/pixwallet/system/ChargeSystemTest.java`
- Modify: `SystemHarness.java` (helpers only: `createMerchant`, `createCharge`, `pay`, `refund`, `chargeStatus`)

**Interfaces:**
- Consumes: all endpoints above, slice 1 harness (`ledgerStaysBalanced` invariant in `@AfterEach`, balances via ledger API).

- [ ] **Step 1: Write tests** (real accounts, payments and ledger; invariant check after each):
  - `qrChargeEndToEnd`: payer deposits 50_000; merchant charges 12_345; payer pays with the returned `brCode` → charge `PAID` within 30s; balances payer 37_655, merchant 12_345.
  - `twoPayersSameChargeOneDebit` (test 5 end to end): two funded payers pay together → one `PAID`, one 409; exactly one payer debited.
  - `concurrentRefundsEndToEnd` (test 12 end to end): pay 10_000; 10 concurrent refunds of 3_000 → 3 accepted, all three `COMPLETED`; merchant 1_000, payer back to start − 1_000.
  - `refundFailsWhenMerchantSpentMoney`: merchant transfers its whole balance away by PIX key, then refunds 5_000 → refund `REJECTED_FUNDS`, charge `refundedCents == 0`.
- [ ] **Step 2: Run** `./gradlew :tests:system:test --tests '*ChargeSystemTest*'` → PASS (code already exists; if a test fails, the defect is fixed in the owning service with a regression test there).
- [ ] **Step 3: Run** the compose stack (`docker compose --profile core up --build -d`) and a curl walkthrough: create merchant, create charge, pay with `brCode`, refund 1_000, read balances; save commands and outputs for the README (Task 9); stop the stack.
- [ ] **Step 4: Commit** `test(system): charges, refunds and double-payment races end to end`.

### Task 7: Web — scaffold and wallet

**Files:**
- Create: `web/` (Vite React TS: `package.json`, `tsconfig.json`, `vite.config.ts` with dev proxy `/api/accounts → :8081`, `/api/payments → :8082`, `/api/ledger → :8083`, prefix stripped)
- Create: `web/src/api.ts`, `web/src/money.ts`, `web/src/idempotency.ts`, `web/src/App.tsx`, `web/src/wallet/*.tsx`
- Test: `web/src/*.test.ts(x)`
- Modify: `.github/workflows/ci.yml` (job `web`: `npm ci && npm test && npm run build` in `web/`)

**Interfaces:**
- Produces:
  - `formatBRL(cents: number) -> string`; `toCents(input: string) -> number | null`: format conversion only, no business validation (`"1.234,56"` → 123456, `"10"` → 1000, `"10,5"` → 1050, `"0"` → 0, `"-1"` → -100, `"abc"` → null). Whatever it returns is sent; the backend accepts or rejects.
  - `api.ts`: typed functions for every endpoint the UI calls; non-2xx → throws `ApiError {status, code, message}`; money-moving calls take an `idempotencyKey` argument.
  - `useSubmission()` hook: holds one key per submission; `retry()` reuses it, `reset()` makes a new one.
  - Screens (pt-BR): account picker ("Entrar como…" list from `GET /accounts`, create person account form); Wallet: balance (ledger `GET /accounts/{id}/balance`), "Depositar (simulado)", PIX keys list + register, "Transferir por chave", "Pagar com copia e cola" (textarea), extrato from `GET /transfers?accountId=` with "Carregar mais" button / infinite scroll via `before`. After a 202 the UI polls `GET /transfers/{id}` every 1s until the backend's `terminal` is true and shows the result.
  - Error messages: a presentation-only table maps API codes to pt-BR text (unknown codes show the backend `message`) (at least: `INSUFFICIENT_FUNDS`/`REJECTED_FUNDS` → "Saldo insuficiente", `NIGHT_LIMIT_EXCEEDED` → "Limite noturno de R$ 1.000,00 atingido", `CHARGE_NOT_PAYABLE` → "Cobrança não está mais disponível para pagamento", `INVALID_BR_CODE` → "Código PIX inválido", `PIX_KEY_NOT_FOUND` → "Chave PIX não encontrada").

- [ ] **Step 1: Write tests** (Vitest + RTL, `fetch` mocked): `money.test.ts` (cases above); `idempotency.test.ts` (retry reuses key, reset changes it); `TransferForm.test.tsx` (submits amount in cents with `Idempotency-Key`; typing `"0"` or `"abc"` still sends the request — no client-side blocking — and the backend's 400 `INVALID_AMOUNT` is shown; network error then "Tentar novamente" sends the same key; 422 `NIGHT_LIMIT_EXCEEDED` shows the pt-BR message); `TransferStatus.test.tsx` (keeps polling while `terminal=false` even if status text looks final, stops when `terminal=true`); `Statement.test.tsx` ("Carregar mais" requests `before=<last id>`).
- [ ] **Step 2: Run** `npm test` in `web/` → FAIL.
- [ ] **Step 3: Implement** the scaffold, client and wallet screens. Plain CSS, no UI framework.
- [ ] **Step 4: Run** `npm test` and `npm run build` → PASS.
- [ ] **Step 5: Commit** `feat(web): wallet UI over REST`.

### Task 8: Web — merchant panel, nginx image, compose

**Files:**
- Create: `web/src/merchant/*.tsx`, `web/Dockerfile` (node:22-alpine build → nginx:1.27-alpine), `web/nginx.conf`
- Modify: `docker-compose.yml` (service `web` in profile `core`, host port `127.0.0.1:8080`, depends on the three services healthy), `.dockerignore`
- Test: `web/src/merchant/*.test.tsx`

**Interfaces:**
- Consumes: `api.ts`, `useSubmission`, `formatBRL`/`parseBRL` (Task 7).
- Produces:
  - Merchant panel (shown when the backend says the picked account's `type` is MERCHANT; account picker also creates merchants with CNPJ, sending the typed CNPJ as-is): "Nova cobrança" form (valor, descrição, validade em minutos → `expiresInMinutes` as typed) → shows QR image (`/api/payments/charges/{id}/qr.png`) and the "copia e cola" text with a "Copiar" button; charges list polling `GET /charges?merchantAccountId=` every 2s with status badges (Pendente, Pagando, Paga, Expirada) and refunded amount; "Devolver" shown when the backend's `refundableCents > 0`, with the amount field prefilled from `refundableCents` (no client arithmetic).
  - nginx: serves the SPA (fallback to `index.html`) and proxies `/api/accounts/` → `http://accounts:8080/`, `/api/payments/` → `http://payments:8080/`, `/api/ledger/` → `http://ledger:8080/` (use the container ports compose already defines).

- [ ] **Step 1: Write tests**: `ChargeForm.test.tsx` (sends `amountCents` and `expiresInMinutes` as typed with an `Idempotency-Key`; shows the returned `brCode` and QR `img src`; a backend 400 `INVALID_EXPIRY` is shown, nothing is blocked client-side); `ChargeList.test.tsx` (renders pt-BR status labels; "Devolver" present iff `refundableCents > 0`; refund field prefilled with `refundableCents`); a grep-style test or review check that `web/src` contains no business constants (`100000`, `1440`, `72`, status-transition logic).
- [ ] **Step 2: Run** `npm test` → FAIL.
- [ ] **Step 3: Implement** panel, Dockerfile, nginx config, compose service.
- [ ] **Step 4: Verify** `npm test` and `npm run build` PASS; `docker compose --profile core up --build -d`; in a browser at `http://localhost:8080`: create a person and a merchant, deposit, create a charge, pay it from the wallet with copia e cola, see it turn "Paga", refund part of it, see the wallet balance change. Save screenshots of the wallet and the merchant panel to `docs/img/` (`wallet.png`, `merchant.png`). Stop the stack.
- [ ] **Step 5: Commit** `feat(web): merchant panel, nginx image and compose service`.

### Task 9: Documentation for slice 2

**Files:**
- Modify: `README.md` (+ "Resumo em português"), `docs/README.pt-BR.md`, `docs/architecture.md`, `docs/event-flows.md`, `docs/failure-modes.md`
- Create: `docs/adr/0008-charges-reuse-transfer-saga.md`, `0009-night-limit-reservation.md`, `0010-br-code-format.md`

**Interfaces:**
- Consumes: facts from Tasks 1–8 (code is the source of truth).

- [ ] **Step 1: Write** the updates: README gains the charges/refunds curl walkthrough (Task 6), the web UI section with the two screenshots, and the updated scope note; `event-flows.md` gains Mermaid sequences for charge payment (success and funds failure → back to PENDING), payment-vs-expiry race, refund (success and rejected → release); `failure-modes.md` moves tests 5, 6, 11, 12 from "planned" to entries in the slice 1 format (scenario, what happens, mechanism, signals, reproduction, exact `Class#method`); ADRs in context/options/decision/consequences format. The BR Code ADR states plainly that the code follows the public EMV/BR Code layout but uses a simulated URL and is not registered with any PSP.
- [ ] **Step 2: Verify** every `Class#method` cited exists (`git grep`), and every relative link resolves (same script approach as slice 1 if `lychee` is not installed).
- [ ] **Step 3: Commit** `docs: charges, refunds, night limit and web UI for slice 2`.
