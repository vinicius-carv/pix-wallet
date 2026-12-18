# Failure modes (slice 3)

Each entry follows the failure catalogue in the design spec (section 8.8, numbered 1-15). Slices 1 to 3
implement entries 1 to 15, plus the ledger-down cancel protocol. Slice 3 added 10 (fraud down), 13 (webhook
endpoint failing) and 14 (poison message), and an "Edge cases" list of smaller guarantees.

Conventions: "signals" are log fields (structured JSON, `saga_id` / `transfer_id` in MDC) and
database state. There are no metrics or traces yet (slice 4). To read logs when running compose:
`docker compose --profile core logs -f payments ledger`. System tests run with
`./gradlew :tests:system:test --tests 'com.pixwallet.system.MoneyPathSystemTest.<method>'`; module
tests with `./gradlew :services:<svc>:test --tests '<Class>.<method>'`; the fraud service (C#) with
`dotnet test services/fraud/Fraud.slnx --filter "FullyQualifiedName~<Method>"`. All but the scorer unit tests need Docker.

| # | Scenario | Test |
|---|---|---|
| 1 | Client retries the same transfer 5x | `MoneyPathSystemTest#clientRetriesUnderTimeout` |
| 2 | Same `Idempotency-Key`, different body | `TransferApiIT#sameKeyDifferentBody` |
| 3 | 100 concurrent transfers, balance for 37 | `MoneyPathSystemTest#hundredConcurrentTransfers` |
| 4 | Concurrent A to B and B to A | `PostingServiceIT#crossTransfersDoNotDeadlock` |
| 5 | Two payers pay the same QR charge | `ChargeConcurrencyIT#twoPayersOnePaid` |
| 6 | Payment racing charge expiry | `ChargeConcurrencyIT#paymentRacingExpiry` |
| 7 | Crash after DB commit, before Kafka publish | `MoneyPathSystemTest#crashBeforePublish` |
| 8 | Ledger receives the same command twice | `LedgerCommandListenerIT#duplicateEventIdProcessedOnce` |
| 9 | Kafka down for 30 s mid-saga | `MoneyPathSystemTest#kafkaDown30s` |
| 10 | Fraud service down: timeout, retries, FAILED with limit released | `FraudStepIT#fraudTimeoutFailsAndReleasesLimit`, `FraudAndWebhookSystemTest#fraudDownFailsSagaThenRecovers` |
| 11 | Night limit under concurrent transfers | `NightLimitIT#concurrentTransfersNeverExceedLimit` |
| 12 | Concurrent partial refunds | `RefundIT#concurrentRefundsNeverExceedPaid` |
| 13 | Webhook endpoint returns 500 then 200 | `WebhookDeliveryIT#failsThenSucceedsWithSameDeliveryId` |
| 14 | Poison message lands in a DLT or DLQ, others keep flowing | `FraudServiceIT.PoisonMessageGoesToDltAndOthersFlow` |
| 15 | Ledger invariants after every test | `PostingServiceIT#invariantsHold`, `MoneyPathSystemTest#ledgerStaysBalanced` |
| - | Ledger down: cancel protocol | `MoneyPathSystemTest#ledgerDownSettlesExactlyOnce` |

---

## 1. Client retries the same transfer (timeout, double click)

**Scenario.** The client sends `POST /transfers` with one `Idempotency-Key`, times out, and sends the
same request again, several times, possibly while the first is still running.

**What happens.** Exactly one transfer row and one ledger debit exist. Concurrent duplicates get
`409 IN_PROGRESS` while the first call is running (the client polls or retries); later duplicates
get the stored `202` response with the same `transferId`.

**Mechanism.** `idempotency_keys.key` is a primary key in the payments database. `begin()` inserts the
key with `ON CONFLICT DO NOTHING`; only the inserter proceeds. The transfer row, its outbox command and the
stored response commit in one transaction (`TransferService#start`). Redis caches completed responses
for replay, but the database decides every race ([ADR 0006](adr/0006-idempotency-keys.md)). A request
that dies before any business write is released with `abandon()`; an `IN_PROGRESS` row older than
`idempotency.stale-after` (30 s) can be taken over by one caller via a conditional update.

**Signals.** `idempotency_keys` row `COMPLETED` with `response_status = 202`; a single `transfers` row;
a single `TRANSFER saga started` log line per transfer; `Took over stale idempotency key` warning on
takeover; `Redis read/write failed, falling back to database` warning (at most every 30 s) if Redis is down.

**Reproduce.** Run the same `curl` twice with the same key (README walkthrough), or
`./gradlew :tests:system:test --tests '*MoneyPathSystemTest.clientRetriesUnderTimeout'`.

**Tests.** `MoneyPathSystemTest#clientRetriesUnderTimeout` (5 parallel calls: all 202 or 409,
one transfer id, one `transfers` row, one debit entry); `TransferApiIT#retriedRequestOneTransfer`;
`IdempotencyServiceIT#concurrentSameKeyOnlyOneProceeds`, `IdempotencyServiceIT#staleInProgressIsTakenOver`,
`IdempotencyServiceIT#abandonAllowsRetry`, `IdempotencyServiceIT#redisDownFallsBackToDb`.

## 2. Same Idempotency-Key, different body

**Scenario.** A client (or a bug) reuses a key for a different request.

**What happens.** `422 IDEMPOTENCY_KEY_REUSED`; nothing is created. The same applies when the first
request is still `IN_PROGRESS`.

**Mechanism.** The stored `request_hash` is SHA-256 of method, path and canonical JSON (object keys
sorted recursively, no whitespace), so key order and whitespace in the body do not matter.

**Signals.** HTTP 422 with `code: IDEMPOTENCY_KEY_REUSED`; no new `transfers` or `outbox` rows.

**Reproduce.** Re-run the transfer `curl` from the README with the same `Idempotency-Key` and a
different `amountCents`.

**Tests.** `TransferApiIT#sameKeyDifferentBody`; `IdempotencyServiceIT#differentBodySameKey`,
`IdempotencyServiceIT#inProgressWithDifferentHashIsMismatch`, `IdempotencyServiceIT#requestHashIsCanonical`.

Related request-level rules, also tested in `TransferApiIT`: invalid amount (0, negative, above
10,000,000,000 cents, fractional) returns `400 INVALID_AMOUNT` before the key is stored, so a corrected
body with the same key is accepted (`invalidAmounts`); a missing or malformed key returns `400`
(`missingIdempotencyKey`); payer equals payee returns `422 SAME_ACCOUNT` (`sameAccount`); an unknown
PIX key returns `404 PIX_KEY_NOT_FOUND` and replays the same 404 for the same key (`unknownKeyReplays404`);
accounts down or erroring returns `503 ACCOUNTS_UNAVAILABLE` and releases the key
(`accountsDownIs503AndRetryable`, `accountsServerErrorIs503`, `unrecognised4xxIs503AndRetryable`).

## 3. Many concurrent transfers from one account

**Scenario.** 100 concurrent transfers of 100 cents from an account that holds 3,700 cents.

**What happens.** Exactly 37 end `COMPLETED` and 63 end `REJECTED_FUNDS`. The payer ends at 0, the
payee at 3,700, and the balance is never negative.

**Mechanism.** Every posting locks both balance rows with `SELECT ... FOR UPDATE` and checks funds
under the lock; `CHECK (allow_negative OR balance_cents >= 0)` is the last line of defence. Only the
cash-in account has `allow_negative`. Commands are keyed by the payer, so one payer's commands are
also serialised on one partition, but correctness comes from the lock.

**Signals.** `postings.status` counts (37 `POSTED`, 63 `REJECTED`); `ledger outcome LedgerRejected`
log lines on the ledger; `transfers.failure_reason = INSUFFICIENT_FUNDS`.

**Reproduce.** `./gradlew :tests:system:test --tests '*MoneyPathSystemTest.hundredConcurrentTransfers'`.

**Tests.** `MoneyPathSystemTest#hundredConcurrentTransfers` (end to end);
`PostingServiceIT#hundredConcurrentPostingsOneAccount` (ledger only); `PostingServiceIT#insufficientFundsRejected`.

## 4. Concurrent A to B and B to A

**Scenario.** Opposite-direction transfers between the same two accounts at the same time, including
accounts that have no balance row yet.

**What happens.** No deadlock; both complete or are rejected on funds; the total across the two accounts is conserved.

**Mechanism.** Balance rows are first upserted and then locked in ascending `account_id` order
(compared as hex strings, which matches Postgres `uuid` ordering; Java's `UUID.compareTo` is signed
and would not) ([ADR 0004](adr/0004-ledger-lock-ordering.md)). The upsert happens in the same order
so that two transactions creating rows for new accounts cannot deadlock either.

**Signals.** No `deadlock detected` errors in the ledger log; `InvariantChecker.violations()` empty.

**Reproduce.** `./gradlew :services:ledger:test --tests '*PostingServiceIT.crossTransfersDoNotDeadlock'`.

**Tests.** `PostingServiceIT#crossTransfersDoNotDeadlock`,
`PostingServiceIT#crossTransfersBetweenNewAccountsDoNotDeadlock`.

## 5. Two payers pay the same QR charge

**Scenario.** Two people scan the same charge and pay at the same moment.

**What happens.** Exactly one payment is accepted (`202`); the other gets `409 CHARGE_NOT_PAYABLE`. The charge ends
`PAID` by the winner, one `CHARGE_PAYMENT` saga exists, the winner is debited once, the loser not at all, and the
merchant is credited once. A payment that fails (for example insufficient funds) returns the charge to `PENDING`
and releases the night limit, so the other payer can then pay.

**Mechanism.** `ChargeRepository#markPaying` is one `UPDATE charges SET status='PAYING' ... WHERE id=? AND
status='PENDING' AND expires_at > ?` inside the saga's start transaction. Postgres serializes the two updates on
the row; the second sees `PAYING` and updates 0 rows. A refused guard rolls the start transaction back, so no
saga row, outbox row or limit reservation survives for the loser ([ADR 0008](adr/0008-charges-reuse-transfer-saga.md)).

**Signals.** Response `409` with `code: CHARGE_NOT_PAYABLE`; `charges.status`, `paid_by_account_id`,
`paying_transfer_id`; a single `transfers` row of kind `CHARGE_PAYMENT` with that `charge_id`; one `ChargePaid`
outbox row; payments log `CHARGE_PAYMENT saga started` once and `CHARGE_PAYMENT refused: CHARGE_NOT_PAYABLE`.

**Reproduce.** `./gradlew :services:payments:test --tests '*ChargeConcurrencyIT.twoPayersOnePaid'` (20 rounds,
latch-released) or `./gradlew :tests:system:test --tests '*ChargeSystemTest.twoPayersSameChargeOneDebit'`.

**Tests.** `ChargeConcurrencyIT#twoPayersOnePaid`; `ChargeSystemTest#twoPayersSameChargeOneDebit` (end to end:
winner 15_000, loser 20_000, merchant 5_000); `ChargeApiIT#failedPaymentReturnsToPending`,
`ChargeApiIT#payCompletes`.

## 6. Payment racing charge expiry

**Scenario.** A payment arrives at the instant the charge expires, while the expiry job is running.

**What happens.** Either the payment wins (charge `PAYING`, then `PAID`, never `EXPIRED`) or expiry wins (charge
`EXPIRED`, payment answered `409 CHARGE_NOT_PAYABLE`, no saga, nothing reserved). Never both. A payment made
after `expires_at` but before the job's next pass is already refused.

**Mechanism.** Both sides are conditional updates on `status='PENDING'`: payment adds `expires_at > now`, expiry
adds `expires_at <= now` and takes rows with `FOR UPDATE SKIP LOCKED`, then re-checks `status='PENDING'` in the outer
update. A row locked by an in-flight payment is skipped and expired on a later pass only if that payment fails
and returns the charge to `PENDING`. `now` comes from the injected `Clock`.

**Signals.** `charges.status`; `ChargeExpired` outbox row (one per expiry); log `charges expired count=N`;
`409 CHARGE_NOT_PAYABLE` on the losing payment.

**Reproduce.** `./gradlew :services:payments:test --tests '*ChargeConcurrencyIT.paymentRacingExpiry'` (50 rounds
at repository level; in the last recorded run payment won 28 and expiry 22, so both sides are exercised).

**Tests.** `ChargeConcurrencyIT#paymentRacingExpiry`; `ChargeApiIT#paidAfterExpiryTimeBeforeJob` (clock at exactly
`expires_at`, job not run: 409, still `PENDING`); `ChargeConcurrencyIT#expiryJobEmitsEvent` (one event, idempotent
on re-run).

## 7. Crash after DB commit, before the Kafka publish

**Scenario.** The payments process dies after committing the transfer and its outbox row but before the
relay published the command.

**What happens.** The client already got `202`. After the service restarts the relay publishes the
pending row and the saga completes with one debit.

**Mechanism.** The command is written to the `outbox` table in the same transaction as the transfer
(`OutboxWriter#enqueue`). `OutboxRelay` polls unsent rows (`sent_at IS NULL`, `FOR UPDATE SKIP LOCKED`,
id order) and sets `sent_at` after the broker acknowledges ([ADR 0002](adr/0002-transactional-outbox-polling-relay.md)).
Delivery is at-least-once; duplicates are absorbed downstream (entry 8).

**Signals.** `outbox` row with `sent_at IS NULL` while the process is down; `transfers.status = FRAUD_PENDING` (the unsent row is the `FraudCheckRequested` command);
`outbox relay batch failed, will retry` warning (full stack on the first failure, then a short line at most every
30 s) when Kafka is unreachable.

**Reproduce.** `./gradlew :tests:system:test --tests '*MoneyPathSystemTest.crashBeforePublish'` pauses the relay,
sends the transfer, stops payments, restarts it with the relay enabled. Manually: `docker compose --profile core
stop kafka`, send a transfer (still `202`), `docker compose --profile core start kafka`.

**Tests.** `MoneyPathSystemTest#crashBeforePublish`; `OutboxInboxIT#enqueuedEventIsPublishedOnceCommitted`,
`OutboxInboxIT#rolledBackTransactionPublishesNothing`, `OutboxInboxIT#pausedRelayKeepsEventUntilResumed`.

## 8. Ledger receives the same command twice

**Scenario.** Kafka redelivers a command, the relay publishes a row twice, or the scheduler re-emits
a post.

**What happens.** One posting, one debit, one credit. The duplicate is answered (a re-emitted command
gets the existing outcome again) but moves no money.

**Mechanism.** Two layers. (1) The inbox: `(consumer, eventId)` is inserted in the same transaction
as the posting; a redelivered record with the same `eventId` is skipped ([ADR 0003](adr/0003-inbox-deduplication.md)).
(2) `postings.saga_id UNIQUE`: a re-emitted command has a new `eventId` but the same saga id, so
`post()` returns the existing outcome ([ADR 0007](adr/0007-post-cancel-resolution.md)).

**Signals.** `duplicate command skipped eventId=...` (ledger) and `duplicate ledger event skipped`
(payments) at INFO; single `postings` row per `saga_id`.

**Reproduce.** `./gradlew :services:ledger:test --tests '*LedgerCommandListenerIT.duplicateEventIdProcessedOnce'`.

**Tests.** `LedgerCommandListenerIT#duplicateEventIdProcessedOnce`,
`LedgerCommandListenerIT#reemittedCommandNewEventIdRepliesSameOutcome`, `PostingServiceIT#sameSagaTwiceIsOnePosting`;
on the payments side `SagaIT#duplicateLedgerEventIgnored`; `OutboxInboxIT#inboxRejectsDuplicate`.

## 9. Kafka down for 30 seconds mid-saga

**Scenario.** The broker is frozen while a transfer is in flight.

**What happens.** The POST still returns `202` (it needs only Postgres). Failing closed on fraud does not need
Kafka: with the default budget (`saga.retry-after` 5 s x `saga.max-attempts` 3, about 15 s), an outage longer than
the fraud timeout ends the transfer `FAILED` with `failureReason = FRAUD_TIMEOUT` and no money moved, even while
the broker is down. A shorter outage lets the fraud verdict arrive and the saga completes with one debit. The
timeout scheduler runs on its own thread (`spring.task.scheduling.pool.size: 3` in payments), so the outbox
relay blocking on the dead broker cannot delay it. Money moves exactly once or not at all.

**Mechanism.** The outbox decouples the API from Kafka; the relay retries until the broker acknowledges.
The producer uses `enable.idempotence=true` and `acks=all`. If the outage outlasts `saga.retry-after`,
the scheduler enqueues re-emitted posts; they pile up in the outbox and are harmless because of entry 8.
Once a ledger command is in flight, running out of attempts leads to `CANCEL_REQUESTED`, resolved by the
post/cancel protocol below.

**Signals.** `outbox` rows unsent and growing; `outbox relay batch failed, will retry` warnings; ledger
sees nothing; `GET /transfers/{id}` ends `FAILED` / `FRAUD_TIMEOUT` after the budget (the harness uses
`saga.retry-after=1s`, so about 3 s).

**Reproduce.** `./gradlew :tests:system:test --tests '*MoneyPathSystemTest.kafkaDown30s'` (pauses the Kafka
container before the POST; after 30 s expects `FAILED` / `FRAUD_TIMEOUT` with zero debits and unchanged balances;
after unpausing, a new transfer must `COMPLETE` with exactly one debit, proving no outbox event was lost; the
ledger invariant is checked after every test). Manually: `docker compose --profile core pause kafka`, send a transfer, wait, `unpause kafka`.

**Tests.** `MoneyPathSystemTest#kafkaDown30s`.

## 10. Fraud service down

**Scenario.** The fraud service is stopped (or slow, or its broker link is cut) while transfers are being
requested.

**What happens.** The POST still returns `202` (status `FRAUD_PENDING`). Payments re-emits the check every
`saga.retry-after` (5 s) up to `saga.max-attempts` (3, counting the first emission). If nobody answers, the saga
ends `FAILED` with `failureReason = FRAUD_TIMEOUT`, about 15 seconds after the request. The failure is
closed: no ledger command was ever written, the payer is not debited, the night-limit reservation is released and
a charge returns to `PENDING`. When the fraud service is back, new transfers complete normally. If it comes back
and answers a check for a saga that already failed, that late `FraudApproved` is ignored (see Edge cases).

**Mechanism.** `SagaTimeoutScheduler` handles `FRAUD_PENDING` sagas whose reply is overdue. It does not use the
ledger cancel protocol because no ledger command exists, so there is nothing that could have posted
([ADR 0012](adr/0012-fraud-before-ledger.md)). The end of the saga is one conditional update
(`WHERE status='FRAUD_PENDING'`) in the same transaction as the side effects and the `TransferFailed` outbox row.
Fraud answers are idempotent per saga (`decisions.saga_id` is the primary key), so the repeated checks do not
double count toward velocity.

**Signals.** `transfers.status = FRAUD_PENDING`, then `FAILED` with `FRAUD_TIMEOUT`; payments log
`fraud reply overdue, check re-emitted attempt=N` (INFO) and `fraud reply overdue after 3 attempts, saga failed`
(WARN); `night_limit_usage.reserved_cents` back down; a `TransferFailed` event with reason `FRAUD_TIMEOUT` on
`payments.events` (and an in-app `TRANSFER_FAILED` notification). On the fraud side, `docker compose --profile core
logs -f fraud`.

**Reproduce.** `./gradlew :tests:system:test --tests '*FraudAndWebhookSystemTest.fraudDownFailsSagaThenRecovers'`
(stops fraud, sends a transfer, expects `FAILED` / `FRAUD_TIMEOUT` and an unchanged balance, restarts fraud,
expects the next transfer `COMPLETED`). Manually: `docker compose --profile core stop fraud`, send a transfer,
wait about 15 s, `docker compose --profile core start fraud`.

**Tests.** `FraudStepIT#fraudTimeoutFailsAndReleasesLimit` (a silent fraud stub: three
`FraudCheckRequested` commands, `FAILED`, reservation 0, no `LedgerPostRequested`, `TransferFailed` with
`FRAUD_TIMEOUT`); `FraudAndWebhookSystemTest#fraudDownFailsSagaThenRecovers` (end to end, with recovery);
`FraudStepIT#fraudRejectionEndsSagaWithoutLedgerCommand`, `FraudStepIT#rejectionReleasesNightLimit`,
`FraudStepIT#rejectedChargePaymentReturnsChargeToPending` (the rejection path releases the same things);
`FraudAndWebhookSystemTest#transferAboveFraudLimitIsRejectedAndMovesNoMoney` (rejection end to end);
fraud side: `FraudServiceIT.DuplicateRequestReEmitsSameDecision`, `FraudServiceIT.VelocityCountsPerPayer`,
`RiskScorerTests.ExactlyAtThresholdsIsNotAbove`.

## 11. Night limit under concurrent transfers

**Scenario.** A person fires 20 concurrent transfers of R$ 70,00 during the night window (limit R$ 1.000,00).

**What happens.** 14 are accepted (`202`, R$ 980,00 reserved) and 6 get `422 NIGHT_LIMIT_EXCEEDED`. The reserved
total never exceeds 100_000 cents. A refusal is stored under its `Idempotency-Key` and replays the same 422 even
after the window closes. A transfer that later fails (insufficient funds) releases its share exactly once, even if
the rejection event is delivered twice; a completed one keeps it. Deposits, refunds and merchant payers have no
limit, and daytime has none.

**Mechanism.** `NightLimitRepository#reserve` upserts the `(account, window)` row and takes `SELECT ... FOR UPDATE`;
it adds the amount only if the sum stays within the limit, in the same transaction as the saga row. Release is in
`SagaSideEffects#onTerminal` for any non-`COMPLETED` end ([ADR 0009](adr/0009-night-limit-reservation.md)). The
window comes from `NightWindow#of` over the injected clock.

**Signals.** `night_limit_usage.reserved_cents` per `(account_id, window_start)`; `422` with `code:
NIGHT_LIMIT_EXCEEDED`; log `TRANSFER refused: NIGHT_LIMIT_EXCEEDED ... nightWindow=2026-12-17`.

**Reproduce.** `./gradlew :services:payments:test --tests '*NightLimitIT.concurrentTransfersNeverExceedLimit'`.

**Tests.** `NightLimitIT#concurrentTransfersNeverExceedLimit` (14 accepted, 6 refused, 98_000 reserved, 14 distinct
sagas); `NightLimitIT#refusalIsStoredAndReplayed`; `NightLimitIT#failedSagaReleasesReservation`;
`NightLimitIT#completedSagaKeepsReservation`; `NightLimitIT#daytimeHasNoLimit`; `NightLimitIT#merchantPayerHasNoLimit`;
`NightWindowTest#windowBoundaries` (19:59:59, 20:00, 23:59, 00:00, 05:59:59, 06:00).

## 12. Concurrent partial refunds

**Scenario.** Ten concurrent refunds against a paid charge, whose requested total is more than was paid.

**What happens.** Accepted refunds add up to at most the paid amount; the rest get `422 REFUND_EXCEEDS_PAID`.
In the end-to-end test 3 of 10 are accepted, `refundedCents` is 9_000 and `refundableCents` 1_000 (the
amounts are chosen so a fourth does not fit). A refund the ledger rejects (the merchant already spent the
money) ends `REJECTED_FUNDS` and releases its reservation, leaving the charge `PAID` with `refundedCents` back to
what it was. A refund of an unpaid charge is `422 CHARGE_NOT_REFUNDABLE`.

**Mechanism.** The refund is reserved at creation under `SELECT ... FOR UPDATE` on the charge row
(`ChargeRepository#lockForRefund`), where the bound is checked and `refunded_cents` is incremented in the same
transaction as the saga row, so concurrent refunds queue on the lock and each sees the others' reservations.
`CHECK (refunded_cents BETWEEN 0 AND amount_cents)` is the backstop; the release is guarded
(`refunded_cents >= ?`) so it can never go below zero.

**Signals.** `charges.refunded_cents`; `transfers` rows of kind `REFUND`; `422 REFUND_EXCEEDS_PAID`;
payments log `REFUND refused: REFUND_EXCEEDS_PAID`; error log `refund ... release would make charge ... negative`
if the release guard ever trips (should not).

**Reproduce.** `./gradlew :services:payments:test --tests '*RefundIT.concurrentRefundsNeverExceedPaid'`;
`./gradlew :tests:system:test --tests '*ChargeSystemTest.concurrentRefundsEndToEnd'`.

**Tests.** `RefundIT#concurrentRefundsNeverExceedPaid`; `RefundIT#partialRefundsAddUp`;
`RefundIT#rejectedRefundReleasesAmount`; `RefundIT#notPaidNotRefundable`; `ChargeSystemTest#concurrentRefundsEndToEnd`;
`ChargeSystemTest#refundFailsWhenMerchantSpentMoney`.

## 13. Webhook endpoint returns 500 then 200

**Scenario.** A merchant's endpoint fails an attempt (HTTP 500, a timeout, a refused connection) and works later.

**What happens.** The delivery row stays `PENDING` with `attempts`, `last_status_code` and `last_error` set, and is
retried after `30 s x 2^(n-1)`, capped at 1 h. The retry carries the same `X-Delivery-Id` and the same body bytes
(signed again with a fresh timestamp), so the merchant can deduplicate. A 2xx marks it `DELIVERED`. If the next
attempt would fall after 24 hours from creation, the row becomes `DEAD` and its id is also sent to the DLQ
`webhook-deliveries-dlq`. One merchant's hanging or failing endpoint does not delay another merchant's delivery.

**Mechanism.** The database owns the schedule (`webhook_deliveries`), SQS carries only delivery ids, and the
worker does the attempt in one transaction holding the row lock, deleting the SQS message only after the commit
([ADR 0013](adr/0013-webhook-delivery-sqs.md)). Each attempt is bounded to 5 s in total, including a response
body that trickles in. A duplicate queue message finds the row delivered or not yet due and does nothing. A
message that crashes the worker five times is moved to the DLQ by the queue's redrive policy
(`maxReceiveCount=5`).

**Signals.** `GET /merchants/{id}/webhook/deliveries` (status, attempts, last status code, last error, next
attempt) or the web "Entregas do webhook" list; table `webhook_deliveries`; notifications log `webhook delivery gave up id=...
attempts=N` (WARN) on `DEAD`; the DLQ message count (it can include harmless duplicate queue messages from the "busy" branch, so `DEAD` rows in
`webhook_deliveries` are the authoritative signal). To look at the DLQ against the local emulator, point the AWS
CLI at it: `aws --endpoint-url http://localhost:9324 sqs list-queues` with any dummy credentials and region
`us-east-1`.

**Reproduce.** `./gradlew :services:notifications:test --tests '*WebhookDeliveryIT.failsThenSucceedsWithSameDeliveryId'`
(a stub answers 500 then 200). The compose stack uses the real 30 s base backoff; to see a retry by hand, register a
webhook that points at a port with nothing listening, trigger a `charge.paid`, and watch the deliveries list. The
system test `FraudAndWebhookSystemTest#paidChargeSendsSignedWebhook` covers the success path against the whole stack.

**Tests.** `WebhookDeliveryIT#failsThenSucceedsWithSameDeliveryId` (two hits, same delivery id and body, valid
signature each time, `attempts = 2`); `WebhookDeliveryIT#givesUpAfterWindowAndSendsToDlq` (`DEAD`, id in the DLQ);
`WebhookDeliveryIT#queueCarriesRedrivePolicyToTheDlq`; `WebhookDeliveryIT#duplicateQueueMessageDoesNotDoublePost`;
`WebhookDeliveryIT#hangingEndpointDoesNotBlockOthers`; `WebhookDeliveryIT#trickledBodyPastTheRequestTimeoutIsATimeoutFailure`;
`WebhookDeliveryIT#rowWhoseQueueMessageWasLostIsRequeuedAfterTheLease`;
`DeliveryRepositoryIT#failureBeyondGiveUpWindowMakesDeliveryDeadUsingDbTime`; `WebhookSignerTest#signsTimestampDotBodyWithHmacSha256`.

## 14. Poison message: a DLT or DLQ takes it, others keep flowing

**Scenario.** A record that can never be processed arrives: not JSON, a missing field, an impossible timestamp,
a NUL in a string. It sits in front of valid records on the same partition.

**What happens.** The poison record is moved to a dead-letter destination and the offset advances, so the valid
record behind it is processed. Nothing about the poison record is partially applied. A transient failure (the
database is down) is different: it is retried, not dead-lettered, so a temporary outage never loses a command.

- **fraud** (C#): data errors go to `fraud.commands.DLT` with the original key and value and a `dlt-reason`
  header; transient errors rewind to the failed offset and retry after 1 s.
- **notifications**: only poison events (malformed JSON, incomplete payload, data-integrity violations) go straight to
  `payments.events.DLT`, leaving no notification, delivery or inbox rows. Transient errors (database down) are
  retried with exponential backoff capped at 30 s and no overall limit, until the service recovers; nothing re-emits
  these events, so dropping one would lose a merchant webhook.
- **payments** and **ledger**: `fraud.events.DLT`, `ledger.events.DLT` and `ledger.commands.DLT`, as in the earlier slices.
- **webhook queue**: a delivery message the worker cannot process is redelivered and moves to
  `webhook-deliveries-dlq` after 5 receives (redrive policy).

**Mechanism.** The fraud consumer parses first and separates data errors (bad arguments, format, overflow,
and Postgres data-exception and constraint-violation states) from everything else. Offsets are committed
manually and only after the decision is stored; a failed commit only causes an idempotent redelivery. The Java
consumers use a `DefaultErrorHandler` with a `DeadLetterPublishingRecoverer` that keeps the partition and the
`.DLT` suffix.

**Signals.** Records on the `.DLT` topics (for example `docker compose --profile core exec kafka
/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic fraud.commands.DLT
--from-beginning --property print.headers=true`); fraud log `invalid command at ... sent to DLT: ...` (WARN).
Nothing consumes the DLTs or alerts on them yet (slice 4).

**Reproduce.** `dotnet test services/fraud/Fraud.slnx --filter "FullyQualifiedName~PoisonMessageGoesToDltAndOthersFlow"`.

**Tests.** `FraudServiceIT.PoisonMessageGoesToDltAndOthersFlow` (five different poison records sent in front of one
valid check: the check is approved, exactly the five land in the DLT in order, each with `dlt-reason`);
`PaymentsEventListenerIT#malformedEnvelopeGoesToDlt`, `PaymentsEventListenerIT#knownEventWithMissingFieldGoesToDltAndLeavesNoRows`;
`LedgerCommandListenerIT#malformedPayloadGoesToDlt`. The SQS redrive is verified as configuration
(`WebhookDeliveryIT#queueCarriesRedrivePolicyToTheDlq`); a message actually moving to the DLQ after five failed
receives is not exercised end to end against ElasticMQ.

## 15. Ledger invariants after every scenario

**Scenario.** Whatever happened, the books must balance.

**What holds.** The sum of all `entries.amount_cents` is 0; each `balances.balance_cents` equals the sum of
that account's entries; every `POSTED` posting has exactly two entries summing to 0; `REJECTED` and
`CANCELLED` postings have none.

**Mechanism.** `InvariantChecker#violations` runs these queries. The balance row is a cache of `SUM(entries)`,
updated in the same transaction as the entries.

**Signals.** `violations()` returns a non-empty list describing the mismatch.

**Reproduce.** Any system test; the check runs after each.

**Tests.** `PostingServiceIT#invariantsHold`; `MoneyPathSystemTest#ledgerStaysBalanced` (an `@AfterEach` that
runs after every system test and first restarts any service the test left stopped).

## Ledger down: cancel protocol

**Scenario.** The ledger is down (or too slow) while a transfer is in flight, longer than the saga's retry budget.

**What happens.** The scheduler re-emits the post up to `saga.max-attempts` (3) times, `saga.retry-after`
(5 s by default) apart, then moves the saga to `CANCEL_REQUESTED` and sends `LedgerCancelRequested`. The
transfer is never marked `FAILED` by payments itself. When the ledger comes back, what happens depends on which
command it processes first; the first one wins and the other gets the existing outcome:

- **Post first** (the normal result of a plain ledger restart: both commands have the same key, so the post
  sits ahead of the cancel on the partition): the ledger posts, the cancel is a no-op, the saga ends
  `COMPLETED` with exactly one debit.
- **Cancel first** (the post was lost, for example dead-lettered): the ledger records `CANCELLED`, replies
  `LedgerCancelled`, the saga ends `FAILED` (reason `TIMEOUT`) with no debit, and any later post for that
  saga is answered `CANCELLED` and moves nothing.

Either way money moves at most once and never for a saga that ended `FAILED`. A double debit or lost money
is not reachable.

**Mechanism.** `postings.saga_id UNIQUE` plus `INSERT ... ON CONFLICT (saga_id) DO NOTHING` for both post and
cancel make the first writer win ([ADR 0007](adr/0007-post-cancel-resolution.md)). A saga in
`CANCEL_REQUESTED` still accepts `LedgerPosted` and completes. `LedgerEventListener` updates the saga only
while it is `POST_REQUESTED` or `CANCEL_REQUESTED`, so later replies are no-ops.

**Signals.** `transfers.status = CANCEL_REQUESTED`; payments log `ledger reply overdue, post re-emitted
attempt=N` (INFO, `SagaTimeoutScheduler`) and `ledger reply overdue after N attempts, cancel requested` (the only WARN); ledger log `ledger outcome
LedgerPosted|LedgerCancelled`; payments log `saga COMPLETED|FAILED on <event type>`.

**Reproduce.** `./gradlew :tests:system:test --tests '*MoneyPathSystemTest.ledgerDownSettlesExactlyOnce'`
(stops the ledger, sends a transfer, waits for `CANCEL_REQUESTED`, restarts the ledger, expects `COMPLETED`
with one debit). Manually: `docker compose --profile core stop ledger`, send a transfer, wait about 20 s,
`docker compose --profile core start ledger`.

**Tests.** `MoneyPathSystemTest#ledgerDownSettlesExactlyOnce` (post-first branch end to end);
`PostingServiceIT#cancelBeforePostWins`, `PostingServiceIT#postBeforeCancelWins`,
`PostingServiceIT#concurrentPostAndCancelSingleOutcome` (both branches in the ledger);
`SagaIT#noReplyReemitsThenCancels`, `SagaIT#latePostedAfterCancelRequestCompletes` (payments side).

## Invalid ledger commands and the DLT

A malformed envelope or an invalid post (for example amount not positive, or debit equal to credit) throws
`IllegalArgumentException` / a JSON error in the ledger listener. These are not retried: the record goes to
`ledger.commands.DLT` (same partition) and the offset advances, so other commands keep flowing. The ledger
transaction rolls back, so the inbox mark is not kept. Payments cannot produce such a command today (amount
and same-account are validated before the saga starts, and a `CHECK` forbids payer = payee), so this guards
against bugs and foreign producers. The chain below is reasoned from the code, not covered by a test (only the malformed-payload DLT hop is tested:
`LedgerCommandListenerIT#malformedPayloadGoesToDlt`). If it did happen for a saga, the saga would see no reply, re-emit up to
the attempt limit (each copy also dead-lettered), then send a cancel, which the ledger processes normally
and answers `LedgerCancelled`: the saga ends `FAILED` with reason `TIMEOUT` and no money moved. Payments applies the same handling to
`ledger.events` (`ledger.events.DLT`). Nothing consumes either DLT yet and there is no alert (slice 4);
inspect with `docker compose --profile core exec kafka /opt/kafka/bin/kafka-console-consumer.sh
--bootstrap-server localhost:9092 --topic ledger.commands.DLT --from-beginning`.

Test: `LedgerCommandListenerIT#malformedPayloadGoesToDlt`. Poison-message isolation across services is catalogue
entry 14 above.

## Edge cases (slice 3)

Smaller guarantees, each with its test:

- **Late fraud approval after a timeout.** A `FraudApproved` that arrives after the saga was failed with
  `FRAUD_TIMEOUT` updates zero rows: no ledger command, no money moves. `FraudStepIT#lateApprovalAfterTimeoutIsIgnored`.
- **Fraud is skipped where it should be.** Deposits and refunds go straight to `POST_REQUESTED` and never emit a
  fraud command. `FraudStepIT#depositAndRefundSkipFraud`. A transfer waits in `FRAUD_PENDING` and only then posts:
  `FraudStepIT#transferWaitsForFraudThenPosts`; the command carries the saga facts: `FraudStepIT#fraudCheckCarriesTheSagaFacts`.
- **Payer sees a generic rejection.** `REJECTED_FRAUD` with `FRAUD_SUSPECTED`; rule names and scores are only on
  `fraud.events`. `FraudStepIT#fraudRejectionEndsSagaWithoutLedgerCommand`.
- **Internal or malformed webhook URLs.** With `allow-private-targets=false`, `http://127.0.0.1/x`,
  `http://169.254.169.254/latest`, `http://localhost:8080/`, `ftp://example.com`, `https://user:pw@example.com`
  and a 2049-character URL all return `400 INVALID_WEBHOOK_URL` and store nothing.
  `WebhookEndpointIT#internalOrMalformedUrlsAreRejectedAndNothingIsStored`, `WebhookEndpointIT#urlOf2049CharsIsRejected`,
  `WebhookUrlValidatorTest#rejectedWhenPrivateTargetsDisallowed`.
- **A host that resolves to an internal address at send time** fails the attempt with `blocked target` and makes
  no HTTP call (the URL and its query string are never put in the stored error).
  `WebhookBlockedTargetIT#targetResolvingToInternalAddressFailsTheAttemptWithoutHttpCall`.
- **Redelivered payments event.** The same event twice gives one in-app notification per party and one delivery
  row. `PaymentsEventListenerIT#redeliveredEventIsProcessedOnce`.
- **Webhook removed after the row was created.** The next attempt marks it `DISCARDED`, makes no request and does
  not retry. `WebhookDeliveryIT#removedEndpointDiscardsDelivery`, `DeliveryRepositoryIT#discardedIsTerminal`.
- **Hanging endpoint.** The attempt fails after 5 s and is rescheduled; a second merchant's delivery in the same
  period is delivered. `WebhookDeliveryIT#hangingEndpointDoesNotBlockOthers`.
- **Secret handling.** Each `PUT` returns a new secret once; `GET` never shows it.
  `WebhookEndpointIT#putReturnsFreshSecretEachTimeAndGetNeverShowsIt`.

## Known limits

Stated plainly so nobody has to discover them:

- **`CANCEL_REQUESTED` has no cap.** While the ledger stays unreachable the scheduler re-sends the cancel every
  `saga.retry-after` forever. It is harmless (the ledger answers idempotently) but noisy. Alerting on stuck
  sagas arrives in slice 4.
- **No authentication** until slice 5. Anyone who can reach the ports can move money.
- **No distributed tracing or metrics** until slice 4. Correlate with the `saga_id` / `transfer_id` log fields.
- **DLTs are not consumed or alerted on** (see above).
- **Accounts resolution is synchronous.** If accounts is down, new transfers get `503 ACCOUNTS_UNAVAILABLE`
  (retryable with the same key). Transfers already accepted are not affected. Deposits depend on accounts the
  same way: `POST /deposits` first calls `GET /accounts/{id}`. A definitive `404 ACCOUNT_NOT_FOUND` is stored and
  replayed for the same key with no transfer or ledger command; any other answer (5xx, timeout, a 404 without
  that code) is a retryable `503 ACCOUNTS_UNAVAILABLE` and the key is released. Covered by
  `TransferApiIT#depositToUnknownAccountIs404AndReplays` and
  `TransferApiIT#depositWithCodelessAccounts404Is503AndRetryable`.
- **No reconciliation job yet.** The ledger is the source of truth and the saga/ledger agreement relies on
  the mechanisms above; the planned reconciler (spec section 8.6) is not implemented.
- **Slice 2 additions.** A charge whose payment saga is stuck in `CANCEL_REQUESTED` stays `PAYING` (not payable,
  not expired) until the ledger resolves it. `ChargeRepository#markPaid` returning false (called from `SagaSideEffects`) is only logged. A
  refund saga that ends `FAILED` by timeout is not covered by a dedicated test (it shares the code path of the
  rejected refund). The BR Code is simulated and not registered with any PSP. The web app has no login.
- **Single Kafka broker and replication factor 1**, local only.
- **Slice 3 limits.**
  - *Late fraud approval.* Fraud may record an approval for a saga that payments already failed by
    `FRAUD_TIMEOUT`. That approval later makes the payee count as "known" for `NEW_PAYEE`. Accepted.
  - *DNS rebinding.* The webhook target is re-validated against its resolved address at send time, but the HTTP
    client resolves the name again on connect, so a rebind in between is not caught.
  - *Webhook secret in plaintext* in the notifications database; Secrets Manager or KMS envelope encryption in slice 6.
  - *The webhook row lock is held during the HTTP call* (at most about 7 s), so a very slow, very busy endpoint
    holds a row, not the queue.
  - *Fraud rules are simple* and not a fraud model; the velocity count uses each decision's request time.
  - *No authentication* on notifications or webhook configuration until slice 5, and *no tracing* until slice 4.
  - *The local queue is ElasticMQ*, not SQS; behaviour on real AWS is untested until slice 6.
