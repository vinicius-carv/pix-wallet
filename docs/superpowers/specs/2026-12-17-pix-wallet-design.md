# PIX Wallet — Design

Date: 2026-12-17 · Status: draft, awaiting owner approval

## 1. Intent

A portfolio project for a mid-level Java/React developer (3 years' experience) whose job
applications are being filtered out for missing stack and domain experience. The project must
give honest, inspectable evidence of: distributed-systems design, event-driven microservices,
Kafka, transactional consistency under failure, Kubernetes, Terraform/AWS infrastructure as code,
observability, .NET/C#, GraphQL, MongoDB, and the fintech/payments domain.

Audience: technical recruiters and interviewers for Brazilian and international mid-level
backend/full-stack roles. They will read the README, browse the code, and may run it locally.

What makes it special: it is not a CRUD demo. Its core claim is **no money is lost, duplicated
or created under failure**, and every failure mode named in this document has an automated test
that reproduces it and proves the outcome.

## 2. Goals, non-goals, anti-goals

Goals
- Digital wallet in the style of Brazil's PIX: accounts, PIX keys, instant transfers, statement.
- Merchant charges paid by QR code (BR Code "copia e cola"), with refunds and webhooks.
- Orchestrated saga + transactional outbox + idempotent consumers over Kafka.
- Correct behaviour under concurrency (many payments on the same account at once).
- End-to-end tracing and correlated structured logging across HTTP and Kafka hops.
- Runs fully on a laptop: docker-compose for development, a local Kubernetes cluster (kind) for
  the deployment story.
- AWS-ready infrastructure as Terraform, validated in CI, **never applied** (owner has no AWS
  account yet).

Non-goals
- Real money, real Central Bank (BACEN/SPI/DICT) integration, real KYC, mobile app.
- Multi-currency. Only BRL.
- Production hardening beyond what the failure tests demand (no multi-region, no HSM).

Anti-goals (failure even if it "works")
- Looking like a tutorial CRUD with Kafka bolted on.
- Any balance stored as a mutable field edited directly by application code.
- A failure scenario claimed in the README without a test that reproduces it.
- Claims in the README or résumé that the code does not back (e.g. "deployed on AWS").

## 3. Constraints

- Owner's core stack: Java 21, Spring Boot 3, React, PostgreSQL. New services stretch from it.
- No AWS account: AWS services are emulated with LocalStack where the free edition supports them
  (SQS, S3, Secrets Manager). EKS, MSK and RDS exist only as Terraform code.
- Must run on one Windows 11 developer machine with Docker Desktop (target ≤ 12 GB RAM for the
  full stack; a "core" compose profile must run in ≤ 6 GB).
- Public GitHub repository. No secrets in Git; local secrets via `.env` (gitignored) and
  LocalStack Secrets Manager.
- Repository root: `C:\Users\vinic\Documents\projects\pix-wallet` (short path, monorepo).

## 4. Approaches considered

| | Approach | Trade-off |
|---|---|---|
| **A (chosen)** | **Orchestrated saga + transactional outbox + Kafka.** Payments service drives each transfer as an explicit state machine; each step has a compensation; events written to an outbox table in the same DB transaction as the state change; consumers deduplicate via an inbox table. | Most work. Every failure path is explicit and testable in one place; strongest system-design story; covers the most stack gaps. |
| B | Choreographed saga (services react to each other's events, no conductor). | Less coupling, but failure logic is scattered and hard to prove complete — conflicts with "eliminate every payment/event error". |
| C | Synchronous ledger call + events only for side effects. | Simplest and strongest consistency, but shows little Kafka/saga — the very gaps the project exists to close. |

Owner picked A.

## 5. Domain

Money is always `long` amount in centavos + currency `BRL`. Never floating point.

Actors
- **Person**: owns one wallet account, registers PIX keys (CPF, e-mail, phone, random UUID).
  CPF is validated with real check digits but is fictitious data.
- **Merchant**: owns a merchant account; creates charges; sees receipts; issues refunds;
  registers a webhook URL.

Capabilities
1. **Simulated deposit (cash-in)**: credits a wallet from a system "cash-in" account. Only way new
   money enters the system.
2. **PIX transfer by key**: payer → key resolution → payee. Instant. Requires `Idempotency-Key`.
3. **Night limit**: transfers between 20:00 and 06:00 (America/Sao_Paulo) are limited to
   R$ 1.000,00 total per payer per night window, mirroring the BACEN rule.
4. **QR charge**: merchant creates a charge (amount, expiry, description) → service returns a
   BR Code EMV payload (with CRC16) and a QR image. Payer pays by pasting/scanning. One charge can
   be paid at most once.
5. **Refund (devolução)**: merchant refunds a paid charge, fully or partially, many times, never
   exceeding the paid amount in total.
6. **Statement and balance**: derived from the ledger; read via a MongoDB projection.
7. **Fraud check**: every transfer/charge payment is scored by the fraud service before money moves.
8. **Notifications**: in-app notification to both parties; signed webhook to merchants.

## 6. Architecture

```
React (wallet + merchant panel)
        │ GraphQL (JWT)
        ▼
  bff-graphql ──REST──► accounts      (users, accounts, PIX keys)      Postgres
        │       ──REST──► payments    (saga orchestrator, charges)     Postgres + Redis
        │       ──read──► MongoDB     (statement/balance projection)
        ▼
      Kafka  ◄──outbox── payments, ledger, accounts
        │
        ├─► ledger        (double-entry, balances)                     Postgres
        ├─► fraud (.NET 8)(rules scoring)                              Postgres
        ├─► notifications (in-app + merchant webhooks via SQS)         Postgres + SQS(LocalStack)
        └─► projector     (builds MongoDB read model)                  MongoDB
Keycloak (OIDC) · OpenTelemetry Collector → Tempo (traces), Loki (logs), Prometheus (metrics) → Grafana
```

Services (each its own database; no cross-service DB access)

| Service | Tech | Responsibility |
|---|---|---|
| accounts | Spring Boot | Users, accounts (PERSON/MERCHANT/SYSTEM), PIX keys, key resolution, merchant webhook config |
| payments | Spring Boot | Transfers, charges, refunds, night-limit, saga orchestration, idempotency |
| ledger | Spring Boot | Double-entry postings, balance check, reversal postings |
| fraud | ASP.NET Core 8 (C#) | Rule-based risk scoring; decisions are idempotent per saga id |
| notifications | Spring Boot | In-app notifications; webhook delivery via SQS with retries, HMAC signature, DLQ |
| projector | Spring Boot | Consumes ledger/payment events into MongoDB statement documents |
| bff-graphql | Spring for GraphQL | Single API for the web app; auth; aggregation |
| web | React + TypeScript + Vite, Apollo Client | Wallet view and merchant panel |

## 7. Transfer saga (orchestrated by payments)

States: `CREATED → LIMIT_RESERVED → FRAUD_PENDING → FRAUD_APPROVED → LEDGER_POSTED → COMPLETED`;
terminal failures `REJECTED_FRAUD`, `REJECTED_FUNDS`, `REJECTED_LIMIT`, `FAILED`.

1. API receives transfer with `Idempotency-Key`. In one DB transaction: insert transfer
   (`CREATED`), reserve night-limit (see §8.3), write outbox `FraudCheckRequested`.
2. fraud consumes, decides, emits `FraudApproved|FraudRejected` (via its own outbox).
3. On approved: payments writes outbox `LedgerPostRequested`.
4. ledger posts debit+credit atomically (§8.2) and emits `LedgerPosted|LedgerRejected(INSUFFICIENT_FUNDS)`.
5. payments marks `COMPLETED` and emits `TransferCompleted` (consumed by notifications, projector).
6. Any rejection → compensation: release night-limit reservation; state terminal; emit
   `TransferFailed` with reason.
7. **Timeouts**: a scheduler finds sagas stuck in a non-terminal state longer than N seconds and
   re-emits the pending command (safe because every consumer is idempotent). After M retries the
   saga goes to `FAILED` with compensation, unless the ledger already posted — in that case it
   completes (ledger is the source of truth; see reconciliation §8.6).

**Late ledger post vs. failed saga (designer's call).** Payments never marks a saga `FAILED` while a
`LedgerPostRequested` is unanswered. Instead it emits `LedgerCancelRequested(saga_id)`. The ledger
resolves post-vs-cancel atomically through the same `saga_id UNIQUE` row in `postings`
(`status POSTED | CANCELLED`): whichever command arrives first wins, the other is answered with
the existing outcome. Payments then completes (if POSTED) or fails and compensates (if CANCELLED).
A late post therefore cannot move money for a failed saga. Reconciliation (§8.6) remains a safety
net, not the mechanism.

Charge payment uses the same saga with an extra first step: atomically move the charge
`PENDING → PAYING` (conditional update, §8.4). Refund saga: reversal posting in the ledger,
bounded by the remaining refundable amount.

**Refund rules (designer's call).** The refundable amount is tracked in payments on the charge row
(`refunded_cents`), reserved under `SELECT … FOR UPDATE` on that row when the refund is created
(this is the lock for test 12) and released by compensation. Merchant accounts can't go negative:
if the merchant's balance is too low, the ledger rejects with `INSUFFICIENT_FUNDS` and the refund
fails. Refunds skip the fraud check and the night limit.

**Night limit scope (designer's call).** It applies only to PERSON payers, on both key transfers and
QR charge payments, and the charge saga includes the reservation step. The window is decided by the
time the transfer is created, i.e. when the reservation is made, in America/Sao_Paulo. Window key
= the date the window started (the 20:00 that opens it).

## 8. Consistency and failure handling (core of the project)

### 8.1 Idempotent API (network failure, client retry, double click)
- `Idempotency-Key` header required on every money-moving mutation.
- Stored in Postgres `idempotency_keys(key, request_hash, response, status)` with a unique
  constraint; Redis caches completed responses for fast replay.
- Same key + same body → same response (even if the first call is still in flight: return
  `409 IN_PROGRESS`, client polls). Same key + different body → `422`.

### 8.2 Ledger correctness and concurrency
- Tables: `accounts_balance(account_id, balance, version)`, `entries(id, posting_id, account_id,
  amount_signed)`, `postings(id, saga_id UNIQUE, …)`.
- A posting is one DB transaction: lock both balance rows with `SELECT … FOR UPDATE` **in ascending
  account_id order** (no deadlocks), check funds, insert entries (sum = 0), update balances.
- `CHECK (balance >= 0)` for non-system accounts; `saga_id UNIQUE` makes a re-delivered command a
  no-op that returns the original result.
- Balance row is a cache of `SUM(entries)`; a nightly/CI invariant check asserts they match and
  that the sum over all accounts is 0.
- Kafka topics carrying ledger commands are partitioned by payer account id to reduce lock
  contention; correctness does not depend on it (locks do).

### 8.3 Night limit under concurrency
- `night_limit_usage(account_id, window_start, reserved_cents, version)`; reservation is done in
  the transfer-creation transaction with `SELECT … FOR UPDATE` on that row. Two concurrent
  transfers cannot both pass the limit. Compensation releases the reservation.

### 8.4 Charge paid twice / paid after expiry
- Charge state machine `PENDING → PAYING → PAID | EXPIRED`, `PAYING → PENDING` on payment failure.
- Transitions are conditional updates (`UPDATE … WHERE id=? AND status='PENDING'`); 0 rows updated
  = lost the race → reject with `CHARGE_NOT_PAYABLE`. Expiry job uses the same conditional update,
  so expiry and payment cannot both win.

### 8.5 Events: lost, duplicated, out of order
- **Outbox**: events inserted in the same transaction as the state change; a relay publishes with
  `SELECT … FOR UPDATE SKIP LOCKED` batches and marks sent. Crash between commit and publish →
  republished later (at-least-once).
- **Inbox**: every consumer records `(consumer, event_id)` with a unique constraint in the same
  transaction as its side effect; duplicates are skipped.
- Kafka producer `enable.idempotence=true`, `acks=all`; consumers commit offsets after the DB
  transaction. Poison messages → retry topic with backoff → DLQ topic, with an alert.
- Ordering: per-aggregate ordering via partition key = aggregate id; consumers reject stale events
  by aggregate version.

### 8.6 Reconciliation
- Job compares payments sagas with ledger postings by `saga_id`; any mismatch (posted but saga not
  completed, or completed without posting) is repaired by re-emitting the event or flagged.

### 8.7 Webhooks
- Delivered from SQS (LocalStack) by notifications; `X-Signature: HMAC-SHA256`, `X-Delivery-Id`
  (stable across retries so merchants can dedupe), exponential backoff up to 24 h, then DLQ.

### 8.8 Failure test catalogue (each is an automated integration test with Testcontainers)
1. Client retries the same transfer 5× (simulated timeout) → exactly one debit.
2. Same `Idempotency-Key`, different body → 422.
3. 100 concurrent transfers from one account with balance for 37 → exactly 37 succeed, balance 0, never negative.
4. Concurrent A→B and B→A transfers → no deadlock, totals conserved.
5. Two payers pay the same QR charge simultaneously → one paid, one `CHARGE_NOT_PAYABLE`.
6. Payment racing expiry → exactly one of PAID/EXPIRED.
7. Payments service killed after DB commit, before Kafka publish → event still delivered after restart.
8. Ledger consumer receives the same command twice → one posting.
9. Kafka broker down for 30 s mid-saga → saga completes after recovery.
10. Fraud service down → saga times out and retries; after M retries → FAILED with limit released.
11. Night-limit: concurrent transfers summing over R$ 1.000 → total approved ≤ limit.
12. Refunds: concurrent partial refunds exceeding paid amount → total refunded ≤ paid.
13. Webhook endpoint returns 500 then 200 → delivered once, same delivery id.
14. Poison message → lands in DLQ, other messages keep flowing.
15. Invariant: after every test, sum of all ledger entries = 0 and balances = SUM(entries).

Fault injection: Testcontainers + Toxiproxy for network faults; container stop/start for crashes.

## 9. Observability
- OpenTelemetry Java agent in every JVM service, OTel SDK in .NET; W3C `traceparent` propagated
  over HTTP and **in Kafka record headers** (outbox stores the trace context at write time so the
  relay continues the original trace).
- Structured JSON logs with `trace_id`, `span_id`, `saga_id`, `transfer_id`/`charge_id`; never log
  CPF, keys or tokens in clear (masked).
- Collector → Tempo (traces), Loki (logs), Prometheus (metrics); Grafana dashboards: saga outcomes
  by state, p95 transfer latency, outbox lag, DLQ size, consumer lag. Grafana links trace ↔ logs.
- README shows a trace screenshot of one transfer crossing all services.

## 10. Security
- Keycloak (OIDC) realm with roles PERSON, MERCHANT, ADMIN; services are JWT resource servers.
- Ownership checks: a user can only move money out of their own account.
- Webhook secrets and DB passwords via environment / LocalStack Secrets Manager; none in Git.

## 11. Deployment and infrastructure
- **docker-compose** profiles: `core` (Postgres, Kafka KRaft, Redis, services), `full` (+ Mongo,
  Keycloak, LocalStack, observability stack, web).
- **Kubernetes**: Helm chart per service + umbrella chart; runs on kind locally; readiness/liveness
  probes, resource limits, HPA manifests. Designer's call: kind runs only the app services. Stateful
  infrastructure (Kafka, Postgres, Redis, Mongo, Keycloak, LocalStack, observability) stays in
  compose and is reached from kind through host networking, to stay within the RAM budget. In AWS
  those are managed services anyway.
- **Terraform (`infra/aws`)**: modules for VPC, EKS, RDS Postgres, MSK, ElastiCache Redis, SQS,
  Secrets Manager, ECR. CI runs `terraform fmt -check`, `validate`, `tflint`, `checkov`. No `plan`
  against real AWS (no account). README states plainly: "AWS infrastructure is code only; not
  deployed."
- **CI (GitHub Actions)**: build + unit tests per service, integration/failure suite, Playwright e2e
  against compose, Helm lint, Terraform checks, container image build.

## 12. Front end
- Wallet: balance, statement (infinite scroll), PIX keys, transfer by key, pay by "copia e cola"/QR.
- Merchant panel: create charge (shows QR + copia e cola), charges list with live status, refunds,
  webhook config and delivery log.
- Status updates by GraphQL subscription or polling (builder's call).

## 13. Project documentation (required deliverable, owner request)

The repository must explain its own architecture and failure handling; this is part of the
portfolio value, not an afterthought. Kept in sync with code (CI fails on broken doc links).
Language (owner's decision): all docs in English; `README.md` opens with a short "Resumo em
português" section (what it is, how to run, links), and `docs/README.pt-BR.md` gives a pt-BR overview
of architecture and failure handling pointing to the English documents.

- `README.md`: what it is, one-command run, architecture diagram, trace screenshot, links below,
  honest scope statement (AWS is code only).
- `docs/architecture.md`: services and boundaries, data ownership, sync vs async calls, diagrams
  (C4 context + container, Mermaid), why each technology was chosen.
- `docs/adr/NNNN-*.md`: one Architecture Decision Record per significant choice (context,
  options, decision, consequences). At minimum: orchestrated saga vs choreography vs sync ledger;
  transactional outbox (polling relay vs Debezium); inbox deduplication; pessimistic locking order
  in the ledger; money as long centavos; idempotency-key design; Kafka partitioning; Keycloak;
  LocalStack and "no AWS deploy"; MongoDB read model; .NET for the fraud service.
- `docs/event-flows.md`: every event and command (producer, consumers, topic, key, payload,
  version) and sequence diagrams for transfer, charge payment, refund, expiry, webhook delivery.
- `docs/failure-modes.md`: one entry per failure scenario in §8.8 and any added later — what
  happens, which mechanism protects it, observable signals (log fields, metrics, trace), how to
  reproduce it locally, and the name of the test that proves it.
- `docs/runbook.md`: operating the system — DLQ reprocessing, reconciliation report, stuck sagas,
  reading a trace for a given transfer id.

## 14. Build order (designer's call)

Full scope stays, but it's built in vertical slices. Each one ends runnable, tested and documented,
so the project can be shown at the end of any slice:
1. **Core money path**: accounts, payments, ledger, Kafka, outbox/inbox, idempotency, transfer saga,
   cancel protocol, failure tests 1–4, 7–9, 15, README + architecture + failure-modes docs (partial).
2. **Charges**: QR BR Code, charge state machine, refunds, night limit, tests 5, 6, 11, 12; React wallet +
   merchant panel (REST at this point).
3. **Fraud (.NET) + notifications**: fraud service, SQS webhooks via LocalStack, tests 10, 13, 14.
4. **Observability**: OTel across HTTP/Kafka/.NET, Grafana stack, dashboards, trace screenshot.
5. **Keycloak + GraphQL BFF + MongoDB projection**: web switches to GraphQL.
6. **Kubernetes + Terraform + full CI**: Helm/kind, `infra/aws`, ADRs completed, runbook.

Repository: created locally with `git init`. Creating the public GitHub repo and pushing need the
owner's explicit OK at that moment. Until then, CI workflows exist as files and are verified locally
only (e.g. with `act` or by running the same commands).

## 15. Decided vs left to the builder

Decided with the owner: PIX-style wallet + merchant QR charges; full scope including .NET, GraphQL,
MongoDB, observability, Kubernetes, Terraform; no AWS deploy; orchestrated saga + outbox + Kafka;
special focus on concurrency, tracing/logging and failure elimination; architecture/event/failure
documentation as a deliverable; docs in English with a pt-BR summary.

Designer's calls (owner may override): Java 21 / Spring Boot 3; money as long centavos; Keycloak;
polling outbox relay instead of Debezium; Tempo/Loki/Prometheus/Grafana; LocalStack for SQS/S3/
Secrets; night limit R$ 1.000 20:00–06:00; kind for local Kubernetes; Testcontainers + Toxiproxy.

Left to the builder: module layout and build tool (Gradle multi-project suggested); exact fraud
rules; event schema format (JSON with schema version vs Avro); timeout/retry numbers; dashboard
layout; UI styling.
