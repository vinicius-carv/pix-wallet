# ADR 0011: The fraud service is a separate .NET 10 service

Status: accepted (slice 3)

## Context

The wallet needs a fraud check before any money moves. The project exists partly to close a stack gap, so the
fraud service is written in C#. The design spec said ASP.NET Core 8, but .NET 8 support ended on 2026-11-10, so
starting a new service on it would mean starting on an unsupported runtime. The service must also be a real
boundary: payments must work with it as a black box that answers over Kafka, with its own data.

## Options

- **A fraud module inside payments.** Simplest, but no boundary, no second language, and a fraud outage would
  be a payments outage instead of a failure the saga has to handle.
- **Synchronous HTTP call from payments to fraud.** Easy to follow, but the transfer request would wait on
  fraud, and a slow fraud service would hold payments threads.
- **A separate service reached through Kafka (command and event), on .NET 10 LTS.**
- **The same on .NET 8.** Matches the spec text, but is out of support.

## Decision

`services/fraud` is a .NET 10 (LTS) worker with a health endpoint, its own Postgres database `fraud`, and Kafka
through `Confluent.Kafka`. Payments writes `FraudCheckRequested` to `fraud.commands` (keyed by the payer
account id) through its outbox. Fraud decides and writes `FraudApproved` or `FraudRejected` to its own outbox
table in the same transaction as the decision row; a relay publishes it to `fraud.events`. The service reuses the
same envelope JSON as the Java services, so no shared library is needed.

Scoring lives in `RiskScorer` and is pure: it gets the request, the count of this payer's recent decisions and
whether the payee is known, and returns score and reasons. Thresholds are configuration (`Fraud:` in
`appsettings.json`). Decisions are stored per `saga_id` (primary key), so a repeated command re-emits the stored
decision and never re-scores. Because commands are keyed by payer, one consumer handles a payer's checks
serially and the velocity count cannot race. The payer-facing result is only `FRAUD_SUSPECTED`; rule names and
scores stay inside fraud and its events.

## Consequences

- Fraud can be down, slow or restarted without payments noticing until a check is overdue. That case is handled
  by the saga, not by fraud ([ADR 0012](0012-fraud-before-ledger.md)).
- A second runtime to build and test: `dotnet test services/fraud/Fraud.slnx`, and a Dockerfile of its own.
- The .NET 10 choice is a deliberate departure from the spec text; the spec's intent (a C# service) is kept.
- No tracing yet (slice 4); the `traceparent` header is copied through when present.
