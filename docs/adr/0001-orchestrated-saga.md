# ADR 0001: Orchestrated saga for transfers

Status: accepted (slice 1)

## Context

A transfer spans three services with their own databases: accounts (key resolution), payments (the
transfer's lifecycle) and ledger (money). There is no distributed transaction. The project requirement is
that every failure between "client asked to pay" and "ledger posted" has an explicit, testable outcome.
Later slices add fraud, limits, charges and refunds as extra steps.

## Options

- **A. Orchestrated saga + transactional outbox + Kafka.** Payments drives each transfer as an explicit
  state machine; each step has a compensation or a defined resolution. Most work; every failure path
  lives in one place and is testable there.
- **B. Choreographed saga.** Services react to each other's events with no conductor. Less coupling, but
  the failure logic is scattered across services and hard to prove complete.
- **C. Synchronous ledger call, events only for side effects.** Simplest, strongest consistency, but it
  demonstrates little about sagas or messaging, which the project exists to cover.

## Decision

Option A. Payments owns a `transfers` row per saga (`POST_REQUESTED`, `CANCEL_REQUESTED`, `COMPLETED`,
`REJECTED_FUNDS`, `FAILED`) and sends commands to the ledger over Kafka. A scheduler re-emits overdue
commands. Payments never fails a saga on its own authority; see [ADR 0007](0007-post-cancel-resolution.md).

## Consequences

- One class of component (`TransferService`, `LedgerEventListener`, `SagaTimeoutScheduler`) holds all
  transfer logic; reviewers can check completeness against the state machine in [event-flows.md](../event-flows.md).
- Payments is a coordinator with its own availability concerns. A payments crash is covered by the outbox
  and by the persisted state ([ADR 0002](0002-transactional-outbox-polling-relay.md)).
- Clients see an asynchronous API: `202` then poll `GET /transfers/{id}`.
- Every command must be idempotent at the receiver, because the orchestrator re-sends.
- More code and more moving parts than option C. Accepted deliberately.
