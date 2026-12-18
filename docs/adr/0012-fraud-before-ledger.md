# ADR 0012: The fraud check runs before the ledger, and its timeout fails the saga without a cancel

Status: accepted (slice 3)

## Context

Slice 1's saga starts at `POST_REQUESTED`: the first thing a transfer does is ask the ledger to post.
A fraud check has to come before that. The question is where in the saga it sits and what happens when fraud
does not answer. Slices 1 and 2 solved "no reply from the ledger" with a post/cancel protocol because the
ledger may have posted even though payments saw nothing ([ADR 0007](0007-post-cancel-resolution.md)).

## Options

- **Fraud after posting, with a compensating refund when rejected.** Money moves and then moves back; a
  rejected payment would be visible in balances for a moment.
- **Fraud in parallel with the ledger post.** Faster, but the same hazard.
- **Fraud first: a new status `FRAUD_PENDING` before `POST_REQUESTED`.** No ledger command exists until fraud
  approves.

## Decision

The third. A transfer or charge payment starts in `FRAUD_PENDING` and its start transaction writes the
`FraudCheckRequested` outbox row instead of `LedgerPostRequested`. The saga leaves `FRAUD_PENDING` only by a
conditional update (`WHERE status='FRAUD_PENDING'`; zero rows means a late or duplicate reply, which is ignored):

- `FraudApproved` moves it to `POST_REQUESTED` and enqueues the ledger command.
- `FraudRejected` ends it `REJECTED_FRAUD` (reason `FRAUD_SUSPECTED`); the night limit is released and a charge
  returns to `PENDING`.
- No reply after `saga.retry-after` is handled by `SagaTimeoutScheduler`: it re-emits the check up to
  `saga.max-attempts` (3, so about 15 seconds with the defaults) and then ends the saga `FAILED` (reason
  `FRAUD_TIMEOUT`).

The timeout does not need a cancel round-trip. A cancel exists to ask the ledger "did you post?" and the answer
decides the outcome. In `FRAUD_PENDING` no ledger command has ever been written, so the ledger cannot have
posted and there is nothing to ask. The saga fails directly and releases what it reserved. Failing closed is
deliberate: when fraud cannot be consulted, money does not move.

If a `FraudApproved` shows up after the timeout, the conditional update touches zero rows, so no ledger command
is emitted and no money moves. Deposits and refunds skip the check entirely: a deposit comes from the system
account and a refund returns money that already passed a check.

## Consequences

- A fraud outage shows to users as `FAILED` / `FRAUD_TIMEOUT` ("try again"), not as a hang.
- The set of terminal statuses grows to `COMPLETED`, `REJECTED_FUNDS`, `REJECTED_FRAUD`, `FAILED`.
- The post/cancel protocol is unchanged; it still applies once a saga is in `POST_REQUESTED`.
- The ledger and the check are not atomic. A saga approved by fraud may still be rejected on funds; that is an
  ordinary `REJECTED_FUNDS`.
