# ADR 0007: Resolving post versus cancel in the ledger

Status: accepted (slice 1)

## Context

If the ledger does not answer in time, payments cannot know whether the post was lost, delayed or already
applied. Failing the saga and compensating on a guess is unsafe: a late post could still move money for a
saga reported as failed.

## Options

- **Fail on timeout.** Simple, but allows the late-post anomaly.
- **Ask the ledger for the outcome** (query) and then decide. Still racy between the query and the decision.
- **Cancel command resolved in the ledger.** Payments sends `LedgerCancelRequested`; the ledger decides atomically
  through one row per saga.
- **Reconciliation only.** A safety net, not a mechanism.

## Decision

`postings.saga_id` is `UNIQUE` with status `POSTED`, `REJECTED` or `CANCELLED`. Both `post()` and `cancel()` insert
with `ON CONFLICT (saga_id) DO NOTHING` and then return whatever row exists: the first command to reach the row
wins, and the other is answered with the existing outcome. A late post for a cancelled saga returns `CANCELLED`
and writes no entries; a cancel for a posted saga returns `POSTED`.

Payments never marks a saga `FAILED` itself. After `saga.max-attempts` unanswered posts it sets
`CANCEL_REQUESTED` and re-sends the cancel every `saga.retry-after`. It completes on `LedgerPosted`, rejects on
`LedgerRejected`, and fails (reason `TIMEOUT`) only on `LedgerCancelled`. Each state change is a conditional
update, so stale or duplicate replies are no-ops.

## Consequences

- No scenario moves money for a failed saga, and none debits twice. Verified in the ledger
  (`PostingServiceIT#cancelBeforePostWins`, `postBeforeCancelWins`, `concurrentPostAndCancelSingleOutcome`) and
  end to end (`MoneyPathSystemTest#ledgerDownSettlesExactlyOnce`).
- Because both commands are keyed by the payer and share a partition, a plain ledger outage ends in `COMPLETED`:
  the queued post precedes the cancel. FAILED needs the post to be lost (for example dead-lettered). This is
  safe, but "timeout" does not mean "failure". If a stricter rule is wanted (fail the transfer even if the
  ledger later sees the post) the ledger would need a rule such as rejecting posts whose saga has a pending
  cancel, or command expiry; that is a different decision.
- The cancel is re-sent without a cap in slice 1; alerting on long-stuck sagas arrives in slice 4.
- Every cancelled saga leaves a `CANCELLED` tombstone row in `postings`.
