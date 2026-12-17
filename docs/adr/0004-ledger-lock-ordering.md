# ADR 0004: Pessimistic locks in a fixed order in the ledger

Status: accepted (slice 1)

## Context

A posting reads two balances, checks funds and writes entries and balances. Concurrent postings on the same
account must not overspend (100 transfers against a balance of 37 must yield exactly 37 successes), and
opposite-direction postings (A to B and B to A) must not deadlock.

## Options

- **Optimistic concurrency** (version column, retry on conflict). No lock waits, but retries under heavy
  contention on a hot account, and the retry policy becomes part of correctness.
- **Pessimistic row locks.** `SELECT ... FOR UPDATE` on both balance rows. Simple to reason about; deadlocks
  possible unless acquisition order is fixed.
- **Serializable isolation.** Correct, but surfaces serialization failures to retry everywhere.
- **Single-writer per account** via Kafka partitioning alone. Helps contention but must not be what correctness depends on.

## Decision

Pessimistic locks, always acquired in ascending `account_id` order: upsert both `balances` rows in that
order (`ON CONFLICT DO NOTHING`), then `SELECT ... WHERE account_id IN (?, ?) ORDER BY account_id FOR UPDATE`.
The order is the string order of the UUID, which equals Postgres `uuid` ordering; Java `UUID.compareTo`
compares signed longs and is not equal to it. The funds check runs under the lock, and `CHECK (allow_negative
OR balance_cents >= 0)` backs it up. Only the system cash-in account has `allow_negative`.

`ledger.commands` is keyed by the debit account so one payer's commands are ordered and contend less. This is an
optimisation, not a correctness requirement.

## Consequences

- Hot accounts serialise; throughput per account is bounded by the posting transaction time. Acceptable here.
- No deadlocks from lock order; tests cover existing and brand-new accounts
  (`PostingServiceIT#crossTransfersDoNotDeadlock`, `crossTransfersBetweenNewAccountsDoNotDeadlock`).
- The ordering rule is subtle; the code comment in `PostingService#post` and this ADR are the guard against "simplifying" it.
- The cash-in account is a lock hotspot for deposits.
