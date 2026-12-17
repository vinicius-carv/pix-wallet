# ADR 0003: Inbox deduplication

Status: accepted (slice 1)

## Context

With an at-least-once outbox ([ADR 0002](0002-transactional-outbox-polling-relay.md)) and Kafka redelivery
after consumer restarts, a consumer sees the same event more than once. Applying a posting twice would debit twice.

## Options

- **Naturally idempotent handlers only.** Works for some handlers, but relies on every handler author getting it right.
- **Inbox table**: record `(consumer, event_id)` with a unique constraint in the same transaction as the side
  effect; skip the event if the insert finds a row.
- **Offset-only exactly-once** (Kafka transactions across consume-process-produce). Does not cover the database
  side effect.

## Decision

Inbox table (`inbox`, primary key `(consumer, event_id)`) in each consuming service's own database.
`Inbox#markProcessed` returns false for a duplicate. The mark, the business change and any outgoing outbox row
commit or roll back together; offsets are committed only after that transaction.

Re-emitted commands (the saga scheduler sends a fresh `eventId` on each retry) are not caught by the inbox on
purpose; the ledger's `postings.saga_id UNIQUE` handles them ([ADR 0007](0007-post-cancel-resolution.md)).
Two layers: the inbox for transport duplicates, the business key for logical duplicates.

## Consequences

- Duplicate delivery is a logged no-op (`duplicate command skipped`, `duplicate ledger event skipped`).
- A handler that throws rolls back the mark, so the record is retried or dead-lettered, never silently lost.
- The inbox grows without bound in slice 1; no retention job yet.
- The consumer name is part of the key, so several consumers in one database can each process the same event id.
