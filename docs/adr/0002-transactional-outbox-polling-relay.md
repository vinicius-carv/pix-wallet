# ADR 0002: Transactional outbox with a polling relay

Status: accepted (slice 1)

## Context

A service must change its database and publish an event. Doing both without a shared transaction loses
events (commit succeeds, publish fails) or invents them (publish succeeds, commit fails). The failure
catalogue requires that a crash after the commit but before the publish still delivers the event.

## Options

- **Dual write** (commit, then send). Simple; loses events on a crash between the two.
- **Outbox table + polling relay.** Write the event row in the same transaction as the state change; a
  background relay publishes unsent rows and marks them sent.
- **Outbox table + CDC (Debezium).** No polling and lower latency, but adds Kafka Connect and a connector
  to operate and test.
- **Kafka transactions.** Do not cover the database write.

## Decision

Outbox with a polling relay, shared as `libs/messaging` (`OutboxWriter`, `OutboxRelay`). The relay runs every
200 ms (`outbox.relay.interval`), reads up to 100 unsent rows with `FOR UPDATE SKIP LOCKED` ordered by id,
sends each and waits for the acknowledgement (producer: `enable.idempotence=true`, `acks=all`), sets `sent_at`,
and commits per batch. A failed send rolls the batch back; rows are retried.

## Consequences

- At-least-once delivery. A crash after the broker acknowledged but before the batch commit publishes a row
  twice, so every consumer must deduplicate ([ADR 0003](0003-inbox-deduplication.md)).
- Added latency of up to the polling interval, which is negligible for this workload.
- Ordering: rows are published in id order per relay, so events written in one transaction keep their order.
  With several service replicas `SKIP LOCKED` lets them share work, but cross-replica order is not guaranteed;
  correctness here relies on per-saga idempotency rather than on global order.
- The relay needs a `traceparent` header column (`headers`) that is empty until slice 4.
- The outbox table grows; there is no cleanup job in slice 1.
- Moving to Debezium later would not change the write side (rows in `outbox`).
