# ADR 0013: Webhook delivery with a database schedule, an SQS work queue and a redrive DLQ

Status: accepted (slice 3)

## Context

Merchants can register a URL and receive `charge.paid`, `charge.expired`, `refund.completed` and `refund.failed`.
Delivery has to survive slow and failing endpoints, retry with backoff for a day, never lose or double-send
an event by accident, and not let one hanging merchant starve the others. The spec asks for SQS with a DLQ.

## Options

- **Send inline from the Kafka listener.** One slow endpoint blocks the consumer for everyone.
- **Only a database table polled by a scheduler.** Correct, but no queue to scale out or to carry poison
  messages, and no DLQ story.
- **Only SQS with per-message delay.** SQS delays cap at 15 minutes and the state would live outside the
  database, so backoff to 1 h and a 24 h give-up window do not fit.
- **The database owns the schedule and the history; SQS is the work queue; a redrive DLQ catches what the
  worker cannot handle.**

## Decision

Table `webhook_deliveries` (one row per event and merchant, created in the same transaction as the inbox mark)
holds status (`PENDING`, `DELIVERED`, `DEAD`, `DISCARDED`), attempts, `next_attempt_at` and the exact body, stored
as text because the signature covers those bytes.

- **Dispatcher** (every 500 ms): selects due rows with `FOR UPDATE SKIP LOCKED`, sends the delivery id to queue
  `webhook-deliveries` and marks the row enqueued, in one transaction. A failed send rolls the mark back.
- **Worker**: receives ids, takes the row lock, re-reads the merchant's endpoint (a removed webhook means
  `DISCARDED`, no HTTP call), re-validates the target and makes the call. Only after the transaction commits
  does it delete the SQS message. A crash before that leaves the message to be redelivered, and a duplicate
  finds the row not due and does nothing.
- **Attempt limits**: connect timeout 2 s, whole attempt bounded to 5 s including the response body, redirects
  not followed, 2xx is success. Four attempts run in parallel, so a hanging endpoint holds one thread.
- **Backoff** before attempt n+1 is `base * 2^(n-1)` (base 30 s) capped at 1 h. When the next attempt would
  fall after `created_at + 24h` the row becomes `DEAD` and its id is sent to `webhook-deliveries-dlq`.
- **Redrive DLQ**: the queue's redrive policy sends a message to the DLQ after `maxReceiveCount=5` receives.
  That catches a worker that crashes on a message or a message that is not a delivery id.
- **Lost queue messages**: a row marked enqueued whose message was lost (queue purged or restarted) is
  requeued by the dispatcher when it is still `PENDING`, due, and was enqueued more than
  `webhooks.requeue-after` (5 min) ago.
- **Identity and signature**: `X-Delivery-Id` is the row id and is stable across retries, so a merchant can
  deduplicate. `X-Event-Type` names the event. `X-Signature: t=<unix seconds>,v1=<hex>` where `v1` is the
  lowercase hex HMAC-SHA256 of `t + "." + rawBody` with the merchant's secret. The timestamp is inside the
  signed data so a recipient can reject old replays.
- **SSRF**: at registration the URL must be absolute http(s), at most 2048 characters, without user-info, and
  (unless `webhooks.allow-private-targets=true`, which compose and tests set) its host must not resolve to a
  loopback, site-local, link-local, any-local or multicast address. The check runs again against the resolved
  address at send time.

## Consequences

- The delivery log is a table the web app can list, which SQS could not give.
- At-least-once delivery: a merchant may see the same `X-Delivery-Id` twice.
- **Known limits.** `HttpClient` resolves the host again when it connects, so a DNS rebind between the send-time
  check and the connect is not caught (pinning the address needs a custom connector). The webhook secret is
  stored in plaintext in the notifications database (to be moved to Secrets Manager or KMS envelope encryption
  in slice 6). The row lock is held during the HTTP call, at most about 7 seconds. There is no authentication
  on the notifications API until slice 5.
- Verifying a signature, with an example, is in [event-flows.md](../event-flows.md#verifying-a-webhook-signature).
