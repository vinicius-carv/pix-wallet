# ADR 0014: ElasticMQ instead of LocalStack for local SQS

Status: accepted (slice 3)

## Context

The spec used LocalStack to run SQS locally. Since LocalStack 2026.03 every image requires an account auth
token, and this project is meant to run with `docker compose up` and a plain `./gradlew build` with no
accounts. Only SQS is needed in this slice.

## Options

- **LocalStack with a token.** Needs an account for everyone who clones the repository.
- **An old LocalStack image.** Unmaintained and not reproducible over time.
- **Mocking SQS in tests.** Would not exercise redrive policy or visibility timeouts, which matter here.
- **ElasticMQ** (`softwaremill/elasticmq-native`): an SQS-compatible server, no account, small, supports
  redrive policy and visibility timeout.

## Decision

ElasticMQ in compose (`127.0.0.1:9324`) and in Testcontainers. The code uses the plain AWS SDK v2 `SqsClient`
and nothing ElasticMQ-specific. One property differs from real AWS: `aws.sqs.endpoint`. When it is set, the
client uses that endpoint, static dummy credentials `local/local` and region `us-east-1`; when it is unset, the
SDK default provider chain and region are used. Pointing at real AWS means unsetting that one property. Queues
(`webhook-deliveries`, `webhook-deliveries-dlq` with the redrive policy) are created idempotently at startup.

## Consequences

- No account or token for local runs or CI.
- ElasticMQ is not SQS: its behaviour under throttling, FIFO queues and long delays is not verified, and this
  slice uses none of them. Behaviour against real SQS is untested until slice 6 deploys to AWS.
- Compose has an extra container, and the notifications service retries at startup until it accepts
  connections (`restart: on-failure`).
