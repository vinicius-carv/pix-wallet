# PIX-style wallet (portfolio project)

## Resumo em português

Carteira digital no estilo PIX, construída como projeto de portfólio para demonstrar consistência
em pagamentos distribuídos: saga orquestrada, outbox transacional, inbox para deduplicação,
razão contábil de partidas dobradas com travas ordenadas e chaves de idempotência. A fatia 1
(esta) cobre o caminho do dinheiro: contas e chaves PIX, depósito, transferência por chave PIX e
consulta de saldo/extrato. Os serviços são Java 21 + Spring Boot, com PostgreSQL, Kafka e Redis.

- Subir tudo: `docker compose --profile core up --build` (veja a seção "Run it" abaixo).
- Testes: `./gradlew build` (precisa de Docker, usa Testcontainers).
- Visão geral em português da arquitetura e dos modos de falha: [docs/README.pt-BR.md](docs/README.pt-BR.md).
- Documentação detalhada (em inglês): [arquitetura](docs/architecture.md), [fluxos de eventos](docs/event-flows.md),
  [modos de falha](docs/failure-modes.md), [ADRs](docs/adr/0001-orchestrated-saga.md).

## What it is

A wallet where people hold a BRL balance, register PIX keys (CPF, email, phone, random) and send
money to each other by key. The point of the project is not the UI (there is none yet) but the
money path: every failure between "client clicked pay" and "ledger entries committed" has an
explicit mechanism and an automated test.

Slice 1 contains three services and one shared library:

| Part | Role | Data |
|---|---|---|
| `services/accounts` | Accounts, CPF validation, PIX key registry and key resolution | own Postgres DB `accounts` |
| `services/payments` | Transfer and deposit saga (state machine), idempotency, timeout and cancel | own Postgres DB `payments`, Redis cache |
| `services/ledger` | Double-entry ledger, balances, post/cancel resolution, invariant check | own Postgres DB `ledger` |
| `libs/messaging` | Event envelope, transactional outbox + polling relay, inbox | tables `outbox`, `inbox` in each service DB that uses it |
| `tests/system` | Cross-service failure tests (Testcontainers) | n/a |

Not in slice 1 (see the spec for the roadmap): fraud check, night limit, QR charges, refunds,
webhooks, authentication, tracing and metrics, front end.

### Honest scope

- **AWS infrastructure: code only, not deployed — arrives in slice 6.** Nothing in this repository
  runs on AWS today; everything runs locally with Docker Compose.
- No authentication yet (arrives in slice 5). Services are bound to `127.0.0.1` by compose.
- No distributed tracing or metrics yet (slice 4). Logs are structured JSON and carry `saga_id` /
  `transfer_id`.
- See [Known limits (slice 1)](docs/failure-modes.md#known-limits-slice-1).

## Architecture

```mermaid
flowchart LR
    client([Client / curl])
    subgraph accounts_svc[accounts :8081]
        A[accounts service]
    end
    subgraph payments_svc[payments :8082]
        P[payments service<br/>saga + idempotency]
    end
    subgraph ledger_svc[ledger :8083]
        L[ledger service<br/>double-entry]
    end
    kafka[[Kafka<br/>ledger.commands<br/>ledger.events<br/>payments.events]]
    redis[(Redis<br/>idempotency cache)]
    adb[(Postgres: accounts)]
    pdb[(Postgres: payments<br/>transfers, idempotency_keys,<br/>outbox, inbox)]
    ldb[(Postgres: ledger<br/>balances, postings, entries,<br/>outbox, inbox)]

    client -->|REST| A
    client -->|REST + Idempotency-Key| P
    client -->|REST balance, entries| L
    P -->|REST: resolve PIX key| A
    P -->|outbox relay| kafka
    kafka -->|ledger.commands| L
    L -->|outbox relay| kafka
    kafka -->|ledger.events| P
    A --- adb
    P --- pdb
    P --- redis
    L --- ldb
```

More detail: [docs/architecture.md](docs/architecture.md).

## Run it

Requirements: Docker with Compose, and for tests a JDK 21 (the Gradle wrapper is included).

```bash
docker compose --profile core up --build
```

Host ports: accounts `8081`, payments `8082`, ledger `8083` (all bound to `127.0.0.1`); Postgres
`5432`, Kafka `9092`, Redis `6379`.

Known quirk: running the three image builds in parallel once failed on a Gradle distribution
download timeout. If that happens, build the services one at a time and then start the stack:

```bash
docker compose --profile core build accounts
docker compose --profile core build ledger
docker compose --profile core build payments
docker compose --profile core up
```

## Walkthrough with curl

The commands below were run against the compose stack (Git Bash). The IDs differ on every run.

```bash
# create two accounts (CPF is validated; use any CPF with valid check digits)
curl -s -X POST localhost:8081/accounts -H 'Content-Type: application/json' \
  -d '{"holderName":"Ana Souza","cpf":"529.982.247-25"}'
# {"accountId":"40147627-240a-4fd1-87c9-f88eea7b97f2","holderName":"Ana Souza","type":"PERSON"}

curl -s -X POST localhost:8081/accounts -H 'Content-Type: application/json' \
  -d '{"holderName":"Bia Lima","cpf":"111.444.777-35"}'
# {"accountId":"64996725-6459-40cf-ae44-fdca497fff0c","holderName":"Bia Lima","type":"PERSON"}

ANA=40147627-240a-4fd1-87c9-f88eea7b97f2; BIA=64996725-6459-40cf-ae44-fdca497fff0c

# register an email PIX key for Bia
curl -s -X POST localhost:8081/accounts/$BIA/pix-keys -H 'Content-Type: application/json' \
  -d '{"type":"EMAIL","value":"bia@example.com"}'
# {"keyType":"EMAIL","keyValue":"bia@example.com"}

# deposit R$ 100,00 (10000 cents) into Ana's account; money is always integer cents
curl -s -X POST localhost:8082/deposits -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: dep-ana-1' -d "{\"accountId\":\"$ANA\",\"amountCents\":10000}"
# {"transferId":"e726dc78-18ed-4b4a-bcf3-21ad033b0826","status":"POST_REQUESTED"}
# (a deposit to an account id accounts does not know returns 404 ACCOUNT_NOT_FOUND)

# Ana pays Bia R$ 25,00 by PIX key
curl -s -X POST localhost:8082/transfers -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: pay-bia-1' \
  -d "{\"payerAccountId\":\"$ANA\",\"pixKey\":\"bia@example.com\",\"amountCents\":2500}"
# {"transferId":"2c05204b-6849-4002-9024-500d5f3030a9","status":"POST_REQUESTED"}

# same request, same Idempotency-Key: the same transfer is replayed, no second debit
curl -s -X POST localhost:8082/transfers -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: pay-bia-1' \
  -d "{\"payerAccountId\":\"$ANA\",\"pixKey\":\"bia@example.com\",\"amountCents\":2500}"
# {"transferId":"2c05204b-6849-4002-9024-500d5f3030a9","status":"POST_REQUESTED"}

# the POST returns 202 immediately; the saga finishes asynchronously
curl -s localhost:8082/transfers/e726dc78-18ed-4b4a-bcf3-21ad033b0826
# {"transferId":"e726dc78-...","kind":"DEPOSIT","status":"COMPLETED","amountCents":10000,"failureReason":null}
curl -s localhost:8082/transfers/2c05204b-6849-4002-9024-500d5f3030a9
# {"transferId":"2c05204b-...","kind":"TRANSFER","status":"COMPLETED","amountCents":2500,"failureReason":null}

curl -s localhost:8083/accounts/$ANA/balance
# {"accountId":"40147627-...","balanceCents":7500}
curl -s localhost:8083/accounts/$BIA/balance
# {"accountId":"64996725-...","balanceCents":2500}

curl -s localhost:8083/accounts/$ANA/entries
# [{"entryId":3,"postingId":"d2f56c03-...","amountCents":-2500,"createdAt":"2026-12-17T17:16:04.810049Z"},
#  {"entryId":2,"postingId":"98377649-...","amountCents":10000,"createdAt":"2026-12-17T17:16:03.035472Z"}]
```

Transfer statuses in slice 1: `POST_REQUESTED`, `CANCEL_REQUESTED` (non-terminal), `COMPLETED`,
`REJECTED_FUNDS`, `FAILED` (terminal). See [event-flows.md](docs/event-flows.md).

## Tests

All integration tests use Testcontainers, so Docker must be running.

```bash
./gradlew build                          # everything, including the system suite (~1.5 min)
./gradlew :tests:system:test             # cross-service failure tests only
./gradlew :services:ledger:test          # per module: :services:accounts, :services:payments, :libs:messaging
```

The failure catalogue and the test that proves each entry is in [docs/failure-modes.md](docs/failure-modes.md).

## Documentation

- [docs/architecture.md](docs/architecture.md): services, data ownership, sync vs async, technology choices
- [docs/event-flows.md](docs/event-flows.md): topics, events, saga states, sequence diagrams
- [docs/failure-modes.md](docs/failure-modes.md): failure scenarios, mechanisms, signals, reproduction, tests
- ADRs:
  [0001 orchestrated saga](docs/adr/0001-orchestrated-saga.md),
  [0002 outbox with polling relay](docs/adr/0002-transactional-outbox-polling-relay.md),
  [0003 inbox deduplication](docs/adr/0003-inbox-deduplication.md),
  [0004 ledger lock ordering](docs/adr/0004-ledger-lock-ordering.md),
  [0005 money as long centavos](docs/adr/0005-money-as-long-centavos.md),
  [0006 idempotency keys](docs/adr/0006-idempotency-keys.md),
  [0007 post/cancel resolution](docs/adr/0007-post-cancel-resolution.md)
- [Português: visão geral](docs/README.pt-BR.md)
- Design spec and slice plan: [spec](docs/superpowers/specs/2026-12-17-pix-wallet-design.md),
  [slice 1 plan](docs/superpowers/plans/2026-12-17-slice-1-core-money-path.md)
