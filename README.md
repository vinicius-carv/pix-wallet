# PIX-style wallet (portfolio project)

## Resumo em português

Carteira digital no estilo PIX, construída como projeto de portfólio para demonstrar consistência
em pagamentos distribuídos: saga orquestrada, outbox transacional, inbox para deduplicação,
razão contábil de partidas dobradas com travas ordenadas e chaves de idempotência. A fatia 1
cobre o caminho do dinheiro: contas e chaves PIX, depósito, transferência por chave PIX e
consulta de saldo/extrato. A fatia 2 acrescentou contas de lojista (CNPJ), cobranças por QR
Code (BR Code simulado), pagamento de cobrança, estornos parciais, limite noturno de R$ 1.000,00
por pessoa e uma interface web em React. A fatia 3 (esta) acrescenta uma análise antifraude antes
do razão (serviço separado em .NET 10, ligado por Kafka), um serviço de notificações (notificações
no app e webhooks assinados para lojistas, entregues por uma fila SQS com DLQ) e as telas
correspondentes. A interface é "burra" de propósito: só envia o que o
usuário digitou e mostra o que o backend responde; toda validação, limite e decisão fica nos
serviços. Os serviços Java são Java 21 + Spring Boot, com PostgreSQL, Kafka e Redis; a fila local é o ElasticMQ.

- Subir tudo: `docker compose --profile core up --build` (veja a seção "Run it" abaixo); a interface web fica em http://localhost:8080.
- Testes: `./gradlew build` (precisa de Docker, usa Testcontainers).
- Escopo honesto: sem autenticação (fatia 5) e sem tracing (fatia 4). O segredo do webhook fica em texto puro no banco
  de notificações (Secrets Manager na fatia 6). Se o serviço de fraude não responde a tempo (ou o Kafka fica fora por mais que o
  prazo), a transferência termina `FAILED` com `FRAUD_TIMEOUT` e nenhum dinheiro se move. Para atualizar um volume
  das fatias 1 e 2, use `docker compose --profile core down -v`. O BR Code é simulado e não está registrado em nenhum PSP; nenhum
  dinheiro real é movido.
- Visão geral em português da arquitetura e dos modos de falha: [docs/README.pt-BR.md](docs/README.pt-BR.md).
- Documentação detalhada (em inglês): [arquitetura](docs/architecture.md), [fluxos de eventos](docs/event-flows.md),
  [modos de falha](docs/failure-modes.md), [ADRs](docs/adr/0001-orchestrated-saga.md).

## What it is

A wallet where people hold a BRL balance, register PIX keys (CPF, email, phone, random) and send
money to each other by key. Merchants (CNPJ) issue QR charges that people pay by pasting the BR Code,
and can refund them partially. The point of the project is not the UI but the money path: every
failure between "client clicked pay" and "ledger entries committed" has an explicit mechanism and an
automated test. The web app is deliberately a thin client ([architecture](docs/architecture.md#thin-client)).

Slice 3 contains five services, one shared library and a web app:

| Part | Role | Data |
|---|---|---|
| `services/accounts` | Person and merchant accounts, CPF/CNPJ validation, PIX key registry and key resolution | own Postgres DB `accounts` |
| `services/payments` | Transfer, deposit, charge-payment and refund sagas, charge state machine and expiry, night limit, BR Code, idempotency, timeout and cancel | own Postgres DB `payments`, Redis cache |
| `services/ledger` | Double-entry ledger, balances, post/cancel resolution, invariant check | own Postgres DB `ledger` |
| `services/fraud` | C# / .NET 10. Scores each transfer and charge payment before any ledger command exists; one stored decision per saga | own Postgres DB `fraud` |
| `services/notifications` | In-app notifications from `payments.events`, merchant webhook configuration, signed webhook delivery through SQS with retries and a DLQ | own Postgres DB `notifications`, ElasticMQ queues |
| `libs/messaging` | Event envelope, transactional outbox + polling relay, inbox | tables `outbox`, `inbox` in each service DB that uses it |
| `web` | React + TypeScript single-page app served by nginx; sends input, renders backend answers (now also notifications and webhook setup) | none |
| `tests/system` | Cross-service failure tests (Testcontainers) | n/a |

Not in slice 3 (see the spec for the roadmap): tracing and metrics (slice 4), authentication (slice 5),
the AWS deployment (slice 6).

### Honest scope

- **AWS infrastructure: not deployed; Terraform/EKS planned for slice 6.** Nothing in this repository
  runs on AWS today; everything runs locally with Docker Compose.
- No authentication yet (arrives in slice 5). Services are bound to `127.0.0.1` by compose, and the
  web app lets you pick any account.
- No distributed tracing or metrics yet (slice 4). Logs are structured JSON and carry `saga_id` /
  `transfer_id`.
- The fraud rules are simple, additive thresholds (amount, velocity, new payee), not a model. The payer sees only
  `FRAUD_SUSPECTED`; the rules stay internal. If the fraud service does not answer, the transfer fails closed
  (`FRAUD_TIMEOUT`).
- Webhook secrets are stored in plaintext in the notifications database (slice 6 moves them to Secrets Manager
  or KMS). The target address is checked at registration and again at send time, but a DNS rebind between that
  check and the connect is not caught.
- The local SQS is ElasticMQ, not AWS ([ADR 0014](docs/adr/0014-elasticmq-instead-of-localstack.md)); nothing here
  has run against real SQS. The fraud service uses .NET 10 LTS rather than the spec's .NET 8, whose support ended
  on 2026-11-10 ([ADR 0011](docs/adr/0011-dotnet-fraud-service.md)).
- The BR Code follows the public EMV / BR Code layout (TLV fields, CRC16) but its URL is simulated and
  it is not registered with any PSP or the Brazilian payment network. No real bank can pay it, and no
  real money is involved anywhere ([ADR 0010](docs/adr/0010-br-code-format.md)).
- See [Known limits](docs/failure-modes.md#known-limits).

## Architecture

```mermaid
flowchart LR
    client([Client / curl])
    web[web :8080<br/>nginx + React]
    subgraph accounts_svc[accounts :8081]
        A[accounts service]
    end
    subgraph payments_svc[payments :8082]
        P[payments service<br/>saga + idempotency]
    end
    subgraph ledger_svc[ledger :8083]
        L[ledger service<br/>double-entry]
    end
    F[fraud<br/>.NET 10]
    subgraph notifications_svc[notifications :8084]
        N[notifications service<br/>in-app + webhooks]
    end
    sqs[[ElasticMQ :9324<br/>webhook-deliveries + DLQ]]
    merchant([Merchant endpoint])
    kafka[[Kafka<br/>ledger.commands<br/>ledger.events<br/>fraud.commands<br/>fraud.events<br/>payments.events]]
    redis[(Redis<br/>idempotency cache)]
    adb[(Postgres: accounts)]
    pdb[(Postgres: payments<br/>transfers, idempotency_keys,<br/>outbox, inbox)]
    ldb[(Postgres: ledger<br/>balances, postings, entries,<br/>outbox, inbox)]
    fdb[(Postgres: fraud<br/>decisions, outbox)]
    ndb[(Postgres: notifications<br/>notifications, webhook_endpoints,<br/>webhook_deliveries, inbox)]

    client --> web
    web -->|/api/accounts| A
    web -->|/api/payments| P
    web -->|/api/ledger| L
    web -->|/api/notifications| N
    client -->|REST| A
    client -->|REST + Idempotency-Key| P
    client -->|REST balance, entries| L
    P -->|REST: resolve PIX key| A
    P -->|outbox relay| kafka
    kafka -->|ledger.commands| L
    L -->|outbox relay| kafka
    kafka -->|ledger.events| P
    P -->|outbox relay| kafka
    kafka -->|fraud.commands| F
    F -->|outbox relay| kafka
    kafka -->|fraud.events| P
    kafka -->|payments.events| N
    N -->|delivery ids| sqs
    sqs --> N
    N -->|signed POST| merchant
    F --- fdb
    N --- ndb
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

Host ports: web `8080`, accounts `8081`, payments `8082`, ledger `8083`, notifications `8084`, ElasticMQ `9324`
(all bound to `127.0.0.1`); Postgres `5432`, Kafka `9092`, Redis `6379`. The fraud service publishes no port. Open http://localhost:8080 for the web app.

Known quirk: running the three image builds in parallel once failed on a Gradle distribution
download timeout. If that happens, build the services one at a time and then start the stack:

```bash
docker compose --profile core build accounts
docker compose --profile core build ledger
docker compose --profile core build payments
docker compose --profile core build notifications
docker compose --profile core build fraud
docker compose --profile core up
```

Real AWS instead of ElasticMQ: unset `AWS_SQS_ENDPOINT` (the property `aws.sqs.endpoint`). The service then uses the
SDK's default credentials and region ([ADR 0014](docs/adr/0014-elasticmq-instead-of-localstack.md)). Compose also sets
`WEBHOOKS_ALLOW_PRIVATE_TARGETS=true` so that webhooks can point at `localhost`-style targets; the default is `false`.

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
# {"transferId":"2c05204b-6849-4002-9024-500d5f3030a9","status":"FRAUD_PENDING"}

# same request, same Idempotency-Key: the same transfer is replayed, no second debit
curl -s -X POST localhost:8082/transfers -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: pay-bia-1' \
  -d "{\"payerAccountId\":\"$ANA\",\"pixKey\":\"bia@example.com\",\"amountCents\":2500}"
# {"transferId":"2c05204b-6849-4002-9024-500d5f3030a9","status":"FRAUD_PENDING"}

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

Transfer statuses: `FRAUD_PENDING`, `POST_REQUESTED`, `CANCEL_REQUESTED` (non-terminal), `COMPLETED`,
`REJECTED_FUNDS`, `REJECTED_FRAUD`, `FAILED` (terminal). A transfer or charge payment is created as
`FRAUD_PENDING` (the POST above returns that status), and moves to `POST_REQUESTED` once fraud approves; deposits
and refunds skip the check. See [event-flows.md](docs/event-flows.md).

### Charges and refunds (slice 2)

This continues on the same stack but with new accounts. **Run it on a fresh stack**
(`docker compose --profile core down -v`, then `up`) **or change the CPF and CNPJ values**: they are
unique, so a second run with the same documents answers `409 ACCOUNT_EXISTS` /
`409 CNPJ_ALREADY_REGISTERED`.
Upgrading a data volume from slice 1 or 2 also needs `docker compose --profile core down -v`, because
`infra/postgres/init.sql` creates the `fraud` and `notifications` databases only on a fresh volume. The IDs below come from one real run and differ every time. Every
`POST` to payments needs an `Idempotency-Key`; a UUID is the usual choice.

```bash
# a person with a fresh CPF and a merchant (CNPJ with valid check digits)
curl -s -X POST localhost:8081/accounts -H 'Content-Type: application/json' \
  -d '{"holderName":"Carla Dias","cpf":"123.456.789-09"}'
# {"accountId":"e3e9913f-6274-4199-b37d-63347cf5301a","holderName":"Carla Dias","type":"PERSON"}
curl -s -X POST localhost:8081/accounts -H 'Content-Type: application/json' \
  -d '{"holderName":"Loja Central","type":"MERCHANT","cnpj":"11.222.333/0001-81"}'
# {"accountId":"4599ee25-9d04-4726-aa02-7a9cddf6d7ed","holderName":"Loja Central","type":"MERCHANT"}

PERSON=e3e9913f-6274-4199-b37d-63347cf5301a; SHOP=4599ee25-9d04-4726-aa02-7a9cddf6d7ed

# fund the person: R$ 500,00
curl -s -X POST localhost:8082/deposits -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 6f1d3a52-0c1e-4b57-9c53-0e0d6a1b7a01' -d "{\"accountId\":\"$PERSON\",\"amountCents\":50000}"
# {"transferId":"5a099a19-748f-4f88-ae00-bd4943ebed1e","status":"POST_REQUESTED"}

# the merchant creates a R$ 123,45 charge that expires in 60 minutes (the default)
curl -s -X POST localhost:8082/charges -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 2b8e41c7-5d0a-4f0e-8a3b-9c7d1e2f3a02' \
  -d "{\"merchantAccountId\":\"$SHOP\",\"amountCents\":12345,\"description\":\"Pedido 42\"}"
# {"chargeId":"c9bfe800-203c-42f7-9e87-da8f40cf71cd","merchantAccountId":"4599ee25-...","amountCents":12345,
#  "description":"Pedido 42","status":"PENDING","expiresAt":"2026-12-17T21:09:59.867611Z","refundedCents":0,
#  "refundableCents":0,"brCode":"00020101021226800014br.gov.bcb.pix2558pix.pixwallet.local/c/c9bfe800-...6304AACC",
#  "paidByAccountId":null}
CHARGE=c9bfe800-203c-42f7-9e87-da8f40cf71cd
curl -s -o qr.png localhost:8082/charges/$CHARGE/qr.png      # 300x300 PNG of the brCode

# the person pays by sending the BR Code (the "copia e cola" text, here read back from the charge)
BRCODE=$(curl -s localhost:8082/charges/$CHARGE | sed 's/.*"brCode":"\([^"]*\)".*/\1/')
curl -s -X POST localhost:8082/charge-payments -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 9a4c7e10-3b2d-4c6f-b1a8-5d0e2f4a6b03' \
  -d "{\"payerAccountId\":\"$PERSON\",\"brCode\":\"$BRCODE\"}"
# {"transferId":"f047f1de-a946-427c-b35c-c5d03e39adb9","status":"FRAUD_PENDING","chargeId":"c9bfe800-..."}

curl -s localhost:8082/charges/$CHARGE     # status goes PENDING -> PAYING -> PAID
# "status":"PAYING"  ...a moment later...  "status":"PAID","paidByAccountId":"e3e9913f-...","refundableCents":12345

# the merchant refunds R$ 10,00 (partial refunds are allowed until the paid amount is used up)
curl -s -X POST localhost:8082/charges/$CHARGE/refunds -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 4d6f8a21-7c3e-4e90-a2b5-1f3a5c7e9b04' -d '{"amountCents":1000}'
# {"transferId":"7136d250-d58a-40fb-8586-fdf58c283151","status":"POST_REQUESTED","chargeId":"c9bfe800-..."}
curl -s localhost:8082/charges/$CHARGE
# "status":"PAID","refundedCents":1000,"refundableCents":11345

curl -s localhost:8083/accounts/$PERSON/balance   # {"accountId":"e3e9913f-...","balanceCents":38655}  = 50000 - 12345 + 1000
curl -s localhost:8083/accounts/$SHOP/balance     # {"accountId":"4599ee25-...","balanceCents":11345}  = 12345 - 1000
```

Things the backend refuses, with the code you get: a wrong or tampered BR Code (`400 INVALID_BR_CODE`), a
second payment of an already paid or paying charge (`409 CHARGE_NOT_PAYABLE`), a payment after expiry
(`409 CHARGE_NOT_PAYABLE`), a refund above what was paid (`422 REFUND_EXCEEDS_PAID`), a refund of an unpaid
charge (`422 CHARGE_NOT_REFUNDABLE`), a charge on a non-merchant account (`422 NOT_A_MERCHANT`), and a person
spending more than R$ 1.000,00 between 20:00 and 06:00 São Paulo time (`422 NIGHT_LIMIT_EXCEEDED`).
Charge statuses: `PENDING`, `PAYING`, `PAID`, `EXPIRED`. Refunds and charge payments are ordinary
transfer sagas with the same statuses as above ([ADR 0008](docs/adr/0008-charges-reuse-transfer-saga.md)).

### Fraud check and webhooks (slice 3)

A transfer above `MaxAmountCents` (R$ 5.000,00) is refused by the fraud service. The POST still answers `202`; the
status then goes `FRAUD_PENDING` to `REJECTED_FRAUD` and the payer only sees `FRAUD_SUSPECTED`. These commands
are not output from a recorded run, so the IDs are placeholders and the shapes come from the integration tests.

```bash
# Ana pays Bia R$ 6.000,00: refused by the fraud rules before the ledger is asked (at night, 20:00-06:00 São Paulo,
# a person payer gets 422 NIGHT_LIMIT_EXCEEDED first)
curl -s -X POST localhost:8082/transfers -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: big-1' \
  -d "{\"payerAccountId\":\"$ANA\",\"pixKey\":\"bia@example.com\",\"amountCents\":600000}"
curl -s localhost:8082/transfers/<transferId>
# {"transferId":"...","kind":"TRANSFER","status":"REJECTED_FRAUD","amountCents":600000,"failureReason":"FRAUD_SUSPECTED", ...}

# in-app notifications of an account, newest first (the failed transfer shows up for the payer)
curl -s localhost:8084/accounts/$ANA/notifications

# register a webhook for a merchant: the response carries the secret, once
curl -s -X PUT localhost:8084/merchants/$SHOP/webhook -H 'Content-Type: application/json' \
  -d '{"url":"http://host.docker.internal:9999/hook"}'
# {"url":"http://host.docker.internal:9999/hook","secret":"whsec_...","updatedAt":"..."}

# after a charge of this merchant is paid, the delivery log shows status, attempts and the last error
curl -s localhost:8084/merchants/$SHOP/webhook/deliveries
```

Each webhook request has `X-Delivery-Id` (the same on every retry), `X-Event-Type` and
`X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, t + "." + rawBody)>`. A verification example is in
[event-flows.md](docs/event-flows.md#verifying-a-webhook-signature). Retries back off from 30 s, doubling up to
1 h, and a delivery is given up (`DEAD`, also sent to the DLQ) 24 h after it was created.

## Web UI

`docker compose --profile core up --build` also starts the web app at http://localhost:8080 (nginx serving
a React + TypeScript build, proxying `/api/accounts`, `/api/payments`, `/api/ledger` and `/api/notifications` to the
services). There is no login: pick or create an account, then use the wallet (deposit, PIX keys, transfer, pay a BR
Code, statement, notifications) or, for a merchant account, the merchant panel (create a charge, copy the BR Code,
see the QR, refund, configure the webhook URL and see its secret once, and read the delivery log). A transfer shows
"Em análise de segurança" while it is `FRAUD_PENDING`. The screens are in Brazilian Portuguese.

![Wallet screen: balance, deposit, transfer by PIX key, pay a BR Code, statement](docs/img/wallet.png)

![Merchant screen: charge with QR code and copy-and-paste BR Code, status and refund](docs/img/merchant.png)

The web app is a **thin client**: it sends what the user typed and shows what the backend answers. It
never checks amounts, limits, balances, expiry, refundable amounts or BR Code contents, and it never
decides which status is final; the backend returns `terminal` on transfers and `refundableCents` on
charges for exactly that reason. Translating backend codes into Portuguese labels, formatting `R$ 1.234,56`,
turning typed text into cents and generating one `Idempotency-Key` per submission are presentation, not
business logic. Rationale and consequences: [architecture.md](docs/architecture.md#thin-client).

## Tests

All integration tests use Testcontainers, so Docker must be running.

```bash
./gradlew build                          # everything, including the system suite
./gradlew :tests:system:test             # cross-service failure tests only
./gradlew :services:ledger:test          # per module: :services:accounts, :services:payments, :services:notifications, :libs:messaging
dotnet test services/fraud/Fraud.slnx    # fraud service (.NET 10 SDK; the integration tests need Docker)
cd web && npm ci && npm test             # web app unit tests (Vitest, no Docker needed)
```

The failure catalogue and the test that proves each entry is in [docs/failure-modes.md](docs/failure-modes.md).

## Documentation

- [docs/architecture.md](docs/architecture.md): services, data ownership, sync vs async, charge state machine, fraud check, notifications and webhooks, night limit, refunds, thin client, technology choices
- [docs/event-flows.md](docs/event-flows.md): topics, events, saga states, sequence diagrams (including fraud and webhook delivery), webhook signature verification
- [docs/failure-modes.md](docs/failure-modes.md): failure scenarios, mechanisms, signals, reproduction, tests
- ADRs:
  [0001 orchestrated saga](docs/adr/0001-orchestrated-saga.md),
  [0002 outbox with polling relay](docs/adr/0002-transactional-outbox-polling-relay.md),
  [0003 inbox deduplication](docs/adr/0003-inbox-deduplication.md),
  [0004 ledger lock ordering](docs/adr/0004-ledger-lock-ordering.md),
  [0005 money as long centavos](docs/adr/0005-money-as-long-centavos.md),
  [0006 idempotency keys](docs/adr/0006-idempotency-keys.md),
  [0007 post/cancel resolution](docs/adr/0007-post-cancel-resolution.md),
  [0008 charges reuse the transfer saga](docs/adr/0008-charges-reuse-transfer-saga.md),
  [0009 night limit reservation](docs/adr/0009-night-limit-reservation.md),
  [0010 BR Code format](docs/adr/0010-br-code-format.md),
  [0011 .NET fraud service](docs/adr/0011-dotnet-fraud-service.md),
  [0012 fraud before the ledger](docs/adr/0012-fraud-before-ledger.md),
  [0013 webhook delivery with SQS](docs/adr/0013-webhook-delivery-sqs.md),
  [0014 ElasticMQ instead of LocalStack](docs/adr/0014-elasticmq-instead-of-localstack.md)
- [Português: visão geral](docs/README.pt-BR.md)
- Design spec and slice plan: [spec](docs/superpowers/specs/2026-12-17-pix-wallet-design.md),
  [slice 1 plan](docs/superpowers/plans/2026-12-17-slice-1-core-money-path.md),
  [slice 3 plan](docs/superpowers/plans/2026-12-18-slice-3-fraud-notifications.md)
