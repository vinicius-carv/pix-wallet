# Visão geral (pt-BR)

Este documento resume a arquitetura e o tratamento de falhas da fatia 1 do projeto. Os documentos
completos estão em inglês e são a referência; este texto aponta para eles.

## O que é

Uma carteira digital no estilo PIX: contas, chaves PIX (CPF, e-mail, telefone, aleatória), depósito e
transferência por chave. O foco é o caminho do dinheiro: cada falha entre "o cliente mandou pagar" e
"o razão registrou os lançamentos" tem um mecanismo explícito e um teste automatizado.

Escopo honesto: infraestrutura AWS existe só como código e não está implantada (chega na fatia 6).
Ainda não há autenticação (fatia 5) nem tracing/métricas (fatia 4). Tudo roda localmente com Docker Compose.

## Como rodar

```bash
docker compose --profile core up --build   # accounts :8081, payments :8082, ledger :8083
./gradlew build                            # testes (precisa de Docker)
```

Se o build paralelo falhar por timeout no download do Gradle, construa um serviço por vez
(`docker compose --profile core build accounts`, depois `ledger` e `payments`). O passo a passo com `curl`
está no [README](../README.md).

## Arquitetura em resumo

- Três serviços Java 21 / Spring Boot, cada um com seu próprio banco PostgreSQL: **accounts** (contas e chaves PIX),
  **payments** (a saga da transferência e a idempotência) e **ledger** (razão de partidas dobradas).
- Comunicação: REST do cliente para cada serviço e de payments para accounts (resolver a chave);
  Kafka entre payments e ledger (`ledger.commands`, `ledger.events`, `payments.events`).
- Dinheiro é sempre `long` em centavos.
- Detalhes: [architecture.md](architecture.md) e [event-flows.md](event-flows.md).

## Como as falhas são tratadas

- **Saga orquestrada** em payments: estados `POST_REQUESTED`, `CANCEL_REQUESTED`, `COMPLETED`, `REJECTED_FUNDS`,
  `FAILED` ([ADR 0001](adr/0001-orchestrated-saga.md)).
- **Outbox transacional**: o evento é gravado na mesma transação da mudança de estado e publicado depois por um
  relay; uma queda entre o commit e a publicação não perde o evento ([ADR 0002](adr/0002-transactional-outbox-polling-relay.md)).
- **Inbox**: o consumidor registra `(consumidor, eventId)` na mesma transação do efeito; duplicatas são ignoradas
  ([ADR 0003](adr/0003-inbox-deduplication.md)).
- **Razão**: travas pessimistas em ordem fixa de `account_id`, sem deadlock e sem saldo negativo
  ([ADR 0004](adr/0004-ledger-lock-ordering.md)).
- **Idempotência**: cabeçalho `Idempotency-Key` obrigatório; o banco decide, o Redis só acelera o replay
  ([ADR 0006](adr/0006-idempotency-keys.md)).
- **Postagem versus cancelamento**: a linha única `postings.saga_id` decide quem chegou primeiro; payments nunca
  dá a saga como `FAILED` por conta própria ([ADR 0007](adr/0007-post-cancel-resolution.md)).
  Com o ledger fora do ar, a saga chega a `CANCEL_REQUESTED`; ao voltar, a postagem enfileirada vem antes do
  cancelamento (mesma partição) e vence, e a transferência termina `COMPLETED` com um único débito. Se o
  cancelamento chegasse primeiro, ela terminaria `FAILED`, sem débito. Nos dois casos o dinheiro nunca é movido duas vezes.

O catálogo de falhas, com mecanismo, sinais, como reproduzir e o teste que comprova cada caso, está em
[failure-modes.md](failure-modes.md), incluindo a seção de limites conhecidos da fatia 1 (por exemplo: o
cancelamento é reenviado sem limite, depósitos não verificam se a conta existe, sem autenticação e sem tracing ainda).
