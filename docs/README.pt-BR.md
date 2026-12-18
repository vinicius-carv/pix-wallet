# Visão geral (pt-BR)

Este documento resume a arquitetura e o tratamento de falhas das fatias 1 a 3 do projeto. Os documentos
completos estão em inglês e são a referência; este texto aponta para eles.

## O que é

Uma carteira digital no estilo PIX: contas, chaves PIX (CPF, e-mail, telefone, aleatória), depósito e
transferência por chave. A fatia 2 acrescenta contas de lojista (CNPJ), cobranças por QR Code, pagamento por "copia e cola", estornos parciais, limite noturno e uma interface web. A fatia 3 acrescenta análise antifraude, notificações e webhooks para lojistas. O foco é o caminho do dinheiro: cada falha entre "o cliente mandou pagar" e
"o razão registrou os lançamentos" tem um mecanismo explícito e um teste automatizado.

Escopo honesto: infraestrutura AWS ainda não implantada; Terraform/EKS previstos para a etapa 6.
Ainda não há autenticação (fatia 5) nem tracing/métricas (fatia 4). O BR Code segue o
layout público EMV, mas é simulado e não está registrado em nenhum PSP; nenhum dinheiro real é movido.
Tudo roda localmente com Docker Compose.

## Como rodar

```bash
docker compose --profile core up --build   # web :8080, accounts :8081, payments :8082, ledger :8083, notifications :8084
./gradlew build                            # testes Java (precisa de Docker)
dotnet test services/fraud/Fraud.slnx      # testes do serviço de fraude
(cd web && npm test)                       # testes da interface
```

Se o build paralelo falhar por timeout no download do Gradle, construa um serviço por vez
(`docker compose --profile core build accounts`, depois `ledger`, `payments`, `notifications` e `fraud`). O passo a passo com `curl`
está no [README](../README.md); o trecho de cobranças e estornos precisa de uma pilha nova
(`docker compose --profile core down -v`) ou de CPF/CNPJ novos, porque eles são únicos. Atualizar um volume das fatias 1 e 2 também exige `down -v`, pois o
`infra/postgres/init.sql` só cria os bancos `fraud` e `notifications` em volume novo.

## Arquitetura em resumo

- Quatro serviços Java 21 / Spring Boot e um serviço .NET 10, cada um com seu próprio banco PostgreSQL: **accounts**
  (contas e chaves PIX), **payments** (a saga da transferência e a idempotência), **ledger** (razão de partidas
  dobradas), **notifications** (notificações e webhooks) e **fraud** (análise antifraude, em C#).
- Comunicação: REST do cliente para cada serviço e de payments para accounts (resolver a chave);
  Kafka entre payments e ledger (`ledger.commands`, `ledger.events`), entre payments e fraud (`fraud.commands`,
  `fraud.events`) e de payments para notifications (`payments.events`); SQS (ElasticMQ localmente) para entregar webhooks.
- Dinheiro é sempre `long` em centavos.
- Detalhes: [architecture.md](architecture.md) e [event-flows.md](event-flows.md).

## Cobranças, estornos, limite noturno e interface web (fatia 2)

- **Cobrança**: o lojista cria uma cobrança e recebe um BR Code (texto "copia e cola" e QR em PNG). O estado é
  `PENDING → PAYING → PAID | EXPIRED`, e `PAYING → PENDING` se o pagamento falha. Cada transição é um único
  `UPDATE ... WHERE id=? AND status=?`; zero linhas significa que perdeu a corrida. Por isso dois pagadores
  não pagam a mesma cobrança (o segundo recebe `409 CHARGE_NOT_PAYABLE`) e pagamento e expiração não vencem
  juntos. Um job expira as cobranças vencidas e publica `ChargeExpired`.
- **Pagamento e estorno reutilizam a saga de transferência** ([ADR 0008](adr/0008-charges-reuse-transfer-saga.md)):
  mesma idempotência, outbox, cancelamento e razão. O estorno é uma transferência do lojista para o pagador
  original. O valor estornado é reservado com `SELECT ... FOR UPDATE` na linha da cobrança, então a soma nunca
  passa do valor pago (`422 REFUND_EXCEEDS_PAID`); se o estorno falha, a reserva é devolvida.
- **Limite noturno** ([ADR 0009](adr/0009-night-limit-reservation.md)): R$ 1.000,00 por pessoa entre 20h e 6h
  (America/Sao_Paulo), para transferências e pagamentos de cobrança; não vale para depósito, estorno nem lojista. A reserva é
  uma linha travada com `FOR UPDATE` na mesma transação da saga; a recusa é um `422 NIGHT_LIMIT_EXCEEDED` síncrono,
  guardado pela chave de idempotência, e não um estado da saga. O relógio vem de um `Clock` injetado.
- **BR Code** ([ADR 0010](adr/0010-br-code-format.md)): campos TLV do padrão EMV com CRC16/CCITT-FALSE; a URL é
  simulada e o código não está registrado em nenhum PSP.
- **Interface web "burra"** ([architecture.md](architecture.md#thin-client)): o navegador só envia o que foi digitado e
  mostra a resposta do backend. Validações, limites e decisões ficam nos serviços; campos como `terminal` e
  `refundableCents` vêm calculados pelo backend. O navegador só traduz rótulos, formata `R$ 1.234,56`, gera a
  `Idempotency-Key` e faz polling.

## Antifraude, notificações e webhooks (fatia 3)

- **Antifraude antes do razão** ([ADR 0012](adr/0012-fraud-before-ledger.md)): transferências e pagamentos de cobrança
  nascem em `FRAUD_PENDING`; payments envia `FraudCheckRequested` e só manda o comando ao razão depois de
  `FraudApproved` (`POST_REQUESTED`). `FraudRejected` termina em `REJECTED_FRAUD` com o motivo `FRAUD_SUSPECTED`,
  libera o limite noturno e devolve a cobrança a `PENDING`. Sem resposta após `saga.max-attempts` tentativas (cerca
  de 15 s), a saga termina `FAILED` com `FRAUD_TIMEOUT`: **falha fechada**, sem débito. Não há cancelamento porque nenhum comando ao razão
  chegou a existir. Uma aprovação tardia não muda nada (atualização condicional em `FRAUD_PENDING`). Depósitos e
  estornos não passam pela análise.
  Isso vale também com o Kafka parado: uma queda maior que esse prazo termina em `FAILED` / `FRAUD_TIMEOUT` sem débito (teste `kafkaDown30s`); uma queda menor completa com um débito.
- **Serviço de fraude em .NET 10** ([ADR 0011](adr/0011-dotnet-fraud-service.md)): a especificação dizia .NET 8, cujo
  suporte terminou em 10/11/2026. A pontuação é aditiva e rejeita com 100 pontos ou mais: valor acima de R$ 5.000,00
  (100) ou acima de R$ 2.000,00 (40); 5 ou mais decisões do pagador no último minuto (100), 3 ou mais (40); favorecido novo com valor
  acima de R$ 2.000,00 (30). O pagador só vê `FRAUD_SUSPECTED`; nomes de regras e pontuação ficam no serviço. São regras simples de demonstração, não um modelo de fraude.
- **Notificações** (`GET /accounts/{id}/notifications`) vêm dos eventos de `payments.events`, com inbox para
  deduplicar.
- **Webhooks** ([ADR 0013](adr/0013-webhook-delivery-sqs.md)): o lojista cadastra uma URL e recebe `charge.paid`,
  `charge.expired`, `refund.completed` e `refund.failed`. O banco guarda o agendamento e o histórico, uma fila SQS
  entrega os ids, e uma DLQ recebe o que não tem jeito. Cabeçalhos: `X-Delivery-Id` (igual em todas as tentativas),
  `X-Event-Type` e `X-Signature: t=<epoch>,v1=<HMAC-SHA256(segredo, t + "." + corpo)>`. Retentativas com espera de
  30 s dobrando até 1 h; após 24 h a entrega vira `DEAD` e vai à DLQ. Cada tentativa tem no máximo 5 s, redirecionamentos
  não são seguidos, e a URL é validada no cadastro e de novo no envio (SSRF). Como verificar a assinatura: [event-flows.md](event-flows.md#verifying-a-webhook-signature).
- **ElasticMQ no lugar do LocalStack** ([ADR 0014](adr/0014-elasticmq-instead-of-localstack.md)): o LocalStack passou a
  exigir um token de conta. O código usa o cliente SQS padrão da AWS; para a AWS real basta não definir `aws.sqs.endpoint`.
- **Limites conhecidos**: o segredo do webhook fica em texto puro no banco (Secrets Manager na fatia 6); um DNS rebinding
  entre a verificação e a conexão não é detectado; uma aprovação tardia da fraude para uma saga já falha por `FRAUD_TIMEOUT` passa a contar o
  recebedor como "conhecido" (`NEW_PAYEE`); sem autenticação (fatia 5) e sem tracing (fatia 4).

Casos do catálogo: 10 (serviço de fraude fora do ar) `FraudStepIT#fraudTimeoutFailsAndReleasesLimit` e
`FraudAndWebhookSystemTest#fraudDownFailsSagaThenRecovers`; 13 (webhook responde 500 e depois 200)
`WebhookDeliveryIT#failsThenSucceedsWithSameDeliveryId`; 14 (mensagem venenosa vai para a DLT e as demais seguem)
`FraudServiceIT.PoisonMessageGoesToDltAndOthersFlow`.

## Como as falhas são tratadas

- **Saga orquestrada** em payments: estados `FRAUD_PENDING`, `POST_REQUESTED`, `CANCEL_REQUESTED`, `COMPLETED`,
  `REJECTED_FUNDS`, `REJECTED_FRAUD`, `FAILED` ([ADR 0001](adr/0001-orchestrated-saga.md)).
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

Fatia 2: dois pagadores na mesma cobrança, pagamento contra expiração, limite noturno concorrente e estornos
concorrentes são os casos 5, 6, 11 e 12 do catálogo, com os testes `ChargeConcurrencyIT#twoPayersOnePaid`,
`ChargeConcurrencyIT#paymentRacingExpiry`, `NightLimitIT#concurrentTransfersNeverExceedLimit` e
`RefundIT#concurrentRefundsNeverExceedPaid`.

O catálogo de falhas, com mecanismo, sinais, como reproduzir e o teste que comprova cada caso, está em
[failure-modes.md](failure-modes.md), incluindo a seção de limites conhecidos (por exemplo: o
cancelamento é reenviado sem limite, depósitos não verificam se a conta existe, sem autenticação e sem tracing ainda).
