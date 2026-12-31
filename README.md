# go-order-processing

Sistema de processamento assíncrono de pedidos em Go.

> 🚧 Em desenvolvimento. O fluxo principal está completo: a API registra o pedido, o Dispatcher publica o evento no Kafka e o Worker o processa.

## API

### Criar um pedido

```bash
curl -i -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"product":"Teclado","quantity":2}'
# HTTP/1.1 201 Created
# {"order_id":"01a2c77f-502b-766b-9aed-a76584b46e1c"}
```

O 201 significa que o pedido e o evento que pede seu processamento foram gravados
juntos, na mesma transação (*Transactional Outbox*).

| Status | `code` | Quando |
|---|---|---|
| 400 | `invalid_json` | JSON malformado, tipo errado ou campo desconhecido |
| 413 | `body_too_large` | Corpo acima de 16 KiB |
| 422 | `validation_failed` | Valor fora das regras; `fields` lista os campos |
| 503 | `unavailable` | O banco não respondeu a tempo |
| 500 | `internal_error` | Falha inesperada |

```json
{"error":{"code":"validation_failed","message":"order is invalid","fields":[{"field":"product","message":"is required"}]}}
```

> **Limitação:** repetir a chamada pode criar outro pedido. Se a conexão cair, ou em um
> 503, o primeiro pode já ter sido gravado. Um cabeçalho `Idempotency-Key` resolveria isso
> e fica como melhoria futura.

### Saúde

| Endpoint | Responde 200 quando |
|---|---|
| `GET /health/live` | O processo está vivo |
| `GET /health/ready` | O MongoDB também responde; caso contrário, 503 |

## Publicação dos eventos

```mermaid
flowchart LR
    C[Cliente] --> A[API]
    A -- pedido e evento, na mesma transação --> M[(MongoDB)]
    M -- eventos pendentes --> D[Dispatcher]
    D --> K[[Kafka: orders.created.v1]]
    K --> W[Worker]
    W -- novo estado do pedido --> M
    W -- mensagens rejeitadas --> Q[[Kafka: orders.created.v1.dlq]]
```

O `dispatcher` publica os eventos pendentes, usando o `order_id` como chave. Com o Kafka
fora do ar, a API continua aceitando pedidos, e os eventos são publicados quando ele volta.

| Situação do evento | Significado |
|---|---|
| `PENDENTE` | Aguarda publicação. Após uma falha temporária, é tentado de novo, sem limite, com espera de até 60 s |
| `PUBLICADO` | Confirmado pelo Kafka. Apagado automaticamente após 7 dias |
| `FALHOU` | Recusado em definitivo pelo Kafka. Não é apagado; o motivo está em `last_error` |

A entrega é "pelo menos uma vez": a mesma mensagem pode ser publicada mais de uma vez.

Para ver as mensagens:

```bash
docker compose exec message_broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders.created.v1 --from-beginning
```

## Processamento dos pedidos

O `worker_service` recebe a mensagem, muda o pedido para `PROCESSANDO`, simula 2 segundos de
trabalho e o muda para `PROCESSADO`. A posição de leitura no Kafka só é confirmada depois
disso: se o Worker cair no meio, o pedido é retomado.

Cada vez que um Worker assume o pedido, o campo `attempts` aumenta, e só a tentativa mais
recente pode concluí-lo. Assim, um Worker que travou e foi substituído não interfere. A
garantia é de uma única conclusão, não de uma única execução: após uma queda, o trabalho
se repete.

| Situação | Comportamento |
|---|---|
| MongoDB fora do ar | A mesma mensagem é tentada até dar certo, com espera crescente de até 10 s |
| Mensagem repetida de um pedido em `PROCESSADO` | Ignorada |
| O processamento falha | Tentado de novo; na 3ª falha, o pedido vira `FALHOU` e a mensagem vai para a DLQ |
| Mensagem inválida ou pedido inexistente | Enviada à DLQ na hora |
| DLQ indisponível | A mensagem não é confirmada, e a partição espera a DLQ voltar |

Cada partição é processada em ordem, e as 6 partições, em paralelo: no máximo 3 pedidos por
segundo. Vários Workers dividem as partições entre si; mais de 6 não aumentam a vazão.

```bash
docker compose up -d --scale worker_service=2
```

### Mensagens rejeitadas (DLQ)

A DLQ (*Dead Letter Queue*) é o tópico `orders.created.v1.dlq`. Ele guarda por 30 dias as
mensagens que o Worker desistiu de processar, com o conteúdo original e estes cabeçalhos:

| Cabeçalho | Conteúdo |
|---|---|
| `dlq.reason` | Motivo da rejeição |
| `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset` | Posição da mensagem original |

```bash
docker compose exec message_broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders.created.v1.dlq --from-beginning \
  --formatter-property print.headers=true
```

No pedido, `failures` conta as falhas do processamento, e `last_error` guarda o motivo da
última. Quedas do Worker ou do banco não contam.

A mesma mensagem pode aparecer mais de uma vez na DLQ. Não há um comando para devolvê-la à
fila.

> O trabalho simulado nunca falha, então um pedido só chega a `FALHOU` nos testes. Para ver
> a DLQ funcionando, publique uma mensagem inválida:
>
> ```bash
> echo 'invalida' | docker compose exec -T message_broker \
>   /opt/kafka/bin/kafka-console-producer.sh \
>   --bootstrap-server localhost:9092 --topic orders.created.v1
> ```

### Acompanhar os pedidos

```bash
docker compose exec mongodb mongosh order_processing --eval 'db.orders.find({}, {_id: 0})'
```

## Regras do pedido

```mermaid
stateDiagram-v2
    [*] --> CRIADO
    CRIADO --> PROCESSANDO
    PROCESSANDO --> PROCESSADO
    PROCESSANDO --> FALHOU
    PROCESSADO --> [*]
    FALHOU --> [*]
```

Qualquer outra mudança de estado é recusada. `FALHOU` é uma **evolução**, que não faz
parte do desafio original: evita que um pedido com falha definitiva fique em
`PROCESSANDO` para sempre.

| Campo | Regra |
|---|---|
| `product` | De 1 a 200 caracteres, sem contar espaços no início e no fim |
| `quantity` | De 1 a 10.000 |

Esses limites são escolhas deste projeto.

## Execução com Docker

Requer apenas Docker com Docker Compose:

```bash
docker compose up -d
docker compose ps -a
curl http://localhost:8080/health/ready
# {"status":"ok"}
```

A primeira execução baixa as imagens e pode demorar alguns minutos. Três serviços
executam uma tarefa e terminam, aparecendo como `Exited (0)`:

- `mongodb_init` inicia o replica set.
- `message_broker_init` cria os tópicos do Kafka.
- `migrate` cria e atualiza a estrutura do banco. Veja [Migrations](docs/MIGRATIONS.md).

| Serviço | Endereço na sua máquina | Endereço entre contêineres |
|---|---|---|
| `api_service` | `localhost:8080` | `api_service:8080` |
| `mongodb` | `localhost:27017` | `mongodb:27017` |
| `message_broker` (Kafka) | `localhost:29092` | `message_broker:9092` |

Para acessar o MongoDB da sua máquina, use
`mongodb://localhost:27017/?directConnection=true`. Sem essa opção, o cliente tenta
o nome `mongodb`, que só existe dentro do Docker.

```bash
docker compose down      # para e preserva os dados
docker compose down -v   # para e APAGA os dados
```

Se alguma porta estiver ocupada, copie `.env.example` para `.env` e altere-a.

> ⚠️ Ambiente somente para desenvolvimento: MongoDB e Kafka rodam sem autenticação,
> com um único nó, e as portas são publicadas apenas em `127.0.0.1`.

## Desenvolvimento

- Go 1.27 ou superior
- Make
- [golangci-lint](https://golangci-lint.run) 2.x (somente para `make lint`)

### Comandos

| Comando | Descrição |
|---|---|
| `make run` | Executa a API localmente, com o MongoDB do Docker Compose |
| `make run-dispatcher` | Executa o Dispatcher localmente, com o ambiente do Docker Compose |
| `make run-worker` | Executa o Worker localmente, com o ambiente do Docker Compose |
| `make build` | Compila os executáveis em `bin/` |
| `make test` | Executa os testes com detector de condições de corrida |
| `make test-integration` | Executa todos os testes, com MongoDB e Kafka reais e descartáveis (requer Docker) |
| `make lint` | Executa a análise estática |
| `make migrate-up` | Aplica as migrations pendentes |
| `make migrate-status` | Mostra a situação das migrations |
| `make up` | Sobe o ambiente com Docker Compose, recompilando as aplicações |
| `make down` | Para o ambiente, preservando os dados |
| `make logs` | Acompanha os logs dos serviços |

`make run` usa a mesma porta do contêiner da API. Com o ambiente no ar, escolha outra:
`HTTP_ADDR=:8081 make run`.

## Configuração da API

| Variável | Padrão | Descrição |
|---|---|---|
| `MONGO_URI` | nenhum, obrigatória | Endereço do MongoDB, em replica set. `make run` usa o do Docker Compose |
| `MONGO_DATABASE` | `order_processing` | Nome do banco |
| `HTTP_ADDR` | `:8080` | Endereço em que a API escuta |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` ou `error` |
| `SHUTDOWN_TIMEOUT` | `8s` | Prazo para concluir requisições ao encerrar |

## Configuração do Dispatcher e do Worker

| Variável | Padrão | Descrição |
|---|---|---|
| `MONGO_URI` | nenhum, obrigatória | Endereço do MongoDB |
| `MONGO_DATABASE` | `order_processing` | Nome do banco |
| `KAFKA_BROKERS` | nenhum, obrigatória | Endereços `host:porta`, separados por vírgula |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` ou `error` |
