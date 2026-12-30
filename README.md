# go-order-processing

Sistema de processamento assíncrono de pedidos em Go.

> 🚧 Em desenvolvimento. No momento, a API registra pedidos no MongoDB, junto com o evento a publicar. O envio ao Kafka e o processamento pelo Worker ainda não existem: os pedidos permanecem em `CRIADO`.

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

A primeira execução baixa as imagens e pode demorar alguns minutos. Dois serviços
executam uma tarefa e terminam, aparecendo como `Exited (0)`:

- `mongodb_init` inicia o replica set.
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
| `make build` | Compila os executáveis em `bin/` |
| `make test` | Executa os testes com detector de condições de corrida |
| `make test-integration` | Executa todos os testes, com um MongoDB real e descartável (requer Docker) |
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
