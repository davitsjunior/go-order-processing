# go-order-processing

Processamento assíncrono de pedidos em Go, com MongoDB e Kafka. A API registra o pedido e
responde na hora; um Worker o processa em segundo plano.

```mermaid
flowchart LR
    C[Cliente] -- usuário e senha --> Y[Keycloak]
    Y -- token --> C
    C -- pedido e token --> A[API]
    A -- pedido e evento, na mesma transação --> M[(MongoDB)]
    M -- eventos pendentes --> D[Dispatcher]
    D --> K[[Kafka: orders.created.v1]]
    K --> W[Worker]
    W -- novo estado do pedido --> M
    W -- mensagens rejeitadas --> Q[[Kafka: orders.created.v1.dlq]]
```

| Documento | Conteúdo |
|---|---|
| [Arquitetura](docs/ARCHITECTURE.md) | Como funciona, o que acontece em cada falha, decisões e limites |
| [OpenAPI](docs/openapi.yaml) | Contrato da API |
| [Migrations](docs/MIGRATIONS.md) | Como a estrutura do banco evolui |

## Executar

Requer apenas Docker, com Engine 25 ou superior e Docker Compose. Reserve cerca de 2 GB de
memória:

```bash
git clone https://github.com/davitsjunior/go-order-processing.git
cd go-order-processing
docker compose up -d
```

A primeira execução baixa as imagens e compila as aplicações, o que pode levar alguns
minutos. Confira se a API está pronta:

```bash
curl http://localhost:8080/health/ready
# {"status":"ok"}
```

Se alguma porta estiver ocupada, copie `.env.example` para `.env` e altere-a.

## Ver um pedido ser processado

**1. Obtenha um token.** A API só aceita pedidos de usuários identificados. O Keycloak já vem
com o usuário de demonstração `demo`, senha `demo`:

```bash
TOKEN=$(curl -s http://localhost:8180/realms/orders/protocol/openid-connect/token \
  -d grant_type=password -d client_id=orders-cli -d username=demo -d password=demo \
  | sed 's/.*"access_token":"\([^"]*\)".*/\1/')
```

Ele vale por 15 minutos. Depois disso, a API responde 401, e basta repetir o comando.

**2. Crie o pedido**, no mesmo terminal. A resposta é `201 Created`, com o identificador:

```bash
curl -i -X POST http://localhost:8080/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"product":"Teclado","quantity":2}'
# {"order_id":"01a2c77f-502b-766b-9aed-a76584b46e1c"}
```

**3. Consulte-o no banco.** Em cerca de 3 segundos, ele passa de `CRIADO` para `PROCESSANDO`
e `PROCESSADO`:

```bash
docker compose exec mongodb mongosh --quiet order_processing \
  --eval 'db.orders.find({}, {_id: 0}).sort({created_at: -1}).limit(5)'
```

**4. Acompanhe os logs**, se quiser:

```bash
docker compose logs -f api_service dispatcher worker_service
```

Para encerrar:

```bash
docker compose down      # preserva os dados
docker compose down -v   # APAGA os dados
```

## Requisitos do desafio

| Requisito | Onde está |
|---|---|
| API e Worker em Go | [`cmd/api`](cmd/api/main.go) e [`cmd/worker`](cmd/worker/main.go) |
| `POST /orders`, com `product` e `quantity`, responde 201 e `order_id` | [`internal/httpapi/orders.go`](internal/httpapi/orders.go) |
| Pedido gravado no MongoDB com identificador único e estado `CRIADO` | [`internal/order/order.go`](internal/order/order.go) e [`internal/mongodb/order_store.go`](internal/mongodb/order_store.go) |
| Mensagem com o `order_id` e o estado a aplicar | [`internal/order/event.go`](internal/order/event.go) |
| Worker consome a mensagem, simula 2 segundos e atualiza o pedido | [`internal/order/processor.go`](internal/order/processor.go) |
| Broker de mensagens | Apache Kafka, em [`docker-compose.yml`](docker-compose.yml) |
| Serviços `mongodb`, `message_broker`, `api_service` e `worker_service`, com um comando | [`docker-compose.yml`](docker-compose.yml) |
| Dockerfile em múltiplas etapas | [`Dockerfile`](Dockerfile), comum a todas as aplicações |

**Três diferenças em relação ao texto do desafio:**

- O desafio descreve a mudança de `CRIADO` para `PROCESSADO`. Aqui, o pedido passa antes por
  `PROCESSANDO`, estado que o desafio também prevê. Assim, dá para ver que o trabalho começou.
- Quem publica a mensagem é o Dispatcher, e não a requisição HTTP. Se o Kafka estiver fora do
  ar, o pedido é aceito e publicado depois.
- A API exige um token, o que o desafio não pede. Sem ele, a resposta é 401.

## Evoluções

Não fazem parte do desafio original:

| Evolução | O que garante |
|---|---|
| Autenticação com Keycloak | Só usuários identificados criam pedidos |
| *Transactional Outbox*, com Dispatcher separado | Uma queda da API ou do Kafka não deixa um pedido gravado sem sua mensagem |
| Processamento idempotente, com número da tentativa | Mensagens repetidas ou Workers concorrentes não concluem o pedido duas vezes |
| Limite de falhas, estado `FALHOU` e DLQ | Mensagens com problema não travam a fila nem se perdem |
| Migrations versionadas | A estrutura do banco evolui com histórico |
| Validação, erros padronizados e health checks | A API é previsível para quem a consome e opera |
| Encerramento gracioso | O trabalho em andamento termina antes de o processo sair |

## Testes

Os testes unitários requerem [Go](https://go.dev/dl/) 1.27 ou superior. Os de integração
também requerem Docker: sobem MongoDB e Kafka reais e os removem no final.

```bash
make test               # unitários
make test-integration   # todos
```

Sem `make`: `go test -race ./...` e `go test -race -tags=integration ./...`.

## Limitações conhecidas

- **Repetir o `POST` pode criar outro pedido**, por exemplo após um erro 503. Um cabeçalho
  `Idempotency-Key` resolveria isso.
- **Não há consulta de pedidos na API**, e o pedido ainda não guarda quem o criou.
- **O login por usuário e senha no terminal é só para demonstração.** Em produção, ele seria feito
  pelo navegador, na página do Keycloak.
- **Vazão de até 3 pedidos por segundo:** são 6 partições e 2 segundos por pedido. Ao usar mais
  Workers (`docker compose up -d --scale worker_service=2`), eles dividem as partições, mas o
  limite não muda.
- **Ambiente só para desenvolvimento:** MongoDB e Kafka têm um único nó e não exigem senha, e o
  Keycloak roda em modo de desenvolvimento, com uma senha pública. Por isso, as portas só são
  publicadas em `127.0.0.1`.

As demais, com os motivos, estão em [Arquitetura](docs/ARCHITECTURE.md#limites).

## Desenvolvimento

| Comando | Descrição |
|---|---|
| `make up` | Sobe o ambiente, recompilando as aplicações |
| `make down` | Para o ambiente, preservando os dados |
| `make logs` | Acompanha os logs |
| `make build` | Compila os executáveis em `bin/` |
| `make lint` | Executa a análise estática (requer [golangci-lint](https://golangci-lint.run) 2.x) |
| `make run`, `make run-dispatcher`, `make run-worker` | Executa a aplicação fora do Docker, com os demais serviços do Compose |
| `make migrate-up`, `make migrate-status` | Aplica ou consulta as [migrations](docs/MIGRATIONS.md) |

Com o ambiente no ar, a porta 8080 já está em uso: `HTTP_ADDR=:8081 make run`.

| Serviço | Endereço na sua máquina | Endereço entre contêineres |
|---|---|---|
| `api_service` | `localhost:8080` | `api_service:8080` |
| `mongodb` | `localhost:27017` | `mongodb:27017` |
| `message_broker` | `localhost:29092` | `message_broker:9092` |
| `keycloak` | `localhost:8180` | `keycloak:8080` |

Para acessar o MongoDB da sua máquina, use `mongodb://localhost:27017/?directConnection=true`.
Sem essa opção, o cliente tenta o nome `mongodb`, que só existe dentro do Docker.

### Configuração

| Variável | Usada por | Padrão | Descrição |
|---|---|---|---|
| `MONGO_URI` | Todas | nenhum, obrigatória | Endereço do MongoDB, em replica set |
| `MONGO_DATABASE` | Todas | `order_processing` | Nome do banco |
| `LOG_LEVEL` | Todas | `info` | `debug`, `info`, `warn` ou `error` |
| `KAFKA_BROKERS` | Dispatcher e Worker | nenhum, obrigatória | Endereços `host:porta`, separados por vírgula |
| `AUTH_ISSUER_URL` | API | nenhum, obrigatória | Emissor aceito nos tokens (`iss`). Não é acessado |
| `AUTH_JWKS_URL` | API | nenhum, obrigatória | De onde a API lê as chaves públicas |
| `AUTH_AUDIENCE` | API | nenhum, obrigatória | Nome da API nos tokens (`aud`) |
| `HTTP_ADDR` | API | `:8080` | Endereço em que a API escuta |
| `SHUTDOWN_TIMEOUT` | API | `8s` | Prazo para concluir requisições ao encerrar |

No Docker Compose e nos comandos `make`, as obrigatórias já estão definidas.
