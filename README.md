# go-order-processing

Sistema de processamento assíncrono de pedidos em Go.

> 🚧 Em desenvolvimento. No momento, existem a estrutura inicial da API, a infraestrutura local, as migrations do banco e as regras do pedido. A API ainda não recebe pedidos nem se conecta ao MongoDB e ao Kafka.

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
curl http://localhost:8080/health/live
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
| `make run` | Executa a API localmente |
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
| `HTTP_ADDR` | `:8080` | Endereço em que a API escuta |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` ou `error` |
| `SHUTDOWN_TIMEOUT` | `8s` | Prazo para concluir requisições ao encerrar |
