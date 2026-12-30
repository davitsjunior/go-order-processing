# go-order-processing

Sistema de processamento assíncrono de pedidos em Go.

> 🚧 Em desenvolvimento. No momento, existe apenas a estrutura inicial da API.

## Pré-requisitos

- Go 1.27 ou superior
- Make
- [golangci-lint](https://golangci-lint.run) 2.x (somente para `make lint`)

## Comandos

| Comando | Descrição |
|---|---|
| `make run` | Executa a API localmente |
| `make build` | Compila os executáveis em `bin/` |
| `make test` | Executa os testes com detector de condições de corrida |
| `make lint` | Executa a análise estática |

Com a API em execução:

```bash
curl http://localhost:8080/health/live
# {"status":"ok"}
```

## Configuração

| Variável | Padrão | Descrição |
|---|---|---|
| `HTTP_ADDR` | `:8080` | Endereço em que a API escuta |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` ou `error` |
| `SHUTDOWN_TIMEOUT` | `8s` | Prazo para concluir requisições ao encerrar |
