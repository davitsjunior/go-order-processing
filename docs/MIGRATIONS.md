# Migrations do MongoDB

A estrutura do banco (coleções e índices) evolui por migrations escritas em Go, em
`internal/migrations`, e aplicadas pelo executável `migrate`. A API não executa migrations:
ela, o Dispatcher e o Worker só conferem, ao iniciar, se a que exigem já foi aplicada.

## Executar

`docker compose up -d` aplica as pendentes automaticamente. Para conferir o resultado:

```bash
docker compose ps -a migrate   # Exited (0) indica sucesso
docker compose logs migrate
```

Com Go instalado, também é possível executá-las da sua máquina:

```bash
make migrate-up
make migrate-status
```

Para usar outro banco, informe `MONGO_URI`:

```bash
make migrate-up MONGO_URI="mongodb://localhost:37017/?directConnection=true"
```

| Variável | Padrão | Descrição |
|---|---|---|
| `MONGO_URI` | nenhum, obrigatória | Endereço do MongoDB. Os comandos `make` usam o do Docker Compose |
| `MONGO_DATABASE` | `order_processing` | Nome do banco |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` ou `error` |

## Consultar

`make migrate-status` não altera o banco:

```
VERSION  NAME                         STATUS   ATTEMPTS  FINISHED AT           NOTES
0001     create_orders                applied  1         2026-12-30T04:57:57Z
0002     create_outbox                applied  1         2026-12-30T15:14:12Z
0003     add_outbox_dispatch_indexes  applied  1         2026-12-30T16:20:10Z
```

| Status | Significado |
|---|---|
| `pending` | Ainda não executada |
| `running` | Em execução, ou o processo caiu no meio; será executada de novo |
| `applied` | Concluída |
| `failed` | Falhou; o motivo aparece em `NOTES` |

O histórico fica na coleção `schema_migrations`.

## Criar

1. Crie `internal/migrations/NNNN_nome.go` com o próximo número:

   ```go
   var addOrdersStatusIndex = Migration{
   	Version: 4,
   	Name:    "add_orders_status_index",
   	Up: func(ctx context.Context, db *mongo.Database) error {
   		_, err := db.Collection("orders").Indexes().CreateOne(ctx, mongo.IndexModel{
   			Keys:    bson.D{{Key: "status", Value: 1}},
   			Options: options.Index().SetName("ix_orders_status"),
   		})
   		return err
   	},
   }
   ```

2. Inclua-a em `All()`, em `internal/migrations/migration.go`.
3. Execute `make test-integration`. Todas as migrations são verificadas quanto à idempotência.

### Regras

- **Seja idempotente.** Após uma falha, a migration é executada de novo desde o início.
- **Respeite o contexto.** Repasse `ctx` a todas as operações: ele é cancelado se a trava for perdida.
- **Nunca altere uma migration já integrada à `main`.** Crie outra para corrigir.
- **Não remova o que a versão atual da aplicação usa.** Adicione o novo, atualize a aplicação e só remova o antigo em uma entrega posterior.

## Falhas

A execução para na primeira falha, com código de saída diferente de 0. Corrija a causa e
execute de novo: as já aplicadas não são repetidas.

Não existe comando para desfazer. Para reverter uma mudança, crie uma nova migration.

| Mensagem | Causa e solução |
|---|---|
| `migrations are locked by another process` | Outra execução está em andamento. Se ela caiu, a trava expira em até 30 s |
| `migration lock lost` | A trava não pôde ser renovada. Verifique o MongoDB e execute de novo |
| `is "a" in the code but "b" in the database` | Uma migration já aplicada foi renomeada. Restaure o nome original |
| `is older than the last applied version` | Duas branches criaram migrations em paralelo. Renumere a que ainda não foi aplicada |
