# Arquitetura

## Visão geral

São quatro executáveis Go, compilados pelo mesmo `Dockerfile`:

| Executável | Responsabilidade |
|---|---|
| `api` | Valida o pedido e grava o pedido e seu evento |
| `dispatcher` | Publica no Kafka os eventos gravados |
| `worker` | Processa os pedidos e atualiza seu estado |
| `migrate` | Atualiza a estrutura do banco e termina |

```
deploy/keycloak/       configuração importada pelo Keycloak
cmd/                   um main.go por executável: configuração e montagem
internal/order/        regras do pedido, criação e processamento
internal/outbox/       publicação dos eventos
internal/httpapi/      rotas, autenticação, validação da entrada e respostas
internal/auth/         validação do token
internal/mongodb/      acesso ao MongoDB
internal/kafka/        produtor, consumidor e DLQ
internal/migrations/   migrations e seu executor
internal/config/       leitura das variáveis de ambiente
```

`order` e `outbox` não conhecem HTTP, MongoDB nem Kafka: declaram, em interfaces pequenas, o
que precisam, e os outros pacotes as implementam. Por isso, as regras são testadas sem
infraestrutura.

## Caminho de um pedido

```mermaid
sequenceDiagram
    participant C as Cliente
    participant A as API
    participant M as MongoDB
    participant D as Dispatcher
    participant K as Kafka
    participant W as Worker
    Note over C: já obteve um token no Keycloak
    C->>A: POST /orders, com o token
    A->>A: valida o token
    A->>M: grava pedido (CRIADO) e evento, em uma transação
    A-->>C: 201 com order_id
    D->>M: reserva eventos pendentes
    D->>K: publica
    D->>M: marca como PUBLICADO
    K->>W: entrega a mensagem
    W->>M: PROCESSANDO
    Note over W: 2 segundos de trabalho
    W->>M: PROCESSADO
    W->>K: confirma a posição de leitura
```

### Estados

```mermaid
stateDiagram-v2
    [*] --> CRIADO
    CRIADO --> PROCESSANDO
    PROCESSANDO --> PROCESSADO
    PROCESSANDO --> FALHOU
    PROCESSADO --> [*]
    FALHOU --> [*]
```

`FALHOU` não faz parte do desafio original. Sem ele, um pedido com falha definitiva ficaria em
`PROCESSANDO` para sempre.

### Dados

| Coleção | Campos | Índices |
|---|---|---|
| `orders` | `order_id`, `product`, `quantity`, `status`, `created_at`; após o processamento, `attempts` e, se houve falha, `failures` e `last_error` | `order_id` único |
| `outbox` | `event_id`, `event_type`, `aggregate_id`, `payload`, `status`, `created_at`, e os campos de controle da publicação | `event_id` único; eventos pendentes; exclusão automática dos publicados após 7 dias |

A mensagem publicada em `orders.created.v1`, com o `order_id` como chave:

```json
{"event_id":"...","order_id":"...","status":"PROCESSANDO","created_at":"2026-12-31T18:03:41.676Z"}
```

`status` é o estado a aplicar, e não o estado atual do pedido.

## O que acontece quando algo falha

| Falha | Consequência |
|---|---|
| MongoDB fora do ar | A API responde 503 e `/health/ready` também. O Worker tenta até o banco voltar |
| Keycloak fora do ar | Não é possível obter tokens novos. Os já emitidos são aceitos até vencer, desde que a API já tenha a chave; sem ela, responde 503 |
| Kafka fora do ar | A API continua aceitando pedidos. Os eventos são publicados quando ele volta |
| Dispatcher cai após publicar e antes de registrar | O evento é publicado de novo, e o Worker ignora a repetição |
| Worker cai durante o processamento | A mensagem é entregue a outro Worker, que retoma o pedido |
| Worker congela, é substituído e volta | O banco recusa sua conclusão, pois outro já assumiu o pedido |
| O processamento falha | É tentado de novo; na 3ª falha, o pedido vira `FALHOU` e a mensagem vai para a DLQ |
| Mensagem inválida ou pedido inexistente | A mensagem vai para a DLQ na hora |
| DLQ indisponível | A mensagem não é confirmada, e a partição espera |

### Autenticação

O Keycloak confere a senha e emite um JWT: um token assinado, que qualquer um lê, mas ninguém
altera sem invalidar a assinatura. A API o valida sozinha, com a chave pública do Keycloak:

| Verificação | O que impede |
|---|---|
| Assinatura, somente RS256 | Tokens forjados ou alterados |
| `iss` | Tokens de outro emissor |
| `aud` | Tokens emitidos para outra aplicação |
| `exp` | Tokens vencidos |
| `sub` presente | Tokens sem usuário |

As chaves ficam em memória e são buscadas de novo quando aparece uma assinatura desconhecida, o
que cobre a troca de chaves. O motivo da recusa vai só para o log, sem o token.

O `iss` usa o endereço visto pelo cliente (`localhost`), que não funciona dentro do Docker. Por
isso, o endereço das chaves é configurado à parte.

Os health checks não exigem token.

### Publicação: Transactional Outbox

MongoDB e Kafka não compartilham transação. Se a API gravasse o pedido e depois publicasse a
mensagem, uma queda entre os dois passos deixaria o pedido sem processamento.

Por isso, a API grava o pedido e o evento na mesma transação do MongoDB, e o Dispatcher
publica os eventos pendentes, procurando novos a cada 500 ms.

| Situação do evento | Significado |
|---|---|
| `PENDENTE` | Aguarda publicação. Falhas temporárias são tentadas sem limite, com espera de até 60 s |
| `PUBLICADO` | Confirmado pelo Kafka. Apagado após 7 dias |
| `FALHOU` | Recusado em definitivo pelo Kafka. Não é apagado; o motivo está em `last_error` |

### Processamento: idempotência

O Kafka pode entregar a mesma mensagem mais de uma vez, e dois Workers podem disputar o mesmo
pedido por alguns instantes. Cada mudança de estado é uma única operação condicional no banco:

```
Assumir:   se status for CRIADO ou PROCESSANDO → PROCESSANDO, attempts + 1
Concluir:  se status for PROCESSANDO e attempts for o meu → PROCESSADO
```

O número da tentativa impede que um Worker substituído conclua o pedido de quem o assumiu. A
garantia é de uma única **conclusão**, não de uma única execução: após uma queda, o trabalho se
repete. A posição de leitura no Kafka só é confirmada no final.

### Falhas: tentativas e DLQ

A espera entre tentativas dobra, de 1 s até 10 s, com uma parte aleatória para que os Workers
não voltem todos no mesmo instante.

`failures` conta só as falhas do processamento. Quedas do Worker ou do banco não contam, para
que não reprovem um pedido válido.

A DLQ (*Dead Letter Queue*), `orders.created.v1.dlq`, guarda por 30 dias as mensagens
rejeitadas, com a chave e o conteúdo originais e estes cabeçalhos:

| Cabeçalho | Conteúdo |
|---|---|
| `dlq.reason` | Motivo da rejeição |
| `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset` | Posição da mensagem original |

O trabalho simulado nunca falha, então um pedido só chega a `FALHOU` nos testes. Para ver a DLQ
funcionando, publique uma mensagem inválida e leia o tópico:

```bash
echo 'invalida' | docker compose exec -T message_broker \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic orders.created.v1

docker compose exec message_broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders.created.v1.dlq --from-beginning \
  --formatter-property print.headers=true   # Ctrl+C para sair
```

## Decisões

| Decisão | Por quê | Alternativa e o que se perde |
|---|---|---|
| Kafka | Guarda as mensagens após a leitura e divide o trabalho por partições | RabbitMQ: mais leve e com DLQ nativa, mas a mensagem some após a confirmação |
| Outbox com processo separado | Não perde eventos, e a API não depende do Kafka | Publicar na requisição: menos componentes, mas pode perder a mensagem |
| Dispatcher consulta o banco | Simples e fácil de recuperar após uma queda | *Change Streams*: menor atraso, mas exige guardar a posição de leitura |
| Contador `attempts` no pedido | Uma condição na gravação resolve repetição e concorrência | Coleção de eventos processados: mais gravações e outra transação |
| Repetir no próprio Worker | Esperas curtas, sem tópicos extras | Tópicos de *retry*: não seguram a partição, mas perdem a ordem |
| Validar o token na própria API | Não depende do Keycloak a cada requisição | Consultá-lo sempre: permitiria revogar um token na hora; aqui, ele vale até vencer |
| Biblioteca `go-oidc` | Confere o token e renova as chaves | `golang-jwt`: popular, mas a busca das chaves ficaria por nossa conta |
| Migrations próprias, em Go | Histórico por migration e trava entre execuções | golang-migrate: pronto, mas guarda só a versão atual |
| `net/http` e `log/slog`, da biblioteca padrão | Bastam para três rotas | Frameworks: mais recursos e mais dependências |
| UUID versão 7 | Começa pelo horário, e os novos ficam próximos no índice | UUID versão 4: não revela o horário de criação |

## Limites

- **Pedido duplicado:** repetir o `POST` pode criar outro pedido.
- **Vazão:** até 3 pedidos por segundo, com 6 partições e 2 s por pedido. Aumentá-la exige mais
  partições.
- **Partição em espera:** um pedido que falha 3 vezes segura os seguintes da mesma partição por
  até 9 s.
- **DLQ manual:** uma mensagem pode aparecer nela mais de uma vez, e não há comando para
  devolvê-la à fila.
- **Pedido que derruba o Worker:** quedas não contam como falha, então ele seria tentado sem
  limite.
- **Observabilidade:** há logs estruturados e health checks, mas não métricas nem rastreamento.
- **Revogação:** um token já emitido vale até vencer, em 15 minutos, mesmo que o usuário seja
  bloqueado.
- **Tokens com assinatura desconhecida** fazem a API buscar as chaves de novo. Buscas simultâneas
  são unidas em uma só, mas não há limite de requisições.
- **Segurança do ambiente:** o Keycloak roda em modo de desenvolvimento, com uma senha pública, e
  MongoDB e Kafka não exigem senha. O ambiente não serve para produção.
