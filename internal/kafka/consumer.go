package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/davitsjunior/go-order-processing/internal/order"
)

// GroupOrderWorker identifica os Workers no Kafka: as partições são divididas entre os
// membros do grupo, e a posição de leitura é guardada por grupo.
const GroupOrderWorker = "order-worker"

const (
	// A soma dos três precisa caber nos 10 s que o Docker espera ao encerrar.
	handleTimeout = 5 * time.Second
	commitTimeout = 2 * time.Second
	leaveTimeout  = time.Second

	// A espera dobra a cada falha seguida da mesma mensagem, até o máximo. Um máximo maior
	// atrasaria a retomada quando o MongoDB ou o Kafka voltasse.
	minRetryDelay = time.Second
	maxRetryDelay = 10 * time.Second

	// Tempo sem sinal de vida até o Kafka passar as partições de um consumidor morto a
	// outro. O padrão, 45 s, atrasaria a retomada. O sinal é enviado em segundo plano, a
	// cada 3 s, e não depende da duração do processamento.
	sessionTimeout = 10 * time.Second

	// Por padrão, retomar uma partição poderia esperar 5 s até a próxima busca.
	fetchMaxWait = 500 * time.Millisecond
	// O processamento é lento: buscar pouco por vez evita guardar muito em memória.
	fetchMaxPartitionBytes = 64 << 10
)

// Handler processa o conteúdo de uma mensagem. order.ErrUnprocessable a envia para a DLQ;
// qualquer outro erro faz com que seja tentada de novo.
type Handler func(ctx context.Context, message []byte) error

// Consumer lê um tópico como membro de um grupo. As partições são processadas em
// paralelo; dentro de cada uma, as mensagens seguem a ordem.
//
// A posição de leitura só é confirmada depois do processamento ou do envio à DLQ. Por
// isso, nenhuma mensagem se perde em uma queda, mas pode ser entregue mais de uma vez.
type Consumer struct {
	client *kgo.Client
	topic  string
	handle Handler
	logger *slog.Logger

	mu      sync.Mutex
	workers map[int32]*partitionWorker
	closed  bool
}

// partitionWorker processa uma partição enquanto ela pertencer a este consumidor.
type partitionWorker struct {
	batches chan []*kgo.Record
	stop    chan struct{} // fechado para pedir o encerramento
	done    chan struct{} // fechado quando o encerramento termina
}

// NewConsumer cria um Consumer. A conexão só começa em Run. O tópico DeadLetterTopic(topic)
// precisa existir: sem ele, uma mensagem rejeitada para a partição até que seja criado.
func NewConsumer(brokers []string, topic, group string, handle Handler, logger *slog.Logger) (*Consumer, error) {
	c := &Consumer{topic: topic, handle: handle, logger: logger, workers: map[int32]*partitionWorker{}}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		// Vale só para um grupo sem posição gravada: lê o que já foi publicado.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(sessionTimeout),
		// Impede que uma partição mude de dono entre a leitura e a entrega à goroutine.
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, p map[string][]int32) { c.assign(p[topic]) }),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, p map[string][]int32) { c.release(p[topic]) }),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, p map[string][]int32) { c.release(p[topic]) }),
		kgo.FetchMaxWait(fetchMaxWait),
		kgo.FetchMaxPartitionBytes(fetchMaxPartitionBytes),
		// Para o envio à DLQ, pelo mesmo cliente.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowIdempotentProduceCancellation(),
		kgo.ProducerBatchMaxBytes(deadLetterMaxBytes),
	)
	if err != nil {
		return nil, fmt.Errorf("configure kafka consumer: %w", err)
	}
	c.client = client
	return c, nil
}

// Run consome até ctx ser cancelado. Então conclui as mensagens em andamento, confirma
// suas posições e sai do grupo. Só pode ser chamado uma vez.
func (c *Consumer) Run(ctx context.Context) {
	for ctx.Err() == nil {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() == nil {
			fetches.EachError(func(_ string, partition int32, err error) {
				c.logger.Error("fetch messages", "partition", partition, "error", err)
			})
			fetches.EachPartition(func(p kgo.FetchTopicPartition) { c.dispatch(p.Partition, p.Records) })
		}
		c.client.AllowRebalance()
	}
	c.close()
}

func (c *Consumer) close() {
	c.mu.Lock()
	c.closed = true
	var partitions []int32
	for p := range c.workers {
		partitions = append(partitions, p)
	}
	c.mu.Unlock()
	c.release(partitions)

	// Avisar a saída libera as partições na hora. Sem isso, elas esperariam sessionTimeout.
	ctx, cancel := context.WithTimeout(context.Background(), leaveTimeout)
	defer cancel()
	if err := c.client.LeaveGroupContext(ctx); err != nil {
		c.logger.Warn("leave consumer group", "error", err)
	}
	c.client.Close()
}

// dispatch entrega as mensagens à goroutine da partição e pausa a busca até que ela
// termine. Assim, uma partição ocupada não atrasa as outras nem acumula mensagens.
func (c *Consumer) dispatch(partition int32, records []*kgo.Record) {
	if len(records) == 0 {
		return
	}
	c.mu.Lock()
	w := c.workers[partition]
	c.mu.Unlock()
	if w == nil {
		return // a partição não é mais deste consumidor; outro receberá as mensagens
	}
	c.client.PauseFetchPartitions(map[string][]int32{c.topic: {partition}})
	select {
	case w.batches <- records:
	case <-w.stop:
	}
}

func (c *Consumer) assign(partitions []int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || len(partitions) == 0 {
		return
	}
	c.logger.Info("partitions assigned", "partitions", partitions)
	for _, p := range partitions {
		w := &partitionWorker{
			batches: make(chan []*kgo.Record, 1),
			stop:    make(chan struct{}),
			done:    make(chan struct{}),
		}
		c.workers[p] = w
		c.resume(p) // pode ter ficado pausada em uma posse anterior
		go c.work(p, w)
	}
}

// release encerra as goroutines das partições e espera a mensagem atual de cada uma.
func (c *Consumer) release(partitions []int32) {
	c.mu.Lock()
	var released []*partitionWorker
	for _, p := range partitions {
		if w := c.workers[p]; w != nil {
			delete(c.workers, p)
			close(w.stop)
			released = append(released, w)
		}
	}
	c.mu.Unlock()
	for _, w := range released {
		<-w.done
	}
	if len(released) > 0 {
		c.logger.Info("partitions released", "partitions", partitions)
	}
}

func (c *Consumer) resume(partition int32) {
	c.client.ResumeFetchPartitions(map[string][]int32{c.topic: {partition}})
}

func (c *Consumer) work(partition int32, w *partitionWorker) {
	defer close(w.done)
	for {
		select {
		case <-w.stop:
			return
		case records := <-w.batches:
			for _, r := range records {
				if stopped(w.stop) || !c.process(r, w.stop) {
					return // o próximo dono recomeça da última posição confirmada
				}
			}
			c.resume(partition)
		}
	}
}

// process insiste na mensagem até concluí-la ou enviá-la à DLQ, e então confirma sua
// posição. Retorna false se o encerramento foi pedido antes disso.
func (c *Consumer) process(r *kgo.Record, stop <-chan struct{}) bool {
	logger := c.logger.With("partition", r.Partition, "offset", r.Offset)
	var rejection error // depois de rejeitada, só resta repetir o envio à DLQ
	for failures := 1; ; failures++ {
		// O prazo não depende do encerramento: o trabalho já iniciado é concluído. Ele
		// inclui o envio à DLQ, para que os dois caibam no prazo do Docker.
		ctx, cancel := context.WithTimeout(context.Background(), handleTimeout)
		var err error
		if rejection == nil {
			err = c.handle(ctx, r.Value)
			if errors.Is(err, order.ErrUnprocessable) {
				rejection = err
			}
		}
		if rejection != nil {
			err = sendToDeadLetter(ctx, c.client, r, rejection)
		}
		cancel()
		if err == nil {
			break
		}
		delay := retryDelay(failures)
		logger.Warn("message failed, will retry", "error", err, "delay", delay.String())
		select {
		case <-stop:
			return false
		case <-time.After(delay):
		}
	}
	if rejection != nil {
		logger.Error("message sent to dead letter topic", "topic", DeadLetterTopic(r.Topic), "reason", rejection)
	}
	if err := c.commit(r); err != nil {
		// Não impede de seguir: a próxima confirmação da partição inclui esta.
		logger.Error("commit offset", "error", err)
	}
	return true
}

// retryDelay sorteia a espera entre metade e o total do valor calculado (jitter), para que
// os Workers não voltem todos no mesmo instante depois de uma queda.
func retryDelay(failures int) time.Duration {
	delay := maxRetryDelay
	// O limite do deslocamento evita estourar o inteiro após muitas falhas.
	if shift := failures - 1; shift < 10 {
		delay = min(minRetryDelay<<shift, maxRetryDelay)
	}
	return delay/2 + rand.N(delay/2+1) //nolint:gosec // não é uso criptográfico
}

// commit insiste por um curto prazo, pois o Kafka recusa confirmações durante parte de
// um rebalanceamento.
func (c *Consumer) commit(r *kgo.Record) error {
	ctx, cancel := context.WithTimeout(context.Background(), commitTimeout)
	defer cancel()
	for {
		err := c.client.CommitRecords(ctx, r)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func stopped(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}
