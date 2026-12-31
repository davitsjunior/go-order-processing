//go:build integration

// Package kafkatest fornece um Kafka real e descartável aos testes de integração.
package kafkatest

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Mesma versão usada no docker-compose.yml.
const image = "apache/kafka:4.3.2"

// Um contêiner por pacote de teste. O Testcontainers o remove quando o processo termina.
var startShared = sync.OnceValues(func() (string, error) {
	broker, _, err := start()
	return broker, err
})

func start() (string, testcontainers.Container, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// O Kafka informa aos clientes o próprio endereço, então a porta publicada precisa
	// ser conhecida antes de ele iniciar.
	port, err := freePort(ctx)
	if err != nil {
		return "", nil, err
	}
	broker := net.JoinHostPort("127.0.0.1", port)
	const containerPort = "29092/tcp"
	c, err := testcontainers.Run(ctx, image,
		testcontainers.WithExposedPorts(containerPort),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.PortBindings = network.PortMap{
				network.MustParsePort(containerPort): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: port}},
			}
		}),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                          "1",
			"KAFKA_PROCESS_ROLES":                    "broker,controller",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":         "1@localhost:9093",
			"KAFKA_CONTROLLER_LISTENER_NAMES":        "CONTROLLER",
			"KAFKA_LISTENERS":                        "EXTERNAL://:29092,CONTROLLER://localhost:9093",
			"KAFKA_ADVERTISED_LISTENERS":             "EXTERNAL://" + broker,
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":   "EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":       "EXTERNAL",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":        "false",
			// O padrão espera 3 s por outros membros antes de iniciar um grupo novo.
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
			"KAFKA_HEAP_OPTS":                        "-Xms256m -Xmx512m",
		}),
		testcontainers.WithWaitStrategy(wait.ForLog("Kafka Server started")),
	)
	return broker, c, err
}

// Broker retorna o endereço do Kafka de teste, iniciando-o na primeira chamada.
func Broker(t *testing.T) string {
	t.Helper()
	broker, err := startShared()
	if err != nil {
		t.Fatalf("start kafka container: %v", err)
	}
	return broker
}

// StartDedicated inicia um Kafka exclusivo do teste e retorna como pará-lo.
func StartDedicated(t *testing.T) (broker string, stop func()) {
	t.Helper()
	broker, c, err := start()
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatalf("start kafka container: %v", err)
	}
	return broker, func() {
		t.Helper()
		if err := c.Stop(t.Context(), nil); err != nil {
			t.Fatalf("stop kafka: %v", err)
		}
	}
}

// CreateTopic cria um tópico com 6 partições. Configs são opcionais.
func CreateTopic(t *testing.T, broker, topic string, configs map[string]string) {
	t.Helper()
	client := newClient(t, broker)
	reqTopic := kmsg.NewCreateTopicsRequestTopic()
	reqTopic.Topic, reqTopic.NumPartitions, reqTopic.ReplicationFactor = topic, 6, 1
	for name, value := range configs {
		config := kmsg.NewCreateTopicsRequestTopicConfig()
		config.Name, config.Value = name, &value
		reqTopic.Configs = append(reqTopic.Configs, config)
	}
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = append(req.Topics, reqTopic)
	resp, err := req.RequestWith(t.Context(), client)
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if err := kerr.ErrorForCode(resp.Topics[0].ErrorCode); err != nil {
		t.Fatalf("create topic: %v", err)
	}
}

// DeleteTopic apaga um tópico do Kafka compartilhado.
func DeleteTopic(t *testing.T, topic string) {
	t.Helper()
	reqTopic := kmsg.NewDeleteTopicsRequestTopic()
	reqTopic.Topic = &topic
	req := kmsg.NewPtrDeleteTopicsRequest()
	req.TopicNames, req.Topics = []string{topic}, append(req.Topics, reqTopic)
	resp, err := req.RequestWith(t.Context(), newClient(t, Broker(t)))
	if err != nil {
		t.Fatalf("delete topic: %v", err)
	}
	if err := kerr.ErrorForCode(resp.Topics[0].ErrorCode); err != nil {
		t.Fatalf("delete topic: %v", err)
	}
}

// Consume lê do início do tópico, no Kafka compartilhado, até receber n mensagens.
func Consume(t *testing.T, topic string, n int) []*kgo.Record {
	t.Helper()
	client := newClient(t, Broker(t), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var records []*kgo.Record
	for len(records) < n {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("received %d messages, want %d", len(records), n)
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

func newClient(t *testing.T, broker string, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	client, err := kgo.NewClient(append(opts, kgo.SeedBrokers(broker))...)
	if err != nil {
		t.Fatalf("create kafka client: %v", err)
	}
	t.Cleanup(client.Close)
	return client
}

func freePort(ctx context.Context) (string, error) {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("find free port: %w", err)
	}
	defer func() { _ = ln.Close() }()
	_, port, err := net.SplitHostPort(ln.Addr().String())
	return port, err
}
