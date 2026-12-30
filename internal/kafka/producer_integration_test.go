//go:build integration

package kafka

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/davitsjunior/go-order-processing/internal/kafkatest"
	"github.com/davitsjunior/go-order-processing/internal/outbox"
)

func newProducer(t *testing.T, broker, topic string) *Producer {
	t.Helper()
	p, err := NewProducer([]string{broker}, topic)
	if err != nil {
		t.Fatalf("NewProducer() error: %v", err)
	}
	t.Cleanup(p.Close)
	return p
}

func TestPublishReportsEachEvent(t *testing.T) {
	topic := "small-messages-" + rand.Text() // único, para permitir repetir o teste
	kafkatest.CreateTopic(t, kafkatest.Broker(t), topic, map[string]string{"max.message.bytes": "1000"})
	p := newProducer(t, kafkatest.Broker(t), topic)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Texto aleatório, para que a compressão não o reduza abaixo do limite.
	random := make([]byte, 3000)
	_, _ = rand.Read(random)
	got := p.Publish(ctx, []outbox.Event{
		{Key: "a", Payload: "1"},
		{Key: "a", Payload: hex.EncodeToString(random)},
		{Key: "b", Payload: "2"},
		{Key: "a", Payload: "3"},
	})
	if !errors.Is(got[1], outbox.ErrPermanent) {
		t.Errorf("large message: error = %v, want %v", got[1], outbox.ErrPermanent)
	}
	// O Kafka recusa lotes inteiros; as mensagens válidas não podem ser prejudicadas.
	if err := errors.Join(got[0], got[2], got[3]); err != nil {
		t.Fatalf("valid messages failed with the large one: %v", err)
	}

	var sameKey []string
	partitions := map[int32]bool{}
	for _, r := range kafkatest.Consume(t, topic, 3) {
		if string(r.Key) == "a" {
			sameKey = append(sameKey, string(r.Value))
			partitions[r.Partition] = true
		}
	}
	if strings.Join(sameKey, "") != "13" || len(partitions) != 1 {
		t.Errorf("key a: values %v in partitions %v, want 1 and 3 in a single one", sameKey, partitions)
	}
}

func TestPublishToMissingTopicIsNotPermanent(t *testing.T) {
	p := newProducer(t, kafkatest.Broker(t), "missing")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	got := p.Publish(ctx, []outbox.Event{{Key: "a", Payload: "1"}})
	if got[0] == nil || errors.Is(got[0], outbox.ErrPermanent) {
		t.Errorf("error = %v, want a temporary failure", got[0])
	}
}

// Aceita conexões e nunca responde, como um broker congelado.
func TestPublishRespectsDeadline(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	p := newProducer(t, ln.Addr().String(), "any")
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	started := time.Now()
	got := p.Publish(ctx, []outbox.Event{{Key: "a", Payload: "1"}})
	if got[0] == nil || errors.Is(got[0], outbox.ErrPermanent) || time.Since(started) > 3*time.Second {
		t.Errorf("error = %v after %s, want a temporary failure on time", got[0], time.Since(started))
	}
}

// Com uma conexão já estabelecida, o cliente sozinho não cumpre o prazo.
func TestPublishRespectsDeadlineAfterBrokerStops(t *testing.T) {
	broker, stop := kafkatest.StartDedicated(t)
	kafkatest.CreateTopic(t, broker, "events", nil)
	p := newProducer(t, broker, "events")
	event := []outbox.Event{{Key: "a", Payload: "1"}}
	first, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := p.Publish(first, event)[0]; err != nil {
		t.Fatalf("Publish() before the outage: %v", err)
	}

	stop()

	for range 3 {
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		started := time.Now()
		err := p.Publish(ctx, event)[0]
		cancel()
		if err == nil || errors.Is(err, outbox.ErrPermanent) || time.Since(started) > time.Second {
			t.Errorf("error = %v after %s, want a temporary failure on time", err, time.Since(started))
		}
	}
	started := time.Now()
	p.Close()
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Errorf("Close() took %s", elapsed)
	}
}
