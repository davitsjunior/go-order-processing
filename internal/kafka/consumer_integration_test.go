//go:build integration

package kafka

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/davitsjunior/go-order-processing/internal/kafkatest"
	"github.com/davitsjunior/go-order-processing/internal/order"
	"github.com/davitsjunior/go-order-processing/internal/outbox"
)

// recorder registra as mensagens concluídas, por consumidor.
type recorder struct {
	mu       sync.Mutex
	messages []string
}

func (r *recorder) add(message string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, message)
}

func (r *recorder) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.messages)
}

func newTopic(t *testing.T) string {
	t.Helper()
	topic := "consumer-" + cryptorand.Text()
	kafkatest.CreateTopic(t, kafkatest.Broker(t), topic, nil)
	return topic
}

func createDeadLetterTopic(t *testing.T, topic string) {
	t.Helper()
	kafkatest.CreateTopic(t, kafkatest.Broker(t), DeadLetterTopic(topic),
		map[string]string{"max.message.bytes": strconv.Itoa(deadLetterMaxBytes)})
}

// startConsumer retorna uma função que encerra o consumidor e espera ele terminar.
func startConsumer(t *testing.T, topic string, handle Handler) (stop func()) {
	t.Helper()
	c, err := NewConsumer([]string{kafkatest.Broker(t)}, topic, topic, handle, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewConsumer() error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	stop = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("consumer did not stop")
		}
	}
	t.Cleanup(stop)
	return stop
}

func publish(t *testing.T, topic string, events ...outbox.Event) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := errors.Join(newProducer(t, kafkatest.Broker(t), topic).Publish(ctx, events)...); err != nil {
		t.Fatalf("Publish() error: %v", err)
	}
}

func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// numbered cria n mensagens com a mesma chave, portanto na mesma partição.
func numbered(key string, n int) []outbox.Event {
	events := make([]outbox.Event, n)
	for i := range events {
		events[i] = outbox.Event{Key: key, Payload: fmt.Sprintf("%s%d", key, i)}
	}
	return events
}

func TestConsumerContinuesFromCommittedOffset(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	publish(t, topic, numbered("a", 3)...) // antes de o grupo existir

	var first recorder
	stop := startConsumer(t, topic, func(_ context.Context, m []byte) error { first.add(string(m)); return nil })
	waitFor(t, "first messages", func() bool { return len(first.all()) == 3 })
	stop()
	if want := []string{"a0", "a1", "a2"}; !slices.Equal(first.all(), want) {
		t.Errorf("messages = %v, want %v", first.all(), want)
	}

	publish(t, topic, outbox.Event{Key: "a", Payload: "new"})
	var second recorder
	startConsumer(t, topic, func(_ context.Context, m []byte) error { second.add(string(m)); return nil })
	waitFor(t, "new message", func() bool { return len(second.all()) > 0 })
	if want := []string{"new"}; !slices.Equal(second.all(), want) {
		t.Errorf("messages after restart = %v, want %v", second.all(), want)
	}
}

func TestConsumerRetriesTemporaryAndRejectsUnprocessable(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	createDeadLetterTopic(t, topic)
	publish(t, topic, numbered("a", 3)...)

	var attempts, done recorder
	startConsumer(t, topic, func(_ context.Context, m []byte) error {
		attempts.add(string(m))
		switch {
		case string(m) == "a0":
			return fmt.Errorf("%w: bad", order.ErrUnprocessable)
		case string(m) == "a1" && len(attempts.all()) < 4:
			return errors.New("temporary")
		}
		done.add(string(m))
		return nil
	})

	waitFor(t, "last message", func() bool { return slices.Contains(done.all(), "a2") })
	if want := []string{"a0", "a1", "a1", "a1", "a2"}; !slices.Equal(attempts.all(), want) {
		t.Errorf("attempts = %v, want %v", attempts.all(), want)
	}

	got := kafkatest.Consume(t, DeadLetterTopic(topic), 1)
	if len(got) != 1 || string(got[0].Key) != "a" || string(got[0].Value) != "a0" {
		t.Fatalf("dead letters = %v, want only a0", got)
	}
	original := kafkatest.Consume(t, topic, 3)[0]
	want := map[string]string{
		"dlq.reason":             "unprocessable message: bad",
		"dlq.original_topic":     topic,
		"dlq.original_partition": strconv.Itoa(int(original.Partition)),
		"dlq.original_offset":    "0",
	}
	if headers := headersOf(got[0]); !maps.Equal(headers, want) {
		t.Errorf("headers = %v, want %v", headers, want)
	}
}

func headersOf(r *kgo.Record) map[string]string {
	headers := map[string]string{}
	for _, h := range r.Headers {
		headers[h.Key] = string(h.Value)
	}
	return headers
}

// A maior mensagem aceita pelo tópico original, com um motivo igualmente grande, também
// precisa caber na DLQ: senão, pararia a partição para sempre.
func TestConsumerSendsLargestMessageToDeadLetter(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	createDeadLetterTopic(t, topic)
	random := make([]byte, 499_900) // incompressível o bastante para ocupar quase 1 MB
	_, _ = cryptorand.Read(random)
	large := hex.EncodeToString(random)
	publish(t, topic, outbox.Event{Key: "a", Payload: large})

	startConsumer(t, topic, func(_ context.Context, m []byte) error {
		return fmt.Errorf("%w: é%s", order.ErrUnprocessable, m)
	})
	got := kafkatest.Consume(t, DeadLetterTopic(topic), 1)[0]
	if string(got.Value) != large {
		t.Errorf("value has %d bytes, want the original %d", len(got.Value), len(large))
	}
	if n := len(headersOf(got)["dlq.reason"]); n == 0 || n > maxReasonBytes {
		t.Errorf("reason has %d bytes, want 1 to %d", n, maxReasonBytes)
	}
}

// O cliente guarda o identificador do tópico, que muda quando ele é recriado.
func TestConsumerUsesRecreatedDeadLetterTopic(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	createDeadLetterTopic(t, topic)
	publish(t, topic, outbox.Event{Key: "a", Payload: "before"})
	startConsumer(t, topic, func(context.Context, []byte) error { return order.ErrUnprocessable })
	kafkatest.Consume(t, DeadLetterTopic(topic), 1)

	kafkatest.DeleteTopic(t, DeadLetterTopic(topic))
	time.Sleep(500 * time.Millisecond) // o Kafka conclui a exclusão em segundo plano
	createDeadLetterTopic(t, topic)
	publish(t, topic, outbox.Event{Key: "a", Payload: "after"})

	if got := kafkatest.Consume(t, DeadLetterTopic(topic), 1); string(got[0].Value) != "after" {
		t.Errorf("dead letter = %q, want after", got[0].Value)
	}
}

// Sem a DLQ, a mensagem não pode ser confirmada, nem ser processada de novo.
func TestConsumerWaitsForDeadLetterTopic(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	publish(t, topic, numbered("a", 2)...)
	var handled recorder
	handle := func(_ context.Context, m []byte) error {
		handled.add(string(m))
		if string(m) == "a0" {
			return order.ErrUnprocessable
		}
		return nil
	}

	stop := startConsumer(t, topic, handle)
	waitFor(t, "rejection", func() bool { return len(handled.all()) > 0 })
	time.Sleep(handleTimeout + 2*minRetryDelay) // o primeiro envio falha e o segundo começa
	stop()
	if want := []string{"a0"}; !slices.Equal(handled.all(), want) {
		t.Fatalf("handled = %v, want %v", handled.all(), want)
	}

	createDeadLetterTopic(t, topic)
	startConsumer(t, topic, handle)
	waitFor(t, "next message", func() bool { return slices.Contains(handled.all(), "a1") })
	if want := []string{"a0", "a0", "a1"}; !slices.Equal(handled.all(), want) {
		t.Errorf("handled = %v, want %v", handled.all(), want)
	}
	if got := kafkatest.Consume(t, DeadLetterTopic(topic), 1); string(got[0].Value) != "a0" {
		t.Errorf("dead letter = %s, want a0", got[0].Value)
	}
}

// Uma mensagem presa em uma partição não pode impedir o avanço das outras.
func TestConsumerProcessesPartitionsInParallel(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	var others []outbox.Event
	for i := range 30 {
		others = append(others, outbox.Event{Key: fmt.Sprint("k", i), Payload: "other"})
	}
	publish(t, topic, outbox.Event{Key: "blocked", Payload: "blocked"})
	publish(t, topic, others...)

	unblock := make(chan struct{})
	defer close(unblock)
	blocked := make(chan struct{})
	var done recorder
	startConsumer(t, topic, func(ctx context.Context, m []byte) error {
		if string(m) == "blocked" {
			close(blocked)
			select {
			case <-unblock:
			case <-ctx.Done():
			}
			return nil
		}
		done.add(string(m))
		return nil
	})

	<-blocked
	// As que dividem a partição com a presa esperam; as demais seguem.
	waitFor(t, "other partitions", func() bool { return len(done.all()) >= 15 })
	publish(t, topic, others...) // e continuam recebendo mensagens novas
	waitFor(t, "new messages in other partitions", func() bool { return len(done.all()) >= 35 })
}

func TestConsumerFinishesCurrentMessageOnShutdown(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	publish(t, topic, numbered("a", 2)...)

	started := make(chan struct{}, 2)
	var done recorder
	stop := startConsumer(t, topic, func(ctx context.Context, m []byte) error {
		started <- struct{}{}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
		done.add(string(m))
		return nil
	})
	<-started
	stop()
	if want := []string{"a0"}; !slices.Equal(done.all(), want) {
		t.Fatalf("messages = %v, want only the current one, %v", done.all(), want)
	}

	var next recorder
	startConsumer(t, topic, func(_ context.Context, m []byte) error { next.add(string(m)); return nil })
	waitFor(t, "pending message", func() bool { return len(next.all()) > 0 })
	if want := []string{"a1"}; !slices.Equal(next.all(), want) {
		t.Errorf("messages after restart = %v, want %v", next.all(), want)
	}
}

func TestConsumerKeepsMessageWhenStoppedDuringRetry(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	publish(t, topic, numbered("a", 1)...)

	failed := make(chan struct{}, 100)
	stop := startConsumer(t, topic, func(context.Context, []byte) error {
		failed <- struct{}{}
		return errors.New("temporary")
	})
	<-failed
	stop()

	var next recorder
	startConsumer(t, topic, func(_ context.Context, m []byte) error { next.add(string(m)); return nil })
	waitFor(t, "message", func() bool { return len(next.all()) == 1 })
}

// O segundo consumidor entra e o primeiro sai no meio do trabalho: as partições mudam de
// dono sem perder, repetir nem desordenar mensagens.
func TestConsumersShareAndHandOverPartitions(t *testing.T) {
	t.Parallel()
	const keys, perKey = 24, 15
	topic := newTopic(t)
	var events []outbox.Event
	for i := range perKey {
		for k := range keys {
			events = append(events, outbox.Event{Key: fmt.Sprintf("k%02d-", k), Payload: fmt.Sprintf("k%02d-%02d", k, i)})
		}
	}
	publish(t, topic, events...)

	var all, first, second recorder
	slowly := func(own *recorder) Handler {
		return func(_ context.Context, m []byte) error {
			time.Sleep(100 * time.Millisecond)
			own.add(string(m))
			all.add(string(m))
			return nil
		}
	}
	stopFirst := startConsumer(t, topic, slowly(&first))
	waitFor(t, "first consumer", func() bool { return len(first.all()) > 0 })
	startConsumer(t, topic, slowly(&second))
	waitFor(t, "second consumer", func() bool { return len(second.all()) > 10 })
	before := len(first.all())
	waitFor(t, "both working", func() bool { return len(first.all()) > before })
	stopFirst()
	waitFor(t, "all messages", func() bool { return len(all.all()) >= keys*perKey })

	last := map[string]string{}
	for _, m := range all.all() {
		key, _, _ := strings.Cut(m, "-")
		if m <= last[key] {
			t.Errorf("message %s came after %s", m, last[key])
		}
		last[key] = m
	}
	if got := len(all.all()); got != keys*perKey {
		t.Errorf("processed %d messages, want %d", got, keys*perKey)
	}
}

func TestNewConsumerRejectsInvalidBroker(t *testing.T) {
	if _, err := NewConsumer([]string{"host:invalid"}, "t", "g", nil, slog.New(slog.DiscardHandler)); err == nil {
		t.Error("expected error")
	}
}
