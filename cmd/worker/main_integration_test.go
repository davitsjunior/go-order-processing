//go:build integration

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"syscall"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/davitsjunior/go-order-processing/internal/kafka"
	"github.com/davitsjunior/go-order-processing/internal/kafkatest"
	"github.com/davitsjunior/go-order-processing/internal/migrations"
	"github.com/davitsjunior/go-order-processing/internal/mongodb"
	"github.com/davitsjunior/go-order-processing/internal/mongotest"
	"github.com/davitsjunior/go-order-processing/internal/order"
	"github.com/davitsjunior/go-order-processing/internal/outbox"
)

// Percorre o fluxo inteiro, com uma mensagem inválida antes, e envia o SIGTERM no meio do processamento: o pedido precisa
// ser concluído antes de o Worker encerrar.
func TestRunProcessesOrderAndFinishesItOnSIGTERM(t *testing.T) {
	db := mongotest.NewDatabase(t)
	logger := slog.New(slog.DiscardHandler)
	runner, err := migrations.NewRunner(db, migrations.All(), logger)
	if err != nil {
		t.Fatalf("NewRunner() error: %v", err)
	}
	if err := runner.Up(t.Context()); err != nil {
		t.Fatalf("Up() error: %v", err)
	}
	kafkatest.CreateTopic(t, kafkatest.Broker(t), kafka.TopicOrdersCreated, nil)
	kafkatest.CreateTopic(t, kafkatest.Broker(t), kafka.DeadLetterTopic(kafka.TopicOrdersCreated), nil)
	producer := newProducer(t)
	if err := producer.Publish(t.Context(), []outbox.Event{{Key: "k", Payload: "{"}})[0]; err != nil {
		t.Fatalf("Publish() error: %v", err)
	}
	startDispatcher(t, db, producer, logger)

	result := make(chan error, 1)
	go func() { result <- run(t.Context(), env(t, db), io.Discard) }()
	o, err := order.NewService(mongodb.NewOrderStore(db)).Create(t.Context(), "Teclado", 2)
	if err != nil {
		t.Fatalf("Create() error: %v", err)
	}

	deadline := time.Now().Add(20 * time.Second)
	for status(t, db, o.ID) != order.StatusProcessing {
		if time.Now().After(deadline) {
			t.Fatalf("status = %s, want %s", status(t, db, o.ID), order.StatusProcessing)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Errorf("run() = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run() did not stop")
	}
	if got := status(t, db, o.ID); got != order.StatusProcessed {
		t.Errorf("status = %s, want %s", got, order.StatusProcessed)
	}
	if got := kafkatest.Consume(t, kafka.DeadLetterTopic(kafka.TopicOrdersCreated), 1); string(got[0].Value) != "{" {
		t.Errorf("dead letter = %q, want the invalid message", got[0].Value)
	}
}

func TestRunRefusesOutdatedDatabase(t *testing.T) {
	if err := run(t.Context(), env(t, mongotest.NewDatabase(t)), io.Discard); !errors.Is(err, migrations.ErrOutdated) {
		t.Errorf("run() = %v, want %v", err, migrations.ErrOutdated)
	}
}

func newProducer(t *testing.T) *kafka.Producer {
	t.Helper()
	producer, err := kafka.NewProducer([]string{kafkatest.Broker(t)}, kafka.TopicOrdersCreated)
	if err != nil {
		t.Fatalf("NewProducer() error: %v", err)
	}
	t.Cleanup(producer.Close)
	return producer
}

func startDispatcher(t *testing.T, db *mongo.Database, producer *kafka.Producer, logger *slog.Logger) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		outbox.NewDispatcher(mongodb.NewOutboxStore(db), producer, logger).Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func status(t *testing.T, db *mongo.Database, orderID string) order.Status {
	t.Helper()
	var doc struct {
		Status order.Status `bson:"status"`
	}
	if err := db.Collection("orders").FindOne(t.Context(), bson.D{{Key: "order_id", Value: orderID}}).Decode(&doc); err != nil {
		t.Fatalf("find order: %v", err)
	}
	return doc.Status
}

func env(t *testing.T, db *mongo.Database) func(string) string {
	t.Helper()
	values := map[string]string{
		"MONGO_URI": mongotest.URI(t), "MONGO_DATABASE": db.Name(), "KAFKA_BROKERS": kafkatest.Broker(t),
	}
	return func(key string) string { return values[key] }
}
