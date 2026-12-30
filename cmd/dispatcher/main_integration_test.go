//go:build integration

package main

import (
	"errors"
	"io"
	"log/slog"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/davitsjunior/go-order-processing/internal/kafka"
	"github.com/davitsjunior/go-order-processing/internal/kafkatest"
	"github.com/davitsjunior/go-order-processing/internal/migrations"
	"github.com/davitsjunior/go-order-processing/internal/mongodb"
	"github.com/davitsjunior/go-order-processing/internal/mongotest"
	"github.com/davitsjunior/go-order-processing/internal/order"
)

func TestRunPublishesOrderAndStopsOnSIGTERM(t *testing.T) {
	db := mongotest.NewDatabase(t)
	runner, err := migrations.NewRunner(db, migrations.All(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewRunner() error: %v", err)
	}
	if err := runner.Up(t.Context()); err != nil {
		t.Fatalf("Up() error: %v", err)
	}
	kafkatest.CreateTopic(t, kafkatest.Broker(t), kafka.TopicOrdersCreated, nil)

	result := make(chan error, 1)
	go func() { result <- run(t.Context(), env(t, db), io.Discard) }()
	o, err := order.NewService(mongodb.NewOrderStore(db)).Create(t.Context(), "Teclado", 2)
	if err != nil {
		t.Fatalf("Create() error: %v", err)
	}

	message := kafkatest.Consume(t, kafka.TopicOrdersCreated, 1)[0]
	if string(message.Key) != o.ID {
		t.Errorf("key = %q, want %q", message.Key, o.ID)
	}
	for _, part := range []string{`"order_id":"` + o.ID + `"`, `"status":"PROCESSANDO"`} {
		if !strings.Contains(string(message.Value), part) {
			t.Errorf("message %s does not contain %s", message.Value, part)
		}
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
}

func TestRunRefusesOutdatedDatabase(t *testing.T) {
	if err := run(t.Context(), env(t, mongotest.NewDatabase(t)), io.Discard); !errors.Is(err, migrations.ErrOutdated) {
		t.Errorf("run() = %v, want %v", err, migrations.ErrOutdated)
	}
}

func env(t *testing.T, db *mongo.Database) func(string) string {
	t.Helper()
	values := map[string]string{
		"MONGO_URI": mongotest.URI(t), "MONGO_DATABASE": db.Name(), "KAFKA_BROKERS": kafkatest.Broker(t),
	}
	return func(key string) string { return values[key] }
}
