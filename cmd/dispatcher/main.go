// Command dispatcher publica no Kafka os eventos gravados junto com os pedidos.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/davitsjunior/go-order-processing/internal/config"
	"github.com/davitsjunior/go-order-processing/internal/kafka"
	"github.com/davitsjunior/go-order-processing/internal/migrations"
	"github.com/davitsjunior/go-order-processing/internal/mongodb"
	"github.com/davitsjunior/go-order-processing/internal/outbox"
)

// Última migration de que esta versão do Dispatcher depende.
const requiredMigration = 3

// Prazo das operações do MongoDB que não têm um próprio.
const mongoTimeout = 3 * time.Second

func main() {
	if err := run(context.Background(), os.Getenv, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "dispatcher: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, getenv func(string) string, logOutput io.Writer) (err error) {
	cfg, err := config.LoadBackground(getenv)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(logOutput, &slog.HandlerOptions{Level: cfg.LogLevel})).
		With("service", "dispatcher")

	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// Após o primeiro sinal, devolve o comportamento padrão: um segundo encerra na hora.
	context.AfterFunc(ctx, stop)

	client, err := mongodb.Connect(ctx, cfg.MongoURI, options.Client().SetTimeout(mongoTimeout))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, mongodb.Disconnect(ctx, client)) }()

	db := client.Database(cfg.MongoDatabase)
	if err := migrations.CheckApplied(ctx, db, requiredMigration); err != nil {
		return err
	}

	producer, err := kafka.NewProducer(cfg.KafkaBrokers, kafka.TopicOrdersCreated)
	if err != nil {
		return err
	}
	defer producer.Close()

	logger.Info("dispatcher started", "topic", kafka.TopicOrdersCreated)
	outbox.NewDispatcher(mongodb.NewOutboxStore(db), producer, logger).Run(ctx)
	logger.Info("shutdown complete")
	return nil
}
