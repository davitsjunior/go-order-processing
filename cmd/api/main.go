// Command api expõe a API HTTP de pedidos.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/davitsjunior/go-order-processing/internal/auth"
	"github.com/davitsjunior/go-order-processing/internal/config"
	"github.com/davitsjunior/go-order-processing/internal/httpapi"
	"github.com/davitsjunior/go-order-processing/internal/migrations"
	"github.com/davitsjunior/go-order-processing/internal/mongodb"
	"github.com/davitsjunior/go-order-processing/internal/order"
)

// Última migration de que esta versão da API depende.
const requiredMigration = 2

// Prazo das operações do MongoDB que não têm um próprio, como confirmar ou abortar
// uma transação. Somado ao prazo de criar um pedido, cabe nos 8 s do encerramento.
const mongoTimeout = 3 * time.Second

func main() {
	// os.Exit não executa defers; por isso toda a lógica fica em run.
	if err := run(context.Background(), os.Getenv, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "api: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, getenv func(string) string, logOutput io.Writer) (err error) {
	cfg, err := config.Load(getenv)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := slog.New(slog.NewJSONHandler(logOutput, &slog.HandlerOptions{Level: cfg.LogLevel})).
		With("service", "api")

	// O contexto é cancelado quando o processo recebe SIGINT (Ctrl+C) ou SIGTERM (Docker).
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// Após o primeiro sinal, devolve o comportamento padrão: um segundo encerra na hora.
	context.AfterFunc(ctx, stop)

	client, err := mongodb.Connect(ctx, cfg.MongoURI, options.Client().SetTimeout(mongoTimeout))
	if err != nil {
		return err
	}
	// Executa depois de serve: as requisições em andamento ainda usam o banco.
	defer func() { err = errors.Join(err, mongodb.Disconnect(ctx, client)) }()

	db := client.Database(cfg.MongoDatabase)
	if err := migrations.CheckApplied(ctx, db, requiredMigration); err != nil {
		return err
	}

	srv := httpapi.NewServer(cfg.HTTPAddr, httpapi.Dependencies{
		Orders: order.NewService(mongodb.NewOrderStore(db)),
		Tokens: auth.NewVerifier(cfg.Auth),
		Ready:  func(ctx context.Context) error { return mongodb.Ping(ctx, client) },
		Logger: logger,
	})
	return serve(ctx, srv, cfg.ShutdownTimeout, logger)
}

// serve mantém srv no ar até ctx ser cancelado e então espera, por no máximo
// shutdownTimeout, as requisições em andamento terminarem.
func serve(ctx context.Context, srv *http.Server, shutdownTimeout time.Duration, logger *slog.Logger) error {
	// ListenAndServe bloqueia, então roda em outra goroutine. O buffer de 1 permite
	// que ela termine mesmo que ninguém mais esteja lendo o canal.
	serverErr := make(chan error, 1)
	go func() {
		logger.Info("starting http server", "addr", srv.Addr)
		serverErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}

	logger.Info("shutting down", "timeout", shutdownTimeout.String())

	// ctx já está cancelado; o encerramento precisa de um contexto novo, com prazo próprio.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("graceful shutdown: %w", err)
	}

	// Após Shutdown, ErrServerClosed é o resultado esperado, não uma falha.
	if err := <-serverErr; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http server: %w", err)
	}

	logger.Info("shutdown complete")
	return nil
}
