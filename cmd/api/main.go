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

	"github.com/davitsjunior/go-order-processing/internal/config"
	"github.com/davitsjunior/go-order-processing/internal/httpapi"
)

func main() {
	// os.Exit não executa defers; por isso toda a lógica fica em run.
	if err := run(context.Background(), os.Getenv, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "api: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, getenv func(string) string, logOutput io.Writer) error {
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

	return serve(ctx, httpapi.NewServer(cfg.HTTPAddr, logger), cfg.ShutdownTimeout, logger)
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
