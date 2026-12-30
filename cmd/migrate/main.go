// Command migrate aplica e consulta as migrations do MongoDB.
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
	"text/tabwriter"
	"time"

	"github.com/davitsjunior/go-order-processing/internal/config"
	"github.com/davitsjunior/go-order-processing/internal/migrations"
	"github.com/davitsjunior/go-order-processing/internal/mongodb"
)

var errUsage = errors.New("usage: migrate <up|status>")

func main() {
	if err := run(context.Background(), os.Args[1:], os.Getenv, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "migrate: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string, out io.Writer) (err error) {
	if len(args) != 1 || (args[0] != "up" && args[0] != "status") {
		return errUsage
	}
	cfg, err := config.LoadMigrate(getenv)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: cfg.LogLevel})).
		With("service", "migrate")

	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	client, err := mongodb.Connect(ctx, cfg.MongoURI)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, mongodb.Disconnect(ctx, client)) }()

	runner, err := migrations.NewRunner(client.Database(cfg.MongoDatabase), migrations.All(), logger)
	if err != nil {
		return err
	}

	if args[0] == "up" {
		return runner.Up(ctx)
	}
	entries, err := runner.Status(ctx)
	if err != nil {
		return err
	}
	return printStatus(out, entries)
}

func printStatus(out io.Writer, entries []migrations.Entry) error {
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "VERSION\tNAME\tSTATUS\tATTEMPTS\tFINISHED AT\tNOTES")
	for _, e := range entries {
		finished := "-"
		if !e.FinishedAt.IsZero() {
			finished = e.FinishedAt.UTC().Format(time.RFC3339)
		}
		notes := e.Error
		if e.Unknown {
			notes = "unknown to this binary"
		}
		_, _ = fmt.Fprintf(w, "%04d\t%s\t%s\t%d\t%s\t%s\n", e.Version, e.Name, e.Status, e.Attempts, finished, notes)
	}
	// tabwriter acumula tudo e só escreve aqui; os erros de escrita aparecem no Flush.
	return w.Flush()
}
