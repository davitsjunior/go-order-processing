//go:build integration

package main

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"syscall"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/davitsjunior/go-order-processing/internal/migrations"
	"github.com/davitsjunior/go-order-processing/internal/mongotest"
)

func TestRunCreatesOrderAndStopsOnSIGTERM(t *testing.T) {
	db := newMigratedDatabase(t)
	addr := freeAddr(t)
	result := make(chan error, 1)
	go func() { result <- run(t.Context(), env(t, addr, db), io.Discard) }()
	waitUntilListening(t, addr)

	if status := request(t, http.MethodGet, "http://"+addr+"/health/ready", ""); status != http.StatusOK {
		t.Errorf("ready status = %d, want %d", status, http.StatusOK)
	}
	if status := request(t, http.MethodPost, "http://"+addr+"/orders", `{"product":"Teclado","quantity":2}`); status != http.StatusCreated {
		t.Errorf("create status = %d, want %d", status, http.StatusCreated)
	}
	for _, collection := range []string{"orders", "outbox"} {
		if n, err := db.Collection(collection).CountDocuments(t.Context(), bson.D{}); err != nil || n != 1 {
			t.Errorf("%s: count = %d (err %v), want 1", collection, n, err)
		}
	}

	// O sinal atinge o processo de teste inteiro; por isso este pacote não usa t.Parallel.
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	if err := receive(t, result); err != nil {
		t.Errorf("run() = %v, want nil", err)
	}
}

func TestRunReturnsErrorWhenAddressInUse(t *testing.T) {
	db := newMigratedDatabase(t)
	ln := listen(t)
	defer func() { _ = ln.Close() }()

	err := run(t.Context(), env(t, ln.Addr().String(), db), io.Discard)
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Errorf("run() = %v, want %v", err, syscall.EADDRINUSE)
	}
}

func TestRunRefusesOutdatedDatabase(t *testing.T) {
	err := run(t.Context(), env(t, freeAddr(t), mongotest.NewDatabase(t)), io.Discard)
	if !errors.Is(err, migrations.ErrOutdated) {
		t.Errorf("run() = %v, want %v", err, migrations.ErrOutdated)
	}
}

func newMigratedDatabase(t *testing.T) *mongo.Database {
	t.Helper()
	db := mongotest.NewDatabase(t)
	runner, err := migrations.NewRunner(db, migrations.All(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewRunner() error: %v", err)
	}
	if err := runner.Up(t.Context()); err != nil {
		t.Fatalf("Up() error: %v", err)
	}
	return db
}

// O cliente padrão pode abrir uma conexão e não usá-la. O Shutdown espera até cerca
// de 5 s por conexões assim, o que tornaria o teste de encerramento instável.
var client = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: testTimeout}

func request(t *testing.T, method, url, body string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func env(t *testing.T, addr string, db *mongo.Database) func(string) string {
	t.Helper()
	values := map[string]string{"HTTP_ADDR": addr, "MONGO_URI": mongotest.URI(t), "MONGO_DATABASE": db.Name()}
	return func(key string) string { return values[key] }
}
