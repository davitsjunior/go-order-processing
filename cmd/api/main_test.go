package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"syscall"
	"testing"
	"time"
)

const testTimeout = 5 * time.Second

func TestRunStopsOnSIGTERM(t *testing.T) {
	addr := freeAddr(t)
	result := make(chan error, 1)
	go func() { result <- run(t.Context(), env(addr), io.Discard) }()
	waitUntilListening(t, addr)

	// O sinal atinge o processo de teste inteiro; por isso este arquivo não usa t.Parallel.
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	if err := receive(t, result); err != nil {
		t.Errorf("run() = %v, want nil", err)
	}
}

func TestRunReturnsErrorWhenAddressInUse(t *testing.T) {
	ln := listen(t)
	defer func() { _ = ln.Close() }()

	err := run(t.Context(), env(ln.Addr().String()), io.Discard)
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Errorf("run() = %v, want %v", err, syscall.EADDRINUSE)
	}
}

func TestServeFinishesInFlightRequest(t *testing.T) {
	s := startBlockedServer(t, testTimeout)

	s.shutdown()
	waitUntilRefused(t, s.addr)
	s.release() // só agora o handler pode responder

	if status := receive(t, s.status); status != http.StatusOK {
		t.Errorf("in-flight request status = %d, want %d", status, http.StatusOK)
	}
	if err := receive(t, s.result); err != nil {
		t.Errorf("serve() = %v, want nil", err)
	}
}

func TestServeReturnsErrorWhenShutdownTimesOut(t *testing.T) {
	s := startBlockedServer(t, 50*time.Millisecond)

	s.shutdown() // o handler continua bloqueado além do prazo

	if err := receive(t, s.result); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("serve() = %v, want %v", err, context.DeadlineExceeded)
	}
}

// blockedServer é um servidor com uma requisição em andamento, presa no handler
// até release ser chamada.
type blockedServer struct {
	addr     string
	shutdown context.CancelFunc
	release  context.CancelFunc
	result   chan error // retorno de serve
	status   chan int   // status da requisição em andamento; 0 se ela falhar
}

func startBlockedServer(t *testing.T, shutdownTimeout time.Duration) blockedServer {
	t.Helper()
	ctx, shutdown := context.WithCancel(t.Context())
	blocked, release := context.WithCancel(t.Context())
	t.Cleanup(shutdown)
	t.Cleanup(release)

	s := blockedServer{
		addr:     freeAddr(t),
		shutdown: shutdown,
		release:  release,
		result:   make(chan error, 1),
		status:   make(chan int, 1),
	}
	started := make(chan struct{}, 1)
	srv := &http.Server{
		Addr:              s.addr,
		ReadHeaderTimeout: testTimeout,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			started <- struct{}{}
			<-blocked.Done()
			w.WriteHeader(http.StatusOK)
		}),
	}
	go func() { s.result <- serve(ctx, srv, shutdownTimeout, slog.New(slog.DiscardHandler)) }()
	waitUntilListening(t, s.addr)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+s.addr, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			s.status <- 0
			return
		}
		_ = resp.Body.Close()
		s.status <- resp.StatusCode
	}()
	receive(t, started) // garante que o handler já está executando
	return s
}

// receive lê um valor do canal ou falha o teste se ele demorar demais.
func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting for value")
		panic("unreachable")
	}
}

func waitUntilListening(t *testing.T, addr string) {
	t.Helper()
	waitForDial(t, addr, func(err error) bool { return err == nil })
}

func waitUntilRefused(t *testing.T, addr string) {
	t.Helper()
	waitForDial(t, addr, func(err error) bool { return errors.Is(err, syscall.ECONNREFUSED) })
}

func waitForDial(t *testing.T, addr string, done func(error) bool) {
	t.Helper()
	dialer := net.Dialer{Timeout: time.Second}
	for deadline := time.Now().Add(testTimeout); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		conn, err := dialer.DialContext(t.Context(), "tcp", addr)
		if err == nil {
			_ = conn.Close()
		}
		if done(err) {
			return
		}
	}
	t.Fatalf("%s did not reach the expected state", addr)
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln := listen(t)
	defer func() { _ = ln.Close() }()
	return ln.Addr().String()
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return ln
}

func env(addr string) func(string) string {
	return func(key string) string {
		if key == "HTTP_ADDR" {
			return addr
		}
		return ""
	}
}
