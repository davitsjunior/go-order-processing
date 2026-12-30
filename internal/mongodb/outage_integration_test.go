//go:build integration

package mongodb_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/davitsjunior/go-order-processing/internal/mongodb"
	"github.com/davitsjunior/go-order-processing/internal/mongotest"
)

// proxy fica entre o cliente e o MongoDB. Derrubá-lo simula a queda do banco sem
// afetar o contêiner, compartilhado com os outros testes.
type proxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	down   bool
	conns  []net.Conn
}

func startProxy(t *testing.T, target string) *proxy {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &proxy{ln: ln, target: target}
	t.Cleanup(p.stop)
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			go p.forward(client)
		}
	}()
	return p
}

func (p *proxy) forward(client net.Conn) {
	server, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", p.target)
	if err != nil {
		_ = client.Close()
		return
	}
	p.mu.Lock()
	p.conns = append(p.conns, client, server)
	if p.down {
		p.closeConns()
	}
	p.mu.Unlock()
	go func() { _, _ = io.Copy(server, client) }()
	_, _ = io.Copy(client, server)
}

func (p *proxy) stop() {
	_ = p.ln.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	p.closeConns()
}

func (p *proxy) closeConns() {
	for _, c := range p.conns {
		_ = c.Close()
	}
}

func TestCreateGivesUpWhenDatabaseGoesDown(t *testing.T) {
	const timeout = 500 * time.Millisecond

	// Comando durante o qual o banco cai.
	for _, command := range []string{"insert", "commitTransaction"} {
		t.Run(command, func(t *testing.T) {
			db := newMigratedDatabase(t)
			uri, err := url.Parse(mongotest.URI(t))
			if err != nil {
				t.Fatalf("parse URI: %v", err)
			}
			p := startProxy(t, uri.Host)
			uri.Host = p.ln.Addr().String()

			client, err := mongodb.Connect(t.Context(), uri.String(), options.Client().
				SetTimeout(timeout).
				SetMonitor(&event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
					if e.CommandName == command {
						p.stop()
					}
				}}))
			if err != nil {
				t.Fatalf("Connect() error: %v", err)
			}
			t.Cleanup(func() { _ = mongodb.Disconnect(context.Background(), client) })

			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			o, created := newOrder(t)
			result := make(chan error, 1)
			go func() { result <- mongodb.NewOrderStore(client.Database(db.Name())).Create(ctx, o, created) }()

			select {
			case err := <-result:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Create() error = %v, want %v", err, context.DeadlineExceeded)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Create() ignored its deadline")
			}
		})
	}
}

// Uma gravação que ignorasse o contexto da transação ficaria no banco mesmo se a
// transação fosse desfeita.
func TestCreateWritesInsideTransaction(t *testing.T) {
	db := newMigratedDatabase(t)
	var transactional []bool // só acessado durante Create, que é síncrono
	client, err := mongodb.Connect(t.Context(), mongotest.URI(t), options.Client().
		SetMonitor(&event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
			if e.CommandName == "insert" {
				_, lookupErr := e.Command.LookupErr("txnNumber")
				_, autocommitErr := e.Command.LookupErr("autocommit")
				transactional = append(transactional, lookupErr == nil && autocommitErr == nil)
			}
		}}))
	if err != nil {
		t.Fatalf("Connect() error: %v", err)
	}
	t.Cleanup(func() { _ = mongodb.Disconnect(context.Background(), client) })

	o, created := newOrder(t)
	if err := mongodb.NewOrderStore(client.Database(db.Name())).Create(t.Context(), o, created); err != nil {
		t.Fatalf("Create() error: %v", err)
	}

	if len(transactional) != 2 || !transactional[0] || !transactional[1] {
		t.Errorf("inserts inside a transaction = %v, want two true", transactional)
	}
}
