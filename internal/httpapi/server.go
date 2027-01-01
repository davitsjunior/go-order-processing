// Package httpapi contém o servidor HTTP, as rotas e os handlers da API.
package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"time"
)

// Sem estes limites, um cliente lento poderia manter conexões presas indefinidamente.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 15 * time.Second
	idleTimeout       = 60 * time.Second
)

// Dependencies reúne o que as rotas utilizam.
type Dependencies struct {
	Orders OrderCreator
	Tokens TokenVerifier
	Ready  func(context.Context) error // retorna erro se a API não puder atender
	Logger *slog.Logger
}

// NewServer cria o servidor HTTP com rotas e timeouts, sem iniciá-lo.
func NewServer(addr string, deps Dependencies) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           newRouter(deps),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          slog.NewLogLogger(deps.Logger.Handler(), slog.LevelError),
	}
}

func newRouter(deps Dependencies) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /health/live", handleLive(deps.Logger))
	mux.Handle("GET /health/ready", handleReady(deps.Ready, deps.Logger))
	mux.Handle("POST /orders", requireUser(deps.Tokens, handleCreateOrder(deps.Orders, createOrderTimeout, deps.Logger), deps.Logger))
	return mux
}
