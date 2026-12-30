// Package httpapi contém o servidor HTTP, as rotas e os handlers da API.
package httpapi

import (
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

// NewServer cria o servidor HTTP com rotas e timeouts, sem iniciá-lo.
func NewServer(addr string, logger *slog.Logger) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           newRouter(logger),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelError),
	}
}

func newRouter(logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /health/live", handleLive(logger))
	return mux
}
