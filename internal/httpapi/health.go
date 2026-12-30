package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"time"
)

const readyTimeout = 2 * time.Second

type healthResponse struct {
	Status string `json:"status"`
}

// handleLive informa apenas que o processo está vivo. Não verifica dependências:
// reiniciar a API não resolveria, por exemplo, uma queda do banco.
func handleLive(logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, r, logger, http.StatusOK, healthResponse{Status: "ok"})
	}
}

// handleReady informa se a API consegue atender pedidos, o que depende do banco.
func handleReady(check func(context.Context) error, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
		defer cancel()
		if err := check(ctx); err != nil {
			logger.WarnContext(r.Context(), "not ready", "error", err)
			writeJSON(w, r, logger, http.StatusServiceUnavailable, healthResponse{Status: "unavailable"})
			return
		}
		writeJSON(w, r, logger, http.StatusOK, healthResponse{Status: "ok"})
	}
}
