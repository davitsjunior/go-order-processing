package httpapi

import (
	"encoding/json"
	"log/slog"
	"net/http"
)

type healthResponse struct {
	Status string `json:"status"`
}

// handleLive informa apenas que o processo está vivo. Não verifica dependências:
// reiniciar a API não resolveria, por exemplo, uma queda do banco.
func handleLive(logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(healthResponse{Status: "ok"}); err != nil {
			logger.ErrorContext(r.Context(), "write health response", "error", err)
		}
	}
}
