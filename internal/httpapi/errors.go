package httpapi

import (
	"encoding/json"
	"log/slog"
	"net/http"
)

// errorResponse é o formato único dos erros da API. Code é estável, para ser lido
// por programas; Message é para pessoas.
type errorResponse struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string       `json:"code"`
	Message string       `json:"message"`
	Fields  []fieldError `json:"fields,omitempty"`
}

type fieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, status int, detail errorDetail) {
	writeJSON(w, r, logger, status, errorResponse{Error: detail})
}

func writeUnavailable(w http.ResponseWriter, r *http.Request, logger *slog.Logger) {
	writeError(w, r, logger, http.StatusServiceUnavailable,
		errorDetail{Code: "unavailable", Message: "service is temporarily unavailable"})
}

func writeJSON(w http.ResponseWriter, r *http.Request, logger *slog.Logger, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		logger.ErrorContext(r.Context(), "write response", "error", err)
	}
}
