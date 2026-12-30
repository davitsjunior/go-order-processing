package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/davitsjunior/go-order-processing/internal/order"
)

const (
	maxBodyBytes = 16 << 10 // 16 KiB
	// Menor que writeTimeout, para que ainda haja tempo de responder com o erro.
	createOrderTimeout = 5 * time.Second
)

// OrderCreator registra pedidos. Em produção, é o order.Service.
type OrderCreator interface {
	Create(ctx context.Context, product string, quantity int) (order.Order, error)
}

type createOrderRequest struct {
	Product  string `json:"product"`
	Quantity int    `json:"quantity"`
}

type createOrderResponse struct {
	OrderID string `json:"order_id"`
}

func handleCreateOrder(orders OrderCreator, timeout time.Duration, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req createOrderRequest
		if err := decodeJSON(w, r, &req); err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				writeError(w, r, logger, http.StatusRequestEntityTooLarge,
					errorDetail{Code: "body_too_large", Message: "request body is too large"})
				return
			}
			writeError(w, r, logger, http.StatusBadRequest, errorDetail{
				Code:    "invalid_json",
				Message: "body must be a JSON object with only product (string) and quantity (integer)",
			})
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		o, err := orders.Create(ctx, req.Product, req.Quantity)
		if err != nil {
			writeCreateOrderError(w, r, logger, err)
			return
		}

		logger.InfoContext(r.Context(), "order created", "order_id", o.ID)
		writeJSON(w, r, logger, http.StatusCreated, createOrderResponse{OrderID: o.ID})
	}
}

func writeCreateOrderError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error) {
	var validationErr *order.ValidationError
	if errors.As(err, &validationErr) {
		fields := make([]fieldError, len(validationErr.Fields))
		for i, f := range validationErr.Fields {
			fields[i] = fieldError{Field: f.Field, Message: f.Message}
		}
		writeError(w, r, logger, http.StatusUnprocessableEntity,
			errorDetail{Code: "validation_failed", Message: "order is invalid", Fields: fields})
		return
	}

	// A causa fica só no log: poderia expor detalhes internos ao cliente.
	logger.ErrorContext(r.Context(), "create order", "error", err)
	if errors.Is(err, context.DeadlineExceeded) {
		writeError(w, r, logger, http.StatusServiceUnavailable,
			errorDetail{Code: "unavailable", Message: "service is temporarily unavailable"})
		return
	}
	writeError(w, r, logger, http.StatusInternalServerError,
		errorDetail{Code: "internal_error", Message: "internal server error"})
}

// decodeJSON lê exatamente um objeto JSON, sem campos desconhecidos.
func decodeJSON(w http.ResponseWriter, r *http.Request, target any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	// Decode para ao fim do primeiro valor; o que vier depois também é inválido.
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.Join(errors.New("unexpected data after JSON object"), err)
	}
	return nil
}
