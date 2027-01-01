package httpapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/davitsjunior/go-order-processing/internal/order"
)

type createFunc func(ctx context.Context, product string, quantity int) (order.Order, error)

func (f createFunc) Create(ctx context.Context, product string, quantity int) (order.Order, error) {
	return f(ctx, product, quantity)
}

func postOrder(t *testing.T, body string, create createFunc) *httptest.ResponseRecorder {
	t.Helper()
	return doRequest(t, http.MethodPost, "/orders", body, Dependencies{Orders: create})
}

func assertResponse(t *testing.T, rec *httptest.ResponseRecorder, status int, body string) {
	t.Helper()
	if rec.Code != status {
		t.Errorf("status = %d, want %d", rec.Code, status)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != body {
		t.Errorf("body = %s, want %s", got, body)
	}
}

func TestCreateOrder(t *testing.T) {
	rec := postOrder(t, `{"product":"Teclado","quantity":2}`,
		func(ctx context.Context, product string, quantity int) (order.Order, error) {
			if product != "Teclado" || quantity != 2 {
				t.Errorf("Create(%q, %d), want Teclado and 2", product, quantity)
			}
			if _, ok := ctx.Deadline(); !ok {
				t.Error("context has no deadline")
			}
			return order.Order{ID: "abc"}, nil
		})

	assertResponse(t, rec, http.StatusCreated, `{"order_id":"abc"}`)
}

func TestCreateOrderRejectsInvalidBody(t *testing.T) {
	const (
		invalidJSON = `{"error":{"code":"invalid_json","message":"body must be a JSON object with only product (string) and quantity (integer)"}}`
		tooLarge    = `{"error":{"code":"body_too_large","message":"request body is too large"}}`
	)
	valid := `{"product":"A","quantity":1}`
	tests := map[string]struct {
		body   string
		status int
		want   string
	}{
		"empty":               {"", 400, invalidJSON},
		"malformed":           {`{"product":`, 400, invalidJSON},
		"array":               {`[]`, 400, invalidJSON},
		"quantity as string":  {`{"product":"A","quantity":"1"}`, 400, invalidJSON},
		"fractional quantity": {`{"product":"A","quantity":1.5}`, 400, invalidJSON},
		"unknown field":       {`{"product":"A","quantity":1,"user_id":"x"}`, 400, invalidJSON},
		"two objects":         {valid + valid, 400, invalidJSON},
		"trailing garbage":    {valid + "x", 400, invalidJSON},
		"large value":         {`{"product":"` + strings.Repeat("a", maxBodyBytes) + `","quantity":1}`, 413, tooLarge},
		"large trailing data": {valid + strings.Repeat(" ", maxBodyBytes), 413, tooLarge},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rec := postOrder(t, tt.body, func(context.Context, string, int) (order.Order, error) {
				t.Error("Create() called for an invalid body")
				return order.Order{}, nil
			})
			assertResponse(t, rec, tt.status, tt.want)
		})
	}
}

// Usa o domínio real para garantir que os erros dele chegam ao cliente.
func TestCreateOrderReportsInvalidFields(t *testing.T) {
	rec := postOrder(t, `{}`, func(_ context.Context, product string, quantity int) (order.Order, error) {
		return order.New(product, quantity, time.Now())
	})

	assertResponse(t, rec, http.StatusUnprocessableEntity,
		`{"error":{"code":"validation_failed","message":"order is invalid","fields":[`+
			`{"field":"product","message":"is required"},`+
			`{"field":"quantity","message":"must be between 1 and 10000"}]}}`)
}

func TestCreateOrderFailures(t *testing.T) {
	tests := map[string]struct {
		err    error
		status int
		want   string
	}{
		"timeout": {
			fmt.Errorf("secret: %w", context.DeadlineExceeded), http.StatusServiceUnavailable,
			`{"error":{"code":"unavailable","message":"service is temporarily unavailable"}}`,
		},
		"unexpected": {
			errors.New("secret"), http.StatusInternalServerError,
			`{"error":{"code":"internal_error","message":"internal server error"}}`,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var log strings.Builder
			rec := doRequest(t, http.MethodPost, "/orders", `{"product":"A","quantity":1}`, Dependencies{
				Logger: slog.New(slog.NewJSONHandler(&log, nil)),
				Orders: createFunc(func(context.Context, string, int) (order.Order, error) {
					return order.Order{}, tt.err
				}),
			})

			assertResponse(t, rec, tt.status, tt.want)
			if !strings.Contains(log.String(), "secret") {
				t.Errorf("log does not contain the cause: %s", log.String())
			}
		})
	}
}

func TestCreateOrderCancelsSlowOperation(t *testing.T) {
	slow := createFunc(func(ctx context.Context, _ string, _ int) (order.Order, error) {
		<-ctx.Done()
		return order.Order{}, ctx.Err()
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/orders", strings.NewReader(`{"product":"A","quantity":1}`))

	handleCreateOrder(slow, 10*time.Millisecond, slog.New(slog.DiscardHandler))(rec, req, "user-1")

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
}
