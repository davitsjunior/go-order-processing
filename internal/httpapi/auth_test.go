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

	"github.com/davitsjunior/go-order-processing/internal/auth"
	"github.com/davitsjunior/go-order-processing/internal/order"
)

type verifyFunc func(ctx context.Context, token string) (string, error)

func (f verifyFunc) Verify(ctx context.Context, token string) (string, error) { return f(ctx, token) }

func TestCreateOrderRequiresValidToken(t *testing.T) {
	const (
		unauthorized = `{"error":{"code":"unauthorized","message":"a valid bearer token is required"}}`
		unavailable  = `{"error":{"code":"unavailable","message":"service is temporarily unavailable"}}`
	)
	tests := map[string]struct {
		header    string
		verifyErr error
		status    int
		challenge string
		body      string
	}{
		"missing":          {"", nil, 401, "Bearer", unauthorized},
		"another scheme":   {"Basic secret-token", nil, 401, "Bearer", unauthorized},
		"without token":    {"Bearer ", nil, 401, "Bearer", unauthorized},
		"token only":       {"secret-token", nil, 401, "Bearer", unauthorized},
		"rejected":         {"Bearer secret-token", fmt.Errorf("%w: cause", auth.ErrInvalidToken), 401, `Bearer error="invalid_token"`, unauthorized},
		"keys unavailable": {"Bearer secret-token", errors.New("cause"), 503, "", unavailable},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var log strings.Builder
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/orders", strings.NewReader(`{"product":"A","quantity":1}`))
			req.Header.Set("Authorization", tt.header)

			NewServer(":0", Dependencies{
				Logger: slog.New(slog.NewJSONHandler(&log, nil)),
				Tokens: verifyFunc(func(context.Context, string) (string, error) {
					if tt.verifyErr == nil {
						t.Error("Verify() called without a bearer token")
					}
					return "", tt.verifyErr
				}),
				Orders: createFunc(func(context.Context, string, int) (order.Order, error) {
					t.Error("Create() called without a valid token")
					return order.Order{}, nil
				}),
			}).Handler.ServeHTTP(rec, req)

			assertResponse(t, rec, tt.status, tt.body)
			if got := rec.Header().Get("WWW-Authenticate"); got != tt.challenge {
				t.Errorf("WWW-Authenticate = %q, want %q", got, tt.challenge)
			}
			if tt.verifyErr != nil && !strings.Contains(log.String(), "cause") {
				t.Errorf("log does not contain the cause: %s", log.String())
			}
			if strings.Contains(log.String(), "secret-token") {
				t.Errorf("log exposes the token: %s", log.String())
			}
		})
	}
}

func TestBearerSchemeIsCaseInsensitive(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	req.Header.Set("Authorization", "bearer the-token")
	var got string

	requireUser(verifyFunc(func(ctx context.Context, token string) (string, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("context has no deadline")
		}
		return "user of " + token, nil
	}), func(_ http.ResponseWriter, _ *http.Request, userID string) { got = userID }, slog.New(slog.DiscardHandler))(rec, req)

	if got != "user of the-token" {
		t.Errorf("user = %q, want the one returned by the verifier", got)
	}
}
