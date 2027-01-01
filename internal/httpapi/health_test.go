package httpapi

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func doRequest(t *testing.T, method, path, body string, deps Dependencies) *httptest.ResponseRecorder {
	t.Helper()
	// Por padrão, todo token é aceito; auth_test.go trata dos demais casos.
	deps.Tokens = verifyFunc(func(context.Context, string) (string, error) { return "user-1", nil })
	deps.Logger = cmp.Or(deps.Logger, slog.New(slog.DiscardHandler))
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	if strings.HasPrefix(path, "/orders") {
		req.Header.Set("Authorization", "Bearer token")
	}
	NewServer(":0", deps).Handler.ServeHTTP(rec, req)
	return rec
}

func TestLive(t *testing.T) {
	// Sem Ready: o liveness não pode depender dele.
	rec := doRequest(t, http.MethodGet, "/health/live", "", Dependencies{})

	assertResponse(t, rec, http.StatusOK, `{"status":"ok"}`)
}

func TestLiveRejectsOtherMethods(t *testing.T) {
	rec := doRequest(t, http.MethodPost, "/health/live", "", Dependencies{})

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestReady(t *testing.T) {
	tests := map[string]struct {
		err    error
		status int
		body   string
	}{
		"available":   {nil, http.StatusOK, `{"status":"ok"}`},
		"unavailable": {errors.New("secret"), http.StatusServiceUnavailable, `{"status":"unavailable"}`},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			rec := doRequest(t, http.MethodGet, "/health/ready", "", Dependencies{Ready: func(ctx context.Context) error {
				if _, ok := ctx.Deadline(); !ok {
					t.Error("context has no deadline")
				}
				return tt.err
			}})
			assertResponse(t, rec, tt.status, tt.body)
		})
	}
}
