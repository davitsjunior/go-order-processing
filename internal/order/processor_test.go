package order

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// fakeStatusStore guarda um pedido em memória. Before é chamada antes de cada mudança e
// pode simular uma falha ou outro Worker agindo ao mesmo tempo.
type fakeStatusStore struct {
	id      string
	status  Status
	history []Status
	before  func(to Status) error
}

func (s *fakeStatusStore) UpdateStatus(_ context.Context, id string, to Status, from ...Status) (bool, error) {
	if s.before != nil {
		if err := s.before(to); err != nil {
			return false, err
		}
	}
	if id != s.id {
		return false, ErrNotFound
	}
	if !slices.Contains(from, s.status) {
		return false, nil
	}
	s.status = to
	s.history = append(s.history, to)
	return true, nil
}

const validMessage = `{"event_id":"e","order_id":"o","status":"PROCESSANDO","created_at":"2026-12-30T12:00:00Z"}`

func handle(ctx context.Context, store *fakeStatusStore, message string) error {
	return NewProcessor(store, slog.New(slog.DiscardHandler)).Handle(ctx, []byte(message))
}

func TestHandle(t *testing.T) {
	tests := []struct {
		name    string
		initial Status
		history []Status
		elapsed time.Duration
	}{
		{"new order", StatusCreated, []Status{StatusProcessing, StatusProcessed}, 2 * time.Second},
		{"interrupted order is resumed", StatusProcessing, []Status{StatusProcessing, StatusProcessed}, 2 * time.Second},
		{"processed order is not repeated", StatusProcessed, nil, 0},
		{"failed order is not repeated", StatusFailed, nil, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &fakeStatusStore{id: "o", status: tc.initial}
				start := time.Now()
				if err := handle(t.Context(), store, validMessage); err != nil {
					t.Fatalf("Handle() error: %v", err)
				}
				if !slices.Equal(store.history, tc.history) {
					t.Errorf("status changes = %v, want %v", store.history, tc.history)
				}
				if got := time.Since(start); got != tc.elapsed {
					t.Errorf("elapsed = %v, want %v", got, tc.elapsed)
				}
			})
		})
	}
}

func TestHandleRejectsUnprocessableMessages(t *testing.T) {
	for name, message := range map[string]string{
		"invalid JSON":      `{`,
		"wrong type":        `{"order_id":1,"status":"PROCESSANDO"}`,
		"missing order_id":  `{"status":"PROCESSANDO"}`,
		"unexpected status": `{"order_id":"o","status":"PROCESSADO"}`,
		"unknown order":     `{"order_id":"other","status":"PROCESSANDO"}`,
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeStatusStore{id: "o", status: StatusCreated}
			if err := handle(t.Context(), store, message); !errors.Is(err, ErrUnprocessable) {
				t.Errorf("Handle() = %v, want %v", err, ErrUnprocessable)
			}
			if store.history != nil {
				t.Errorf("status changes = %v, want none", store.history)
			}
		})
	}
}

func TestHandleReturnsTemporaryStoreErrors(t *testing.T) {
	errDown := errors.New("database down")
	for _, step := range []Status{StatusProcessing, StatusProcessed} {
		t.Run(string(step), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &fakeStatusStore{id: "o", status: StatusCreated, before: func(to Status) error {
					if to == step {
						return errDown
					}
					return nil
				}}
				err := handle(t.Context(), store, validMessage)
				if !errors.Is(err, errDown) || errors.Is(err, ErrUnprocessable) {
					t.Errorf("Handle() = %v, want a temporary %v", err, errDown)
				}
			})
		})
	}
}

func TestHandleAcceptsConclusionByAnotherWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &fakeStatusStore{id: "o", status: StatusCreated}
		store.before = func(to Status) error {
			if to == StatusProcessed {
				store.status = StatusProcessed // o outro Worker termina primeiro
			}
			return nil
		}
		if err := handle(t.Context(), store, validMessage); err != nil {
			t.Fatalf("Handle() error: %v", err)
		}
		if want := []Status{StatusProcessing}; !slices.Equal(store.history, want) {
			t.Errorf("status changes = %v, want %v", store.history, want)
		}
	})
}

func TestHandleRespectsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		store := &fakeStatusStore{id: "o", status: StatusCreated}
		if err := handle(ctx, store, validMessage); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Handle() = %v, want %v", err, context.DeadlineExceeded)
		}
		if store.status != StatusProcessing {
			t.Errorf("status = %s, want %s", store.status, StatusProcessing)
		}
	})
}

// A mensagem produzida pela API precisa ser aceita pelo Worker.
func TestCreatedEventRoundTrip(t *testing.T) {
	o, err := New("Teclado", 1, time.Now())
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}
	want := newCreatedEvent(o)
	message, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	got, err := decodeCreatedEvent(message)
	if err != nil || got != want {
		t.Errorf("decodeCreatedEvent() = %+v, %v; want %+v", got, err, want)
	}
}
