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

// fakeProcessingStore guarda um pedido em memória. Before é chamada antes de cada mudança e pode
// simular uma falha ou outro Worker agindo ao mesmo tempo.
type fakeProcessingStore struct {
	id       string
	status   Status
	attempts int
	failure  Failure
	history  []Status
	before   func(to Status) error
}

func (s *fakeProcessingStore) StartProcessing(_ context.Context, id string) (Claim, error) {
	if s.before != nil {
		if err := s.before(StatusProcessing); err != nil {
			return Claim{}, err
		}
	}
	if id != s.id {
		return Claim{}, ErrNotFound
	}
	if s.status != StatusCreated && s.status != StatusProcessing {
		return Claim{Status: s.status}, nil
	}
	s.attempts++
	s.set(StatusProcessing)
	return Claim{Attempt: s.attempts, Failures: s.failure.Failures, Status: s.status}, nil
}

func (s *fakeProcessingStore) RecordFailure(_ context.Context, _ string, attempt int, f Failure) (bool, error) {
	if s.before != nil {
		if err := s.before(StatusFailed); err != nil {
			return false, err
		}
	}
	if s.status != StatusProcessing || attempt != s.attempts {
		return false, nil
	}
	s.failure = f
	s.set(f.Status)
	return true, nil
}

func (s *fakeProcessingStore) FinishProcessing(_ context.Context, _ string, attempt int) (bool, error) {
	if s.before != nil {
		if err := s.before(StatusProcessed); err != nil {
			return false, err
		}
	}
	if s.status != StatusProcessing || attempt != s.attempts {
		return false, nil
	}
	s.set(StatusProcessed)
	return true, nil
}

func (s *fakeProcessingStore) set(status Status) {
	s.status = status
	s.history = append(s.history, status)
}

const validMessage = `{"event_id":"e","order_id":"o","status":"PROCESSANDO","created_at":"2026-12-30T12:00:00Z"}`

func handle(ctx context.Context, store *fakeProcessingStore, message string) error {
	return NewProcessor(store, slog.New(slog.DiscardHandler)).Handle(ctx, []byte(message))
}

func TestHandle(t *testing.T) {
	tests := []struct {
		name     string
		initial  Status
		attempts int
		history  []Status
		elapsed  time.Duration
	}{
		{"new order", StatusCreated, 0, []Status{StatusProcessing, StatusProcessed}, 2 * time.Second},
		{"interrupted order is resumed", StatusProcessing, 1, []Status{StatusProcessing, StatusProcessed}, 2 * time.Second},
		{"processed order is not repeated", StatusProcessed, 1, nil, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &fakeProcessingStore{id: "o", status: tc.initial, attempts: tc.attempts}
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
			store := &fakeProcessingStore{id: "o", status: StatusCreated}
			if err := handle(t.Context(), store, message); !errors.Is(err, ErrUnprocessable) {
				t.Errorf("Handle() = %v, want %v", err, ErrUnprocessable)
			}
			if store.history != nil {
				t.Errorf("status changes = %v, want none", store.history)
			}
		})
	}
}

var errWork = errors.New("work failed")

// failingProcessor falha nas primeiras n execuções do trabalho.
func failingProcessor(store *fakeProcessingStore, n int) *Processor {
	p := NewProcessor(store, slog.New(slog.DiscardHandler))
	p.work = func(context.Context) error {
		if n > 0 {
			n--
			return errWork
		}
		return nil
	}
	return p
}

func TestHandleFailsOrderAfterThreeFailures(t *testing.T) {
	// 50 tentativas interrompidas por quedas não contam como falhas do pedido.
	store := &fakeProcessingStore{id: "o", status: StatusProcessing, attempts: 50}

	for failures := 1; failures <= 2; failures++ {
		// Um Processor novo a cada vez: a contagem sobrevive ao reinício do Worker.
		err := failingProcessor(store, 1).Handle(t.Context(), []byte(validMessage))
		if !errors.Is(err, errWork) || errors.Is(err, ErrUnprocessable) {
			t.Fatalf("failure %d: Handle() = %v, want a temporary %v", failures, err, errWork)
		}
		if want := (Failure{failures, StatusProcessing, "work failed"}); store.failure != want {
			t.Fatalf("failure = %+v, want %+v", store.failure, want)
		}
	}

	err := failingProcessor(store, 1).Handle(t.Context(), []byte(validMessage))
	if !errors.Is(err, errWork) || !errors.Is(err, ErrUnprocessable) {
		t.Errorf("last failure: Handle() = %v, want a definitive %v", err, errWork)
	}
	if want := (Failure{3, StatusFailed, "work failed"}); store.failure != want {
		t.Errorf("failure = %+v, want %+v", store.failure, want)
	}

	// Se o Worker cair antes da DLQ, a mensagem volta e precisa ser rejeitada de novo.
	store.history = nil
	if err := handle(t.Context(), store, validMessage); !errors.Is(err, ErrUnprocessable) || store.history != nil {
		t.Errorf("redelivery: Handle() = %v with changes %v, want %v and none", err, store.history, ErrUnprocessable)
	}
}

func TestHandleRecoversFromTemporaryFailure(t *testing.T) {
	store := &fakeProcessingStore{id: "o", status: StatusCreated}
	p := failingProcessor(store, 2)
	for range 2 {
		if err := p.Handle(t.Context(), []byte(validMessage)); !errors.Is(err, errWork) {
			t.Fatalf("Handle() = %v, want %v", err, errWork)
		}
	}
	if err := p.Handle(t.Context(), []byte(validMessage)); err != nil || store.status != StatusProcessed {
		t.Errorf("Handle() = %v with status %s, want nil and %s", err, store.status, StatusProcessed)
	}
}

func TestHandleKeepsMessageWhenFailureIsNotRecorded(t *testing.T) {
	errDown := errors.New("database down")
	for name, tc := range map[string]struct {
		before func(*fakeProcessingStore) error
		want   error
	}{
		"database down": {func(*fakeProcessingStore) error { return errDown }, errDown},
		"taken over":    {func(s *fakeProcessingStore) error { s.attempts++; return nil }, errTakenOver},
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeProcessingStore{id: "o", status: StatusCreated, failure: Failure{Failures: 2}}
			store.before = func(to Status) error {
				if to == StatusFailed {
					return tc.before(store)
				}
				return nil
			}
			err := failingProcessor(store, 1).Handle(t.Context(), []byte(validMessage))
			if !errors.Is(err, tc.want) || errors.Is(err, ErrUnprocessable) {
				t.Errorf("Handle() = %v, want a temporary %v", err, tc.want)
			}
			if store.status != StatusProcessing {
				t.Errorf("status = %s, want %s", store.status, StatusProcessing)
			}
		})
	}
}

func TestHandleReturnsTemporaryStoreErrors(t *testing.T) {
	errDown := errors.New("database down")
	for _, step := range []Status{StatusProcessing, StatusProcessed} {
		t.Run(string(step), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := &fakeProcessingStore{id: "o", status: StatusCreated, before: func(to Status) error {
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

// Enquanto este Worker trabalha, outro assume o pedido. A mensagem não pode ser dada como
// concluída antes do pedido, pois o outro ainda pode cair.
func TestHandleKeepsMessageUntilOrderIsConcluded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &fakeProcessingStore{id: "o", status: StatusCreated}
		store.before = func(to Status) error {
			if to == StatusProcessed {
				store.attempts++
			}
			return nil
		}
		err := handle(t.Context(), store, validMessage)
		if !errors.Is(err, errTakenOver) || errors.Is(err, ErrUnprocessable) {
			t.Fatalf("Handle() = %v, want a temporary %v", err, errTakenOver)
		}
		if store.status != StatusProcessing {
			t.Fatalf("status = %s, want it unchanged", store.status)
		}

		store.status = StatusProcessed // o outro Worker termina
		if err := handle(t.Context(), store, validMessage); err != nil {
			t.Errorf("Handle() after conclusion = %v, want nil", err)
		}
	})
}

func TestHandleRespectsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		store := &fakeProcessingStore{id: "o", status: StatusCreated}
		if err := handle(ctx, store, validMessage); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Handle() = %v, want %v", err, context.DeadlineExceeded)
		}
		if store.status != StatusProcessing {
			t.Errorf("status = %s, want %s", store.status, StatusProcessing)
		}
		if store.failure.Failures != 0 {
			t.Errorf("failures = %d, want the deadline not to count", store.failure.Failures)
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
