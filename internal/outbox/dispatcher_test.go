package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type fakeStore struct {
	mu        sync.Mutex // protege pending, claimErr e published
	pending   []Event
	claimErr  error // retornado quando pending acaba
	onClaim   func()
	published []string
	retried   map[string]time.Duration
	failed    map[string]string
}

func newFakeStore(n int) *fakeStore {
	s := &fakeStore{retried: map[string]time.Duration{}, failed: map[string]string{}}
	for i := range n {
		s.pending = append(s.pending, Event{ID: fmt.Sprint(i + 1), Attempts: 1})
	}
	return s
}

// set troca o conteúdo enquanto o Dispatcher executa.
func (s *fakeStore) set(claimErr error, pending ...Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claimErr, s.pending = claimErr, pending
}

func (s *fakeStore) Claim(_ context.Context, now, until time.Time) (Event, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.onClaim != nil {
		s.onClaim()
	}
	if until.Sub(now) <= batchTimeout {
		return Event{}, false, errors.New("lease must outlast the batch")
	}
	if len(s.pending) == 0 {
		return Event{}, false, s.claimErr
	}
	e := s.pending[0]
	s.pending = s.pending[1:]
	return e, true, nil
}

func (s *fakeStore) MarkPublished(ctx context.Context, ids []string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.published = append(s.published, ids...)
	return ctx.Err()
}

func (s *fakeStore) Reschedule(_ context.Context, e Event, next time.Time, reason string) error {
	if reason == "" {
		return errors.New("missing reason")
	}
	s.retried[e.ID] = time.Until(next)
	return nil
}

func (s *fakeStore) MarkFailed(_ context.Context, e Event, reason string) error {
	s.failed[e.ID] = reason
	return nil
}

type publishFunc func(ctx context.Context, events []Event) []error

func (f publishFunc) Publish(ctx context.Context, events []Event) []error { return f(ctx, events) }

func succeed(_ context.Context, events []Event) []error { return make([]error, len(events)) }

func newTestDispatcher(s Store, p publishFunc) *Dispatcher {
	return NewDispatcher(s, p, slog.New(slog.DiscardHandler))
}

func TestDispatchBatchRecordsEachResult(t *testing.T) {
	store := newFakeStore(3)
	d := newTestDispatcher(store, func(ctx context.Context, _ []Event) []error {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("publish context has no deadline")
		}
		return []error{fmt.Errorf("%w: too large", ErrPermanent), errors.New("broker down"), nil}
	})

	n, err := d.dispatchBatch(t.Context())

	if n != 3 || err != nil {
		t.Fatalf("dispatchBatch() = %d, %v; want 3, nil", n, err)
	}
	if !slices.Equal(store.published, []string{"3"}) {
		t.Errorf("published = %v, want [3]", store.published)
	}
	if len(store.failed) != 1 || !strings.Contains(store.failed["1"], "too large") {
		t.Errorf("failed = %v, want only event 1 with its reason", store.failed)
	}
	if wait := store.retried["2"]; len(store.retried) != 1 || wait <= 0 || wait > minBackoff {
		t.Errorf("retried = %v, want only event 2 within %s", store.retried, minBackoff)
	}
}

func TestDispatchBatchPublishesWhatWasClaimedBeforeError(t *testing.T) {
	errClaim := errors.New("database down")
	store := newFakeStore(2)
	store.claimErr = errClaim

	_, err := newTestDispatcher(store, succeed).dispatchBatch(t.Context())

	if !errors.Is(err, errClaim) {
		t.Errorf("error = %v, want %v", err, errClaim)
	}
	if len(store.published) != 2 {
		t.Errorf("published = %v, want both claimed events", store.published)
	}
}

func TestDispatchBatchSkipsPublisherWithoutEvents(t *testing.T) {
	d := newTestDispatcher(newFakeStore(0), func(context.Context, []Event) []error {
		t.Error("Publish() called without events")
		return nil
	})
	if n, err := d.dispatchBatch(t.Context()); n != 0 || err != nil {
		t.Errorf("dispatchBatch() = %d, %v; want 0, nil", n, err)
	}
}

func TestRunFinishesBatchOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	store := newFakeStore(5)
	d := newTestDispatcher(store, func(ctx context.Context, events []Event) []error {
		cancel() // o encerramento chega durante a publicação
		results := make([]error, len(events))
		for i := range results {
			results[i] = ctx.Err()
		}
		return results
	})
	d.batchSize = 2

	d.Run(ctx)

	if !slices.Equal(store.published, []string{"1", "2"}) {
		t.Errorf("published = %v, want only the current batch", store.published)
	}
}

func TestRunStopsClaimingOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	store := newFakeStore(5)
	store.onClaim = cancel

	newTestDispatcher(store, succeed).Run(ctx)

	if !slices.Equal(store.published, []string{"1"}) {
		t.Errorf("published = %v, want only the event already claimed", store.published)
	}
}

// O synctest usa um relógio simulado: a espera entre ciclos não consome tempo real.
func TestRunPausesOnlyWhenBatchIsNotFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newFakeStore(4)
		d := newTestDispatcher(store, succeed)
		d.batchSize = 2
		ctx, cancel := context.WithCancel(t.Context())
		go d.Run(ctx)

		synctest.Wait() // sem avanço do relógio: os dois lotes cheios saem sem pausa
		if len(store.published) != 4 {
			t.Errorf("published before the pause = %v, want 4 events", store.published)
		}

		store.set(nil, Event{ID: "late", Attempts: 1})
		time.Sleep(defaultInterval)
		synctest.Wait()
		if !slices.Contains(store.published, "late") {
			t.Errorf("published after the pause = %v, want the late event", store.published)
		}
		cancel()
		synctest.Wait()
	})
}

func TestRunContinuesAfterError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newFakeStore(0)
		store.claimErr = errors.New("database down")
		ctx, cancel := context.WithCancel(t.Context())
		go newTestDispatcher(store, succeed).Run(ctx)
		synctest.Wait()

		store.set(nil, Event{ID: "1", Attempts: 1})
		time.Sleep(defaultInterval)
		synctest.Wait()

		if len(store.published) != 1 {
			t.Errorf("published = %v, want the event stored after the failure", store.published)
		}
		cancel()
		synctest.Wait()
	})
}

func TestBackoff(t *testing.T) {
	tests := map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 6: 32 * time.Second,
		7: time.Minute, 1000: time.Minute,
	}
	for attempts, limit := range tests {
		seen := map[time.Duration]bool{}
		for range 100 {
			d := backoff(attempts)
			if d < limit/2 || d > limit {
				t.Fatalf("backoff(%d) = %s, want between %s and %s", attempts, d, limit/2, limit)
			}
			seen[d] = true
		}
		if len(seen) < 2 {
			t.Errorf("backoff(%d) is not random", attempts)
		}
	}
}
