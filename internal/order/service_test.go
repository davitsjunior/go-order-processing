package order

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

type fakeStore struct {
	err   error
	calls int
	order Order
	event CreatedEvent
}

func (f *fakeStore) Create(_ context.Context, o Order, event CreatedEvent) error {
	f.calls++
	f.order, f.event = o, event
	return f.err
}

func TestServiceCreate(t *testing.T) {
	store := &fakeStore{}
	s := NewService(store)
	s.now = func() time.Time { return time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC) }

	o, err := s.Create(t.Context(), "Teclado", 2)
	if err != nil {
		t.Fatalf("Create() error: %v", err)
	}

	if store.calls != 1 || store.order != o {
		t.Errorf("stored %+v in %d call(s), want %+v in 1", store.order, store.calls, o)
	}
	if o.Status != StatusCreated {
		t.Errorf("status = %q, want %q", o.Status, StatusCreated)
	}
	if store.event.EventID == "" || store.event.EventID == o.ID {
		t.Errorf("event ID = %q, want its own ID", store.event.EventID)
	}
	want := CreatedEvent{EventID: store.event.EventID, OrderID: o.ID, Status: StatusProcessing, CreatedAt: o.CreatedAt}
	if store.event != want {
		t.Errorf("event = %+v, want %+v", store.event, want)
	}
}

func TestServiceCreateDoesNotStoreInvalidOrder(t *testing.T) {
	store := &fakeStore{}

	_, err := NewService(store).Create(t.Context(), "", 0)

	var validationErr *ValidationError
	if !errors.As(err, &validationErr) {
		t.Errorf("error = %v, want *ValidationError", err)
	}
	if store.calls != 0 {
		t.Errorf("store called %d time(s), want 0", store.calls)
	}
}

func TestServiceCreateReturnsStoreError(t *testing.T) {
	errStore := errors.New("store failed")

	o, err := NewService(&fakeStore{err: errStore}).Create(t.Context(), "Teclado", 1)

	if !errors.Is(err, errStore) {
		t.Errorf("error = %v, want %v", err, errStore)
	}
	if o != (Order{}) {
		t.Errorf("order = %+v, want zero value", o)
	}
}

// O formato é um contrato com o Worker: mudá-lo exige uma decisão explícita.
func TestCreatedEventJSON(t *testing.T) {
	got, err := json.Marshal(CreatedEvent{
		EventID: "e1", OrderID: "o1", Status: StatusProcessing,
		CreatedAt: time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"event_id":"e1","order_id":"o1","status":"PROCESSANDO","created_at":"2026-12-30T12:00:00Z"}`
	if string(got) != want {
		t.Errorf("JSON = %s, want %s", got, want)
	}
}
