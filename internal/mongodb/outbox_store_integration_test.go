//go:build integration

package mongodb_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/davitsjunior/go-order-processing/internal/mongodb"
	"github.com/davitsjunior/go-order-processing/internal/outbox"
)

func storeEvents(t *testing.T, db *mongo.Database, n int) {
	t.Helper()
	store := mongodb.NewOrderStore(db)
	for range n {
		o, event := newOrder(t)
		if err := store.Create(t.Context(), o, event); err != nil {
			t.Fatalf("Create() error: %v", err)
		}
	}
}

func mustClaim(t *testing.T, s *mongodb.OutboxStore, now, until time.Time) outbox.Event {
	t.Helper()
	e, found, err := s.Claim(t.Context(), now, until)
	if err != nil || !found {
		t.Fatalf("Claim() = found %t, error %v; want an event", found, err)
	}
	return e
}

func assertNothingToClaim(t *testing.T, s *mongodb.OutboxStore, now time.Time) {
	t.Helper()
	if e, found, err := s.Claim(t.Context(), now, now.Add(time.Minute)); found || err != nil {
		t.Errorf("Claim() = %+v, found %t, error %v; want nothing", e, found, err)
	}
}

func TestClaimReservesUntilLeaseExpires(t *testing.T) {
	db := newMigratedDatabase(t)
	storeEvents(t, db, 1)
	s := mongodb.NewOutboxStore(db)
	now := time.Now()

	first := mustClaim(t, s, now, now.Add(30*time.Second))
	stored := findOnly(t, db, "outbox")
	if first.ID != stored["event_id"] || first.Key != stored["aggregate_id"] || first.Payload != stored["payload"] || first.Attempts != 1 {
		t.Errorf("Claim() = %+v, want attempt 1 of %v", first, stored)
	}
	assertNothingToClaim(t, s, now.Add(29*time.Second))

	// O primeiro Dispatcher caiu: vencida a reserva, outro assume.
	later := now.Add(31 * time.Second)
	second := mustClaim(t, s, later, later.Add(30*time.Second))
	if second.ID != first.ID || second.Attempts != 2 {
		t.Errorf("second Claim() = %+v, want attempt 2 of the same event", second)
	}

	// Se o primeiro voltar, seu resultado antigo não pode afetar o novo dono.
	if err := s.MarkFailed(t.Context(), first, "stale"); err != nil {
		t.Fatalf("MarkFailed() error: %v", err)
	}
	if err := s.Reschedule(t.Context(), first, now, "stale"); err != nil {
		t.Fatalf("Reschedule() error: %v", err)
	}
	if doc := findOnly(t, db, "outbox"); doc["status"] != "PENDENTE" || doc["last_error"] != nil {
		t.Errorf("stale result changed the event: %v", doc)
	}
	assertNothingToClaim(t, s, later.Add(time.Second))
}

func TestReschedule(t *testing.T) {
	db := newMigratedDatabase(t)
	storeEvents(t, db, 1)
	s := mongodb.NewOutboxStore(db)
	now := time.Now()
	next := now.Add(5 * time.Second)

	if err := s.Reschedule(t.Context(), mustClaim(t, s, now, now.Add(time.Minute)), next, "broker down"); err != nil {
		t.Fatalf("Reschedule() error: %v", err)
	}

	if doc := findOnly(t, db, "outbox"); doc["status"] != "PENDENTE" || doc["last_error"] != "broker down" {
		t.Errorf("event = %v, want pending with the reason", doc)
	}
	assertNothingToClaim(t, s, next.Add(-time.Second))
	mustClaim(t, s, next.Add(time.Second), next.Add(time.Minute))
}

func TestMarkFailedKeepsReason(t *testing.T) {
	db := newMigratedDatabase(t)
	storeEvents(t, db, 1)
	s := mongodb.NewOutboxStore(db)
	now := time.Now()

	if err := s.MarkFailed(t.Context(), mustClaim(t, s, now, now), "too large"); err != nil {
		t.Fatalf("MarkFailed() error: %v", err)
	}

	doc := findOnly(t, db, "outbox")
	if doc["status"] != "FALHOU" || doc["last_error"] != "too large" || doc["published_at"] != nil {
		t.Errorf("event = %v, want failed with the reason and without published_at", doc)
	}
	assertNothingToClaim(t, s, now.Add(time.Hour))
}

func TestMarkPublished(t *testing.T) {
	db := newMigratedDatabase(t)
	storeEvents(t, db, 1)
	s := mongodb.NewOutboxStore(db)
	now := time.Now()
	if err := s.Reschedule(t.Context(), mustClaim(t, s, now, now), now, "broker down"); err != nil {
		t.Fatalf("Reschedule() error: %v", err)
	}
	e := mustClaim(t, s, now.Add(time.Second), now.Add(time.Second))

	if err := s.MarkPublished(t.Context(), []string{e.ID}, now); err != nil {
		t.Fatalf("MarkPublished() error: %v", err)
	}

	doc := findOnly(t, db, "outbox")
	if doc["status"] != "PUBLICADO" || doc["published_at"] != bson.NewDateTimeFromTime(now) || doc["last_error"] != nil {
		t.Errorf("event = %v, want published without error", doc)
	}
	assertNothingToClaim(t, s, now.Add(time.Hour))
}

// Sem o índice, cada consulta percorreria todo o histórico.
func TestClaimUsesPendingIndex(t *testing.T) {
	db := newMigratedDatabase(t)
	storeEvents(t, db, 1)
	var plan bson.M
	err := db.RunCommand(t.Context(), bson.D{{Key: "explain", Value: bson.D{
		{Key: "find", Value: "outbox"},
		{Key: "filter", Value: bson.D{
			{Key: "status", Value: "PENDENTE"},
			{Key: "next_attempt_at", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$gt", Value: time.Now()}}}}},
		}},
		{Key: "sort", Value: bson.D{{Key: "next_attempt_at", Value: 1}, {Key: "created_at", Value: 1}}},
	}}}).Decode(&plan)
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	winning := fmt.Sprint(plan["queryPlanner"])
	if !strings.Contains(winning, "ix_outbox_pending") || strings.Contains(winning, "COLLSCAN") || strings.Contains(winning, "SORT") {
		t.Errorf("plan does not rely on the index: %s", winning)
	}
}

type countingPublisher struct {
	mu    sync.Mutex
	count map[string]int
}

func (p *countingPublisher) Publish(_ context.Context, events []outbox.Event) []error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, e := range events {
		p.count[e.ID]++
	}
	return make([]error, len(events))
}

func TestConcurrentDispatchersPublishOnce(t *testing.T) {
	const total = 150
	db := newMigratedDatabase(t)
	storeEvents(t, db, total)
	publisher := &countingPublisher{count: map[string]int{}}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for range 3 {
		d := outbox.NewDispatcher(mongodb.NewOutboxStore(db), publisher, slog.New(slog.DiscardHandler))
		wg.Go(func() { d.Run(ctx) })
	}
	for ctx.Err() == nil {
		n, err := db.Collection("outbox").CountDocuments(ctx, bson.D{{Key: "status", Value: "PUBLICADO"}})
		if err == nil && n == total {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	if len(publisher.count) != total {
		t.Errorf("published %d distinct events, want %d", len(publisher.count), total)
	}
	for id, n := range publisher.count {
		if n != 1 {
			t.Errorf("event %s published %d times", id, n)
		}
	}
}
