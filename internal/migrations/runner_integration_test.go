//go:build integration

package migrations

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/davitsjunior/go-order-processing/internal/mongotest"
)

func newRunner(t *testing.T, db *mongo.Database, list ...Migration) *Runner {
	t.Helper()
	r, err := NewRunner(db, list, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewRunner() error: %v", err)
	}
	return r
}

func mustUp(t *testing.T, r *Runner) {
	t.Helper()
	if err := r.Up(t.Context()); err != nil {
		t.Fatalf("Up() error: %v", err)
	}
}

func mustStatus(t *testing.T, r *Runner) []Entry {
	t.Helper()
	entries, err := r.Status(t.Context())
	if err != nil {
		t.Fatalf("Status() error: %v", err)
	}
	return entries
}

func collections(t *testing.T, db *mongo.Database) []string {
	t.Helper()
	names, err := db.ListCollectionNames(t.Context(), bson.D{})
	if err != nil {
		t.Fatalf("list collections: %v", err)
	}
	return names
}

func TestApplicationMigrationsEnforceUniqueOrderID(t *testing.T) {
	db := mongotest.NewDatabase(t)
	mustUp(t, newRunner(t, db, All()...))

	order := bson.D{{Key: "order_id", Value: "same"}}
	if _, err := db.Collection("orders").InsertOne(t.Context(), order); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	if _, err := db.Collection("orders").InsertOne(t.Context(), order); !mongo.IsDuplicateKeyError(err) {
		t.Errorf("second insert error = %v, want duplicate key", err)
	}
}

func TestApplicationMigrationsEnforceUniqueEventID(t *testing.T) {
	db := mongotest.NewDatabase(t)
	mustUp(t, newRunner(t, db, All()...))

	event := bson.D{{Key: "event_id", Value: "same"}}
	if _, err := db.Collection("outbox").InsertOne(t.Context(), event); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	if _, err := db.Collection("outbox").InsertOne(t.Context(), event); !mongo.IsDuplicateKeyError(err) {
		t.Errorf("second insert error = %v, want duplicate key", err)
	}
}

func TestApplicationMigrationsCreateOutboxIndexes(t *testing.T) {
	db := mongotest.NewDatabase(t)
	mustUp(t, newRunner(t, db, All()...))

	cursor, err := db.Collection("outbox").Indexes().List(t.Context())
	if err != nil {
		t.Fatalf("list indexes: %v", err)
	}
	var indexes []struct {
		Name    string `bson:"name"`
		Expire  int    `bson:"expireAfterSeconds"`
		Partial struct {
			Status string `bson:"status"`
		} `bson:"partialFilterExpression"`
	}
	if err := cursor.All(t.Context(), &indexes); err != nil {
		t.Fatalf("read indexes: %v", err)
	}
	found := 0
	for _, index := range indexes {
		switch index.Name {
		case "ix_outbox_pending":
			found++
			if index.Partial.Status != "PENDENTE" {
				t.Errorf("pending index covers status %q", index.Partial.Status)
			}
		case "ttl_outbox_published_at":
			found++
			if want := int((7 * 24 * time.Hour).Seconds()); index.Expire != want {
				t.Errorf("TTL = %d s, want %d", index.Expire, want)
			}
		}
	}
	if found != 2 {
		t.Errorf("indexes = %+v, want pending and TTL", indexes)
	}
}

// Executar Up diretamente ignora o histórico: verifica a migration, não o Runner.
func TestApplicationMigrationsAreIdempotent(t *testing.T) {
	db := mongotest.NewDatabase(t)
	for _, m := range All() {
		for range 2 {
			if err := m.Up(t.Context(), db); err != nil {
				t.Errorf("migration %d: %v", m.Version, err)
			}
		}
	}
}

func TestUpAppliesInOrderOnlyOnce(t *testing.T) {
	db := mongotest.NewDatabase(t)
	var executed []int
	step := func(version int) Migration {
		return Migration{Version: version, Name: "step", Up: func(context.Context, *mongo.Database) error {
			executed = append(executed, version)
			return nil
		}}
	}
	r := newRunner(t, db, step(3), step(1), step(2))

	mustUp(t, r)
	first := mustStatus(t, r)
	mustUp(t, r)

	if want := []int{1, 2, 3}; !slices.Equal(executed, want) {
		t.Errorf("executed = %v, want %v", executed, want)
	}
	if second := mustStatus(t, r); !slices.Equal(first, second) {
		t.Errorf("second Up() changed the history:\n%+v\n%+v", first, second)
	}
	if n, err := db.Collection(lockCollection).CountDocuments(t.Context(), bson.D{}); err != nil || n != 0 {
		t.Errorf("lock documents = %d (err %v), want 0", n, err)
	}
}

func TestUpResumesAfterFailure(t *testing.T) {
	db := mongotest.NewDatabase(t)
	errBroken := errors.New("broken")
	broken := true
	executed := map[int]int{}
	step := func(version int) Migration {
		return Migration{Version: version, Name: "step", Up: func(context.Context, *mongo.Database) error {
			executed[version]++
			if version == 2 && broken {
				return errBroken
			}
			return nil
		}}
	}
	r := newRunner(t, db, step(1), step(2), step(3))

	if err := r.Up(t.Context()); !errors.Is(err, errBroken) {
		t.Fatalf("Up() error = %v, want %v", err, errBroken)
	}
	var got []Status
	for _, e := range mustStatus(t, r) {
		got = append(got, e.Status)
	}
	if want := []Status{StatusApplied, StatusFailed, StatusPending}; !slices.Equal(got, want) {
		t.Fatalf("status after failure = %v, want %v", got, want)
	}

	broken = false
	mustUp(t, r)

	if executed[1] != 1 || executed[2] != 2 || executed[3] != 1 {
		t.Errorf("executions = %v, want 1:1 2:2 3:1", executed)
	}
	if e := mustStatus(t, r)[1]; e.Status != StatusApplied || e.Attempts != 2 || e.Error != "" {
		t.Errorf("retried migration = %+v, want applied on attempt 2 without error", e)
	}
}

// A migration dura mais que o prazo da trava, então o teste também exige a renovação.
func TestConcurrentUpAppliesOnce(t *testing.T) {
	db := mongotest.NewDatabase(t)
	var executions atomic.Int32
	slow := Migration{Version: 1, Name: "slow", Up: func(context.Context, *mongo.Database) error {
		executions.Add(1)
		time.Sleep(1500 * time.Millisecond)
		return nil
	}}

	var wg sync.WaitGroup
	for range 5 {
		r := newRunner(t, db, slow)
		r.lease = 600 * time.Millisecond
		wg.Go(func() {
			if err := r.Up(t.Context()); err != nil {
				t.Errorf("Up() error: %v", err)
			}
		})
	}
	wg.Wait()

	if n := executions.Load(); n != 1 {
		t.Errorf("executions = %d, want 1", n)
	}
}

func TestUpTakesOverAbandonedLock(t *testing.T) {
	db := mongotest.NewDatabase(t)
	// Obtém a trava e nunca renova nem libera, como um processo que caiu.
	if err := newLock(db, 500*time.Millisecond).acquire(t.Context(), time.Second); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	r := newRunner(t, db, Migration{Version: 1, Name: "a", Up: noop})
	r.lease = 500 * time.Millisecond

	mustUp(t, r)
}

func TestUpGivesUpWhileLockIsHeld(t *testing.T) {
	db := mongotest.NewDatabase(t)
	if err := newLock(db, time.Minute).acquire(t.Context(), time.Second); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	r := newRunner(t, db, Migration{Version: 1, Name: "a", Up: noop})
	r.lease, r.lockWait = 500*time.Millisecond, 300*time.Millisecond

	if err := r.Up(t.Context()); !errors.Is(err, errLockBusy) {
		t.Errorf("Up() error = %v, want %v", err, errLockBusy)
	}
}

func TestUpStopsWhenLockIsLost(t *testing.T) {
	db := mongotest.NewDatabase(t)
	secondRan := false
	r := newRunner(t, db,
		Migration{Version: 1, Name: "loses_lock", Up: func(ctx context.Context, db *mongo.Database) error {
			_, err := db.Collection(lockCollection).UpdateOne(ctx,
				bson.D{{Key: "_id", Value: lockID}}, bson.D{{Key: "$set", Value: bson.D{{Key: "owner", Value: "other"}}}})
			if err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return errors.New("context was not cancelled")
			}
		}},
		Migration{Version: 2, Name: "must_not_run", Up: func(context.Context, *mongo.Database) error {
			secondRan = true
			return nil
		}},
	)
	r.lease = 300 * time.Millisecond

	if err := r.Up(t.Context()); !errors.Is(err, errLockLost) {
		t.Errorf("Up() error = %v, want %v", err, errLockLost)
	}
	if secondRan {
		t.Error("migration 2 ran after the lock was lost")
	}
	if n, err := db.Collection(lockCollection).CountDocuments(t.Context(), bson.D{{Key: "owner", Value: "other"}}); err != nil || n != 1 {
		t.Errorf("lock of the new owner: count = %d (err %v), want 1", n, err)
	}
}

func TestFinishRejectsSupersededAttempt(t *testing.T) {
	db := mongotest.NewDatabase(t)
	m := Migration{Version: 1, Name: "a", Up: noop}
	r := newRunner(t, db, m)

	oldAttempt, err := r.start(t.Context(), m)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if _, err := r.start(t.Context(), m); err != nil { // outro processo assume
		t.Fatalf("start: %v", err)
	}

	if err := r.finish(t.Context(), m, oldAttempt, nil); err == nil {
		t.Error("finish() accepted a superseded attempt")
	}
	if s := mustStatus(t, r)[0].Status; s != StatusRunning {
		t.Errorf("status = %s, want %s", s, StatusRunning)
	}
}

func TestStatusDoesNotChangeDatabase(t *testing.T) {
	db := mongotest.NewDatabase(t)

	entries := mustStatus(t, newRunner(t, db, All()...))

	if len(entries) != len(All()) || entries[0].Status != StatusPending {
		t.Errorf("Status() = %+v, want all pending", entries)
	}
	if names := collections(t, db); len(names) != 0 {
		t.Errorf("Status() created collections %v", names)
	}
}

func TestStatusFlagsUnknownMigration(t *testing.T) {
	db := mongotest.NewDatabase(t)
	one, two := Migration{Version: 1, Name: "a", Up: noop}, Migration{Version: 2, Name: "b", Up: noop}
	mustUp(t, newRunner(t, db, one, two))

	older := newRunner(t, db, one)
	mustUp(t, older) // um executável antigo não deve falhar

	entries := mustStatus(t, older)
	if len(entries) != 2 || entries[0].Unknown || !entries[1].Unknown {
		t.Errorf("Status() = %+v, want only version 2 unknown", entries)
	}
}

func TestCheckApplied(t *testing.T) {
	db := mongotest.NewDatabase(t)
	broken := Migration{Version: 2, Name: "b", Up: func(context.Context, *mongo.Database) error {
		return errors.New("broken")
	}}
	r := newRunner(t, db, Migration{Version: 1, Name: "a", Up: noop}, broken)

	if err := CheckApplied(t.Context(), db, 1); !errors.Is(err, ErrOutdated) {
		t.Errorf("empty database: error = %v, want %v", err, ErrOutdated)
	}
	if err := r.Up(t.Context()); err == nil {
		t.Fatal("Up() expected error")
	}
	if err := CheckApplied(t.Context(), db, 1); err != nil {
		t.Errorf("applied migration: unexpected error %v", err)
	}
	if err := CheckApplied(t.Context(), db, 2); !errors.Is(err, ErrOutdated) {
		t.Errorf("failed migration: error = %v, want %v", err, ErrOutdated)
	}
}
