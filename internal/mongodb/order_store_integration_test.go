//go:build integration

package mongodb_test

import (
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/davitsjunior/go-order-processing/internal/migrations"
	"github.com/davitsjunior/go-order-processing/internal/mongodb"
	"github.com/davitsjunior/go-order-processing/internal/mongotest"
	"github.com/davitsjunior/go-order-processing/internal/order"
)

func newMigratedDatabase(t *testing.T) *mongo.Database {
	t.Helper()
	db := mongotest.NewDatabase(t)
	runner, err := migrations.NewRunner(db, migrations.All(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewRunner() error: %v", err)
	}
	if err := runner.Up(t.Context()); err != nil {
		t.Fatalf("Up() error: %v", err)
	}
	return db
}

func newOrder(t *testing.T) (order.Order, order.CreatedEvent) {
	t.Helper()
	o, err := order.New("Teclado", 2, time.Now())
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}
	return o, order.CreatedEvent{EventID: "event-" + o.ID, OrderID: o.ID, Status: order.StatusProcessing, CreatedAt: o.CreatedAt}
}

// findOnly lê o único documento da coleção, sem o _id interno do MongoDB.
func findOnly(t *testing.T, db *mongo.Database, collection string) bson.M {
	t.Helper()
	cursor, err := db.Collection(collection).Find(t.Context(), bson.D{})
	if err != nil {
		t.Fatalf("find %s: %v", collection, err)
	}
	var docs []bson.M
	if err := cursor.All(t.Context(), &docs); err != nil {
		t.Fatalf("read %s: %v", collection, err)
	}
	if len(docs) != 1 {
		t.Fatalf("%s has %d documents, want 1", collection, len(docs))
	}
	delete(docs[0], "_id")
	return docs[0]
}

func assertDocument(t *testing.T, got, want bson.M) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("document = %v, want fields %v", got, want)
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("%s = %v (%T), want %v (%T)", key, got[key], got[key], value, value)
		}
	}
}

func TestCreateStoresOrderAndEvent(t *testing.T) {
	db := newMigratedDatabase(t)
	o, event := newOrder(t)

	if err := mongodb.NewOrderStore(db).Create(t.Context(), o, event); err != nil {
		t.Fatalf("Create() error: %v", err)
	}

	assertDocument(t, findOnly(t, db, "orders"), bson.M{
		"order_id": o.ID, "product": "Teclado", "quantity": int32(2), "status": "CRIADO",
		"created_at": bson.NewDateTimeFromTime(o.CreatedAt),
	})

	stored := findOnly(t, db, "outbox")
	var payload order.CreatedEvent
	if err := json.Unmarshal([]byte(stored["payload"].(string)), &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if payload != event {
		t.Errorf("payload = %+v, want %+v", payload, event)
	}
	delete(stored, "payload")
	assertDocument(t, stored, bson.M{
		"event_id": event.EventID, "event_type": "order.created", "aggregate_id": o.ID,
		"status": "PENDENTE", "created_at": bson.NewDateTimeFromTime(event.CreatedAt),
	})
}

// O evento repetido falha depois de o pedido já ter sido inserido na transação.
func TestCreateRollsBackOrderWhenEventFails(t *testing.T) {
	db := newMigratedDatabase(t)
	store := mongodb.NewOrderStore(db)
	first, event := newOrder(t)
	if err := store.Create(t.Context(), first, event); err != nil {
		t.Fatalf("first Create() error: %v", err)
	}

	second, _ := newOrder(t)
	if err := store.Create(t.Context(), second, event); !mongo.IsDuplicateKeyError(err) {
		t.Fatalf("second Create() error = %v, want duplicate key", err)
	}

	if got := findOnly(t, db, "orders")["order_id"]; got != first.ID {
		t.Errorf("stored order = %v, want only %s", got, first.ID)
	}
	findOnly(t, db, "outbox")
}

func TestCreateRejectsDuplicateOrder(t *testing.T) {
	db := newMigratedDatabase(t)
	store := mongodb.NewOrderStore(db)
	o, event := newOrder(t)

	first := store.Create(t.Context(), o, event)
	event.EventID = "other"
	second := store.Create(t.Context(), o, event)

	if first != nil || !mongo.IsDuplicateKeyError(second) {
		t.Fatalf("errors = %v, %v; want nil and duplicate key", first, second)
	}
	findOnly(t, db, "outbox")
}

func TestPing(t *testing.T) {
	db := mongotest.NewDatabase(t)
	if err := mongodb.Ping(t.Context(), db.Client()); err != nil {
		t.Errorf("Ping() error: %v", err)
	}
	if err := mongodb.Disconnect(t.Context(), db.Client()); err != nil {
		t.Fatalf("Disconnect() error: %v", err)
	}
	if err := mongodb.Ping(t.Context(), db.Client()); !errors.Is(err, mongo.ErrClientDisconnected) {
		t.Errorf("Ping() after disconnect = %v, want %v", err, mongo.ErrClientDisconnected)
	}
}

func createOrder(t *testing.T, db *mongo.Database) (*mongodb.OrderStore, string) {
	t.Helper()
	store := mongodb.NewOrderStore(db)
	o, event := newOrder(t)
	if err := store.Create(t.Context(), o, event); err != nil {
		t.Fatalf("Create() error: %v", err)
	}
	return store, o.ID
}

func assertStart(t *testing.T, store *mongodb.OrderStore, id string, want order.Claim) {
	t.Helper()
	if got, err := store.StartProcessing(t.Context(), id); err != nil || got != want {
		t.Fatalf("StartProcessing() = %+v, %v; want %+v", got, err, want)
	}
}

func assertFinish(t *testing.T, store *mongodb.OrderStore, id string, attempt int, want bool) {
	t.Helper()
	finished, err := store.FinishProcessing(t.Context(), id, attempt)
	if err != nil || finished != want {
		t.Fatalf("FinishProcessing(%d) = %v, %v; want %v", attempt, finished, err, want)
	}
}

func assertOrder(t *testing.T, db *mongo.Database, status string, attempts int32) {
	t.Helper()
	got := findOnly(t, db, "orders")
	if got["status"] != status || got["attempts"] != attempts {
		t.Fatalf("order = %v, want status %s and %d attempts", got, status, attempts)
	}
}

// Um pedido recém-criado não tem o campo attempts, como os gravados por versões anteriores.
func TestOnlyCurrentAttemptFinishesOrder(t *testing.T) {
	db := newMigratedDatabase(t)
	store, id := createOrder(t, db)

	assertFinish(t, store, id, 0, false) // ninguém assumiu ainda
	assertStart(t, store, id, order.Claim{Attempt: 1, Status: order.StatusProcessing})
	assertStart(t, store, id, order.Claim{Attempt: 2, Status: order.StatusProcessing}) // outro Worker assume

	assertFinish(t, store, id, 1, false)
	assertOrder(t, db, "PROCESSANDO", 2)
	assertFinish(t, store, id, 2, true)
	assertOrder(t, db, "PROCESSADO", 2)

	// Mensagem repetida: nada muda, nem a contagem.
	assertStart(t, store, id, order.Claim{Status: order.StatusProcessed})
	assertFinish(t, store, id, 2, false)
	assertOrder(t, db, "PROCESSADO", 2)
}

func TestRecordFailure(t *testing.T) {
	db := newMigratedDatabase(t)
	store, id := createOrder(t, db)
	record := func(attempt int, f order.Failure, want bool) {
		t.Helper()
		if recorded, err := store.RecordFailure(t.Context(), id, attempt, f); err != nil || recorded != want {
			t.Fatalf("RecordFailure(%d) = %v, %v; want %v", attempt, recorded, err, want)
		}
	}

	assertStart(t, store, id, order.Claim{Attempt: 1, Status: order.StatusProcessing})
	record(1, order.Failure{Failures: 1, Status: order.StatusProcessing, Reason: "first"}, true)
	assertStart(t, store, id, order.Claim{Attempt: 2, Failures: 1, Status: order.StatusProcessing})

	// Um Worker substituído não reprova o pedido de quem assumiu.
	record(1, order.Failure{Failures: 3, Status: order.StatusFailed, Reason: "stale"}, false)
	assertOrder(t, db, "PROCESSANDO", 2)

	record(2, order.Failure{Failures: 2, Status: order.StatusFailed, Reason: "last"}, true)
	assertOrder(t, db, "FALHOU", 2)
	if got := findOnly(t, db, "orders"); got["failures"] != int32(2) || got["last_error"] != "last" {
		t.Errorf("order = %v, want 2 failures and the last reason", got)
	}

	// FALHOU é final: não é retomado nem concluído.
	assertStart(t, store, id, order.Claim{Failures: 2, Status: order.StatusFailed})
	assertFinish(t, store, id, 2, false)
	assertOrder(t, db, "FALHOU", 2)
}

func TestConcurrentWorkersFinishOnce(t *testing.T) {
	const workers = 20
	db := newMigratedDatabase(t)
	store, id := createOrder(t, db)

	attempts := make([]int, workers)
	finished := make([]bool, workers)
	var claimed, done sync.WaitGroup
	claimed.Add(workers)
	for i := range workers {
		done.Go(func() {
			claim, err := store.StartProcessing(t.Context(), id)
			if err != nil {
				t.Errorf("StartProcessing() error: %v", err)
			}
			attempts[i] = claim.Attempt
			claimed.Done()
			claimed.Wait() // todos assumem antes de qualquer um tentar concluir
			if finished[i], err = store.FinishProcessing(t.Context(), id, claim.Attempt); err != nil {
				t.Errorf("FinishProcessing() error: %v", err)
			}
		})
	}
	done.Wait()

	seen := map[int]bool{}
	for i, attempt := range attempts {
		seen[attempt] = true
		if finished[i] != (attempt == workers) {
			t.Errorf("attempt %d: finished = %v", attempt, finished[i])
		}
	}
	if len(seen) != workers {
		t.Errorf("attempts = %v, want %d distinct numbers", attempts, workers)
	}
	assertOrder(t, db, "PROCESSADO", workers)
}

func TestStartProcessingUnknownOrder(t *testing.T) {
	store := mongodb.NewOrderStore(newMigratedDatabase(t))
	if _, err := store.StartProcessing(t.Context(), "missing"); !errors.Is(err, order.ErrNotFound) {
		t.Errorf("StartProcessing() error = %v, want %v", err, order.ErrNotFound)
	}
}

func TestProcessingReportsDatabaseFailure(t *testing.T) {
	db := mongotest.NewDatabase(t)
	if err := mongodb.Disconnect(t.Context(), db.Client()); err != nil {
		t.Fatalf("Disconnect() error: %v", err)
	}
	store := mongodb.NewOrderStore(db)
	_, startErr := store.StartProcessing(t.Context(), "o")
	_, finishErr := store.FinishProcessing(t.Context(), "o", 1)
	_, failureErr := store.RecordFailure(t.Context(), "o", 1, order.Failure{})
	for _, err := range []error{startErr, finishErr, failureErr} {
		if !errors.Is(err, mongo.ErrClientDisconnected) {
			t.Errorf("error = %v, want %v", err, mongo.ErrClientDisconnected)
		}
	}
}
