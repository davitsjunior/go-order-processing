//go:build integration

package mongodb_test

import (
	"encoding/json"
	"errors"
	"log/slog"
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

func TestUpdateStatus(t *testing.T) {
	db := newMigratedDatabase(t)
	store := mongodb.NewOrderStore(db)
	o, event := newOrder(t)
	if err := store.Create(t.Context(), o, event); err != nil {
		t.Fatalf("Create() error: %v", err)
	}

	steps := []struct {
		to      order.Status
		from    []order.Status
		updated bool
		status  string
	}{
		{"PROCESSADO", []order.Status{"PROCESSANDO"}, false, "CRIADO"},
		{"PROCESSANDO", []order.Status{"CRIADO", "PROCESSANDO"}, true, "PROCESSANDO"},
		// Mesmo valor: nada muda no documento, mas o pedido foi assumido.
		{"PROCESSANDO", []order.Status{"CRIADO", "PROCESSANDO"}, true, "PROCESSANDO"},
		{"PROCESSADO", []order.Status{"PROCESSANDO"}, true, "PROCESSADO"},
		{"PROCESSANDO", []order.Status{"CRIADO", "PROCESSANDO"}, false, "PROCESSADO"},
	}
	for i, step := range steps {
		updated, err := store.UpdateStatus(t.Context(), o.ID, step.to, step.from...)
		if err != nil || updated != step.updated {
			t.Fatalf("step %d: UpdateStatus() = %v, %v; want %v", i, updated, err, step.updated)
		}
		if got := findOnly(t, db, "orders")["status"]; got != step.status {
			t.Fatalf("step %d: status = %v, want %s", i, got, step.status)
		}
	}

	if _, err := store.UpdateStatus(t.Context(), "missing", "PROCESSANDO", "CRIADO"); !errors.Is(err, order.ErrNotFound) {
		t.Errorf("unknown order: error = %v, want %v", err, order.ErrNotFound)
	}
}

func TestUpdateStatusReportsDatabaseFailure(t *testing.T) {
	db := mongotest.NewDatabase(t)
	if err := mongodb.Disconnect(t.Context(), db.Client()); err != nil {
		t.Fatalf("Disconnect() error: %v", err)
	}
	_, err := mongodb.NewOrderStore(db).UpdateStatus(t.Context(), "o", "PROCESSANDO", "CRIADO")
	if !errors.Is(err, mongo.ErrClientDisconnected) {
		t.Errorf("UpdateStatus() = %v, want %v", err, mongo.ErrClientDisconnected)
	}
}
