package mongodb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/davitsjunior/go-order-processing/internal/outbox"
)

// Situações de um evento.
const (
	outboxPending   = "PENDENTE"
	outboxPublished = "PUBLICADO"
	outboxFailed    = "FALHOU"
)

// OutboxStore lê e atualiza os eventos a publicar. Implementa outbox.Store.
type OutboxStore struct {
	coll *mongo.Collection
}

// NewOutboxStore cria um OutboxStore.
func NewOutboxStore(db *mongo.Database) *OutboxStore {
	return &OutboxStore{coll: db.Collection(outboxCollection)}
}

// Claim reserva um evento em uma única operação atômica: dois Dispatchers nunca
// recebem o mesmo. O campo next_attempt_at serve tanto para a reserva quanto para a
// espera entre tentativas, pois ambas respondem "a partir de quando tentar".
func (s *OutboxStore) Claim(ctx context.Context, now, until time.Time) (outbox.Event, bool, error) {
	var doc struct {
		EventID     string `bson:"event_id"`
		AggregateID string `bson:"aggregate_id"`
		Payload     string `bson:"payload"`
		Attempts    int    `bson:"attempts"`
	}
	err := s.coll.FindOneAndUpdate(ctx,
		bson.D{
			{Key: "status", Value: outboxPending},
			// "Não é maior que agora" inclui os eventos novos, que não têm o campo.
			{Key: "next_attempt_at", Value: bson.D{{Key: "$not", Value: bson.D{{Key: "$gt", Value: now}}}}},
		},
		bson.D{
			{Key: "$set", Value: bson.D{{Key: "next_attempt_at", Value: until}}},
			{Key: "$inc", Value: bson.D{{Key: "attempts", Value: 1}}},
		},
		options.FindOneAndUpdate().
			SetSort(bson.D{{Key: "next_attempt_at", Value: 1}, {Key: "created_at", Value: 1}}).
			SetReturnDocument(options.After),
	).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return outbox.Event{}, false, nil
	}
	if err != nil {
		return outbox.Event{}, false, err
	}
	return outbox.Event{ID: doc.EventID, Key: doc.AggregateID, Payload: doc.Payload, Attempts: doc.Attempts}, true, nil
}

// MarkPublished registra a publicação. O índice TTL apaga esses eventos depois.
func (s *OutboxStore) MarkPublished(ctx context.Context, ids []string, now time.Time) error {
	_, err := s.coll.UpdateMany(ctx,
		bson.D{{Key: "event_id", Value: bson.D{{Key: "$in", Value: ids}}}, {Key: "status", Value: outboxPending}},
		bson.D{
			{Key: "$set", Value: bson.D{{Key: "status", Value: outboxPublished}, {Key: "published_at", Value: now}}},
			{Key: "$unset", Value: bson.D{{Key: "next_attempt_at", Value: ""}, {Key: "last_error", Value: ""}}},
		})
	if err != nil {
		return fmt.Errorf("mark events as published: %w", err)
	}
	return nil
}

// Reschedule mantém o evento pendente e agenda a próxima tentativa.
func (s *OutboxStore) Reschedule(ctx context.Context, e outbox.Event, next time.Time, reason string) error {
	err := s.updateAttempt(ctx, e, bson.D{
		{Key: "$set", Value: bson.D{{Key: "next_attempt_at", Value: next}, {Key: "last_error", Value: reason}}},
	})
	if err != nil {
		return fmt.Errorf("reschedule event %s: %w", e.ID, err)
	}
	return nil
}

// MarkFailed encerra as tentativas. O evento não é apagado automaticamente.
func (s *OutboxStore) MarkFailed(ctx context.Context, e outbox.Event, reason string) error {
	err := s.updateAttempt(ctx, e, bson.D{
		{Key: "$set", Value: bson.D{{Key: "status", Value: outboxFailed}, {Key: "last_error", Value: reason}}},
		{Key: "$unset", Value: bson.D{{Key: "next_attempt_at", Value: ""}}},
	})
	if err != nil {
		return fmt.Errorf("mark event %s as failed: %w", e.ID, err)
	}
	return nil
}

// updateAttempt só altera o evento se esta ainda for a tentativa atual. Se a reserva
// venceu e outro Dispatcher assumiu, o resultado antigo é ignorado.
func (s *OutboxStore) updateAttempt(ctx context.Context, e outbox.Event, update bson.D) error {
	_, err := s.coll.UpdateOne(ctx, bson.D{
		{Key: "event_id", Value: e.ID}, {Key: "status", Value: outboxPending}, {Key: "attempts", Value: e.Attempts},
	}, update)
	return err
}
