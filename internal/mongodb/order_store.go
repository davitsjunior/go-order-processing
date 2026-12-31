package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/davitsjunior/go-order-processing/internal/order"
)

const (
	ordersCollection = "orders"
	outboxCollection = "outbox"
)

// OrderStore grava e atualiza pedidos no MongoDB. Implementa order.Store e
// order.StatusStore.
type OrderStore struct {
	db *mongo.Database
}

// NewOrderStore cria um OrderStore.
func NewOrderStore(db *mongo.Database) *OrderStore {
	return &OrderStore{db: db}
}

type orderDocument struct {
	OrderID   string       `bson:"order_id"`
	Product   string       `bson:"product"`
	Quantity  int          `bson:"quantity"`
	Status    order.Status `bson:"status"`
	CreatedAt time.Time    `bson:"created_at"`
}

// outboxDocument é um evento à espera de publicação. Payload guarda a mensagem já
// pronta: mudanças futuras no código não alteram eventos já registrados.
type outboxDocument struct {
	EventID     string    `bson:"event_id"`
	EventType   string    `bson:"event_type"`
	AggregateID string    `bson:"aggregate_id"`
	Payload     string    `bson:"payload"`
	Status      string    `bson:"status"`
	CreatedAt   time.Time `bson:"created_at"`
}

// Create grava o pedido e o evento na mesma transação. Se o banco não responder a
// tempo, o erro contém context.DeadlineExceeded; nesse caso, o pedido pode ter sido
// gravado, se a queda ocorreu durante a confirmação.
//
// O cliente precisa ter um prazo próprio (options.SetTimeout). Sem ele, o driver
// ignora o de ctx ao confirmar e ao repetir a transação, o que pode levar minutos.
func (s *OrderStore) Create(ctx context.Context, o order.Order, event order.CreatedEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	orderDoc := orderDocument{
		OrderID:   o.ID,
		Product:   o.Product,
		Quantity:  o.Quantity,
		Status:    o.Status,
		CreatedAt: o.CreatedAt,
	}
	outboxDoc := outboxDocument{
		EventID:     event.EventID,
		EventType:   order.EventTypeCreated,
		AggregateID: o.ID,
		Payload:     string(payload),
		Status:      outboxPending,
		CreatedAt:   event.CreatedAt,
	}

	return s.inTransaction(ctx, func(ctx context.Context) error {
		if _, err := s.db.Collection(ordersCollection).InsertOne(ctx, orderDoc); err != nil {
			return fmt.Errorf("insert order: %w", err)
		}
		if _, err := s.db.Collection(outboxCollection).InsertOne(ctx, outboxDoc); err != nil {
			return fmt.Errorf("insert outbox event: %w", err)
		}
		return nil
	})
}

// inTransaction confirma todas as gravações de fn ou nenhuma. O driver pode executar
// fn mais de uma vez: ela só deve acessar o banco e precisa usar o ctx recebido, pois
// é ele que associa as operações à transação.
func (s *OrderStore) inTransaction(ctx context.Context, fn func(ctx context.Context) error) error {
	session, err := s.db.Client().StartSession()
	if err != nil {
		return fmt.Errorf("start session: %w", err)
	}
	defer session.EndSession(context.WithoutCancel(ctx))

	_, err = session.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		return nil, fn(ctx)
	}, options.Transaction().SetWriteConcern(writeconcern.Majority()))
	// O driver tem vários erros de prazo; quem chama só precisa conhecer um.
	if mongo.IsTimeout(err) && !errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
	}
	return err
}

// UpdateStatus muda o estado em uma única operação atômica: a condição e a gravação não
// podem ser separadas por outro processo. Implementa order.StatusStore.
func (s *OrderStore) UpdateStatus(ctx context.Context, orderID string, to order.Status, from ...order.Status) (bool, error) {
	orders := s.db.Collection(ordersCollection)
	result, err := orders.UpdateOne(ctx,
		bson.D{{Key: "order_id", Value: orderID}, {Key: "status", Value: bson.D{{Key: "$in", Value: from}}}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: to}}}},
	)
	if err != nil {
		return false, fmt.Errorf("update order status: %w", err)
	}
	if result.MatchedCount == 1 {
		return true, nil
	}

	// Nada encontrado: o pedido está em outro estado ou não existe?
	err = orders.FindOne(ctx, bson.D{{Key: "order_id", Value: orderID}}).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, order.ErrNotFound
	}
	if err != nil {
		return false, fmt.Errorf("find order: %w", err)
	}
	return false, nil
}
