package migrations

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Criar o índice também cria a coleção, se ela não existir. Repetir com a mesma
// definição não tem efeito, o que torna esta migration idempotente.
var createOrders = Migration{
	Version: 1,
	Name:    "create_orders",
	Up: func(ctx context.Context, db *mongo.Database) error {
		_, err := db.Collection("orders").Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys:    bson.D{{Key: "order_id", Value: 1}},
			Options: options.Index().SetName("uq_orders_order_id").SetUnique(true),
		})
		if err != nil {
			return fmt.Errorf("create order_id index: %w", err)
		}
		return nil
	},
}
