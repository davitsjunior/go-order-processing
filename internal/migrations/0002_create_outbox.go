package migrations

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Cria a coleção outbox junto com o índice que impede eventos repetidos.
var createOutbox = Migration{
	Version: 2,
	Name:    "create_outbox",
	Up: func(ctx context.Context, db *mongo.Database) error {
		_, err := db.Collection("outbox").Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys:    bson.D{{Key: "event_id", Value: 1}},
			Options: options.Index().SetName("uq_outbox_event_id").SetUnique(true),
		})
		if err != nil {
			return fmt.Errorf("create event_id index: %w", err)
		}
		return nil
	},
}
