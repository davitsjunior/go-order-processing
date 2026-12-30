package migrations

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const publishedRetentionSeconds = 7 * 24 * 60 * 60

var addOutboxDispatchIndexes = Migration{
	Version: 3,
	Name:    "add_outbox_dispatch_indexes",
	Up: func(ctx context.Context, db *mongo.Database) error {
		_, err := db.Collection("outbox").Indexes().CreateMany(ctx, []mongo.IndexModel{
			{
				// Só contém os pendentes: continua pequeno com qualquer volume de histórico.
				Keys: bson.D{{Key: "next_attempt_at", Value: 1}, {Key: "created_at", Value: 1}},
				Options: options.Index().SetName("ix_outbox_pending").
					SetPartialFilterExpression(bson.D{{Key: "status", Value: "PENDENTE"}}),
			},
			{
				// O MongoDB apaga o evento 7 dias após published_at. Pendentes e com falha
				// não têm esse campo e, por isso, nunca são apagados.
				Keys: bson.D{{Key: "published_at", Value: 1}},
				Options: options.Index().SetName("ttl_outbox_published_at").
					SetExpireAfterSeconds(publishedRetentionSeconds),
			},
		})
		if err != nil {
			return fmt.Errorf("create outbox indexes: %w", err)
		}
		return nil
	},
}
