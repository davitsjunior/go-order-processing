package migrations

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// ErrOutdated indica que o banco ainda não recebeu a migration exigida.
var ErrOutdated = errors.New("database schema is outdated")

// CheckApplied confirma que a migration version foi aplicada, sem alterar o banco.
// Como a ordem é garantida, as anteriores também foram. Migrations mais novas são
// aceitas: permitem atualizar o banco antes da aplicação.
func CheckApplied(ctx context.Context, db *mongo.Database, version int) error {
	err := db.Collection(historyCollection).FindOne(ctx,
		bson.D{{Key: "_id", Value: version}, {Key: "status", Value: StatusApplied}}).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return fmt.Errorf("%w: migration %d is not applied; run \"migrate up\"", ErrOutdated, version)
	}
	if err != nil {
		return fmt.Errorf("check migration %d: %w", version, err)
	}
	return nil
}
