package migrations

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	lockCollection = "schema_migrations_lock"
	lockID         = "migrations"
)

var (
	errLockBusy = errors.New("migrations are locked by another process")
	errLockLost = errors.New("migration lock lost")
)

// lock é uma trava com prazo (lease): se o dono cair sem liberá-la, ela expira.
// A validade usa o relógio do MongoDB ($$NOW), e não o de cada máquina.
type lock struct {
	coll  *mongo.Collection
	owner string
	lease time.Duration
}

func newLock(db *mongo.Database, lease time.Duration) *lock {
	return &lock{coll: db.Collection(lockCollection), owner: bson.NewObjectID().Hex(), lease: lease}
}

// acquire tenta obter a trava até conseguir ou até wait se esgotar.
func (l *lock) acquire(ctx context.Context, wait time.Duration) error {
	ctx, cancel := context.WithTimeoutCause(ctx, wait, errLockBusy)
	defer cancel()

	for {
		acquired, err := l.tryAcquire(ctx)
		if acquired {
			return nil
		}
		if err != nil && ctx.Err() == nil {
			return fmt.Errorf("acquire migration lock: %w", err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("acquire migration lock: %w", context.Cause(ctx))
		case <-time.After(l.lease / 10):
		}
	}
}

// tryAcquire decide e grava em uma única operação atômica. O documento só muda se a
// trava estiver livre; o dono retornado diz quem ficou com ela.
func (l *lock) tryAcquire(ctx context.Context) (bool, error) {
	// Sem documento, expires_at não existe e a comparação resulta em "livre".
	free := bson.D{{Key: "$not", Value: bson.A{
		bson.D{{Key: "$gt", Value: bson.A{"$expires_at", "$$NOW"}}},
	}}}
	ifFree := func(value, current any) bson.D {
		return bson.D{{Key: "$cond", Value: bson.A{free, value, current}}}
	}
	update := mongo.Pipeline{{{Key: "$set", Value: bson.D{
		{Key: "owner", Value: ifFree(l.owner, "$owner")},
		{Key: "expires_at", Value: ifFree(l.expiry(), "$expires_at")},
	}}}}

	var current struct {
		Owner string `bson:"owner"`
	}
	err := l.coll.FindOneAndUpdate(ctx, bson.D{{Key: "_id", Value: lockID}}, update,
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&current)
	if mongo.IsDuplicateKeyError(err) {
		return false, nil // outro processo criou o documento ao mesmo tempo
	}
	if err != nil {
		return false, err
	}
	return current.Owner == l.owner, nil
}

func (l *lock) expiry() bson.D {
	return bson.D{{Key: "$add", Value: bson.A{"$$NOW", l.lease.Milliseconds()}}}
}

// keepAlive renova a trava em segundo plano. O contexto retornado é cancelado, com a
// causa errLockLost, se ela for perdida. stop encerra a renovação e espera seu fim.
func (l *lock) keepAlive(ctx context.Context) (lockCtx context.Context, stop func()) {
	lockCtx, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)
		ticker := time.NewTicker(l.lease / 3)
		defer ticker.Stop()
		validUntil := time.Now().Add(l.lease)

		for {
			select {
			case <-lockCtx.Done():
				return
			case <-ticker.C:
			}

			start := time.Now()
			renewCtx, cancelRenew := context.WithDeadline(lockCtx, validUntil)
			owned, err := l.renew(renewCtx)
			cancelRenew()
			switch {
			case err == nil && owned:
				validUntil = start.Add(l.lease)
			case err == nil || !time.Now().Before(validUntil):
				// Outro processo assumiu, ou as falhas duraram mais que o prazo.
				cancel(errLockLost)
				return
			}
			// Falha passageira: tenta de novo enquanto o prazo atual valer.
		}
	}()

	return lockCtx, func() {
		cancel(nil)
		<-done
	}
}

func (l *lock) renew(ctx context.Context) (bool, error) {
	result, err := l.coll.UpdateOne(ctx, l.ownedFilter(),
		mongo.Pipeline{{{Key: "$set", Value: bson.D{{Key: "expires_at", Value: l.expiry()}}}}})
	if err != nil {
		return false, err
	}
	return result.MatchedCount == 1, nil
}

// release libera a trava somente se ela ainda pertencer a este processo.
func (l *lock) release(ctx context.Context) error {
	if _, err := l.coll.DeleteOne(ctx, l.ownedFilter()); err != nil {
		return fmt.Errorf("release migration lock: %w", err)
	}
	return nil
}

func (l *lock) ownedFilter() bson.D {
	return bson.D{{Key: "_id", Value: lockID}, {Key: "owner", Value: l.owner}}
}
