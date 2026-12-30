package migrations

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	historyCollection = "schema_migrations"

	defaultLease    = 30 * time.Second
	defaultLockWait = 2 * time.Minute
	// Prazo para gravar o resultado e liberar a trava, mesmo após um cancelamento.
	cleanupTimeout = 5 * time.Second
)

// Status é a situação de uma migration.
type Status string

// Situações possíveis. StatusRunning sem um processo ativo indica que ele caiu no
// meio; a migration será executada de novo.
const (
	StatusPending Status = "pending"
	StatusRunning Status = "running"
	StatusApplied Status = "applied"
	StatusFailed  Status = "failed"
)

// record é o registro de uma migration em schema_migrations.
type record struct {
	Version    int       `bson:"_id"`
	Name       string    `bson:"name"`
	Status     Status    `bson:"status"`
	Attempts   int       `bson:"attempts"`
	StartedAt  time.Time `bson:"started_at"`
	FinishedAt time.Time `bson:"finished_at"`
	Error      string    `bson:"error"`
}

// Entry descreve uma migration para consulta.
type Entry struct {
	Version    int
	Name       string
	Status     Status
	Attempts   int
	FinishedAt time.Time // zero se ainda não terminou
	Error      string
	Unknown    bool // existe no banco, mas não neste executável
}

// Runner aplica migrations e consulta seu histórico.
type Runner struct {
	db         *mongo.Database
	migrations []Migration
	logger     *slog.Logger
	lease      time.Duration
	lockWait   time.Duration
}

// NewRunner cria um Runner. Retorna erro se as migrations forem inválidas.
func NewRunner(db *mongo.Database, list []Migration, logger *slog.Logger) (*Runner, error) {
	list, err := sorted(list)
	if err != nil {
		return nil, err
	}
	return &Runner{db: db, migrations: list, logger: logger, lease: defaultLease, lockWait: defaultLockWait}, nil
}

// Up aplica, em ordem, as migrations pendentes e para na primeira falha.
func (r *Runner) Up(ctx context.Context) (err error) {
	l := newLock(r.db, r.lease)
	if err := l.acquire(ctx, r.lockWait); err != nil {
		return err
	}
	lockCtx, stop := l.keepAlive(ctx)
	defer func() {
		stop()
		cleanupCtx, cancel := detached(ctx)
		defer cancel()
		err = errors.Join(err, l.release(cleanupCtx))
	}()

	// O histórico só pode ser lido com a trava: antes dela, outro processo ainda
	// poderia estar aplicando migrations.
	history, err := r.history(lockCtx)
	if err != nil {
		return err
	}
	for version, rec := range history {
		if !r.knows(version) {
			r.logger.Warn("database has a migration unknown to this binary", "version", version, "name", rec.Name)
		}
	}
	todo, err := pending(r.migrations, history)
	if err != nil {
		return err
	}

	for _, m := range todo {
		if err := r.apply(lockCtx, m); err != nil {
			return fmt.Errorf("migration %d (%s): %w", m.Version, m.Name, err)
		}
	}
	r.logger.Info("database is up to date", "applied", len(todo))
	return nil
}

func (r *Runner) apply(ctx context.Context, m Migration) error {
	attempt, err := r.start(ctx, m)
	if err != nil {
		return err
	}
	logger := r.logger.With("version", m.Version, "name", m.Name, "attempt", attempt)
	logger.Info("applying migration")
	started := time.Now()

	upErr := m.Up(ctx, r.db)
	if cause := context.Cause(ctx); upErr != nil && errors.Is(cause, errLockLost) {
		upErr = cause // mais informativo que "context canceled"
	}

	// O resultado é gravado mesmo que ctx tenha sido cancelado durante a execução.
	cleanupCtx, cancel := detached(ctx)
	defer cancel()
	if err := errors.Join(upErr, r.finish(cleanupCtx, m, attempt, upErr)); err != nil {
		return err
	}
	logger.Info("migration applied", "duration", time.Since(started).String())
	return nil
}

// start registra o início e retorna o número desta tentativa.
func (r *Runner) start(ctx context.Context, m Migration) (int, error) {
	var rec record
	err := r.coll().FindOneAndUpdate(ctx,
		bson.D{{Key: "_id", Value: m.Version}},
		bson.D{
			{Key: "$set", Value: bson.D{{Key: "name", Value: m.Name}, {Key: "status", Value: StatusRunning}}},
			{Key: "$inc", Value: bson.D{{Key: "attempts", Value: 1}}},
			{Key: "$currentDate", Value: bson.D{{Key: "started_at", Value: true}}},
			{Key: "$unset", Value: bson.D{{Key: "finished_at", Value: ""}, {Key: "error", Value: ""}}},
		},
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&rec)
	if err != nil {
		return 0, fmt.Errorf("record start: %w", err)
	}
	return rec.Attempts, nil
}

// finish registra o resultado somente se esta ainda for a tentativa atual. Assim, um
// processo que perdeu a trava não sobrescreve o registro de quem assumiu.
func (r *Runner) finish(ctx context.Context, m Migration, attempt int, upErr error) error {
	set := bson.D{{Key: "status", Value: StatusApplied}}
	if upErr != nil {
		set = bson.D{{Key: "status", Value: StatusFailed}, {Key: "error", Value: upErr.Error()}}
	}
	result, err := r.coll().UpdateOne(ctx,
		bson.D{{Key: "_id", Value: m.Version}, {Key: "status", Value: StatusRunning}, {Key: "attempts", Value: attempt}},
		bson.D{
			{Key: "$set", Value: set},
			{Key: "$currentDate", Value: bson.D{{Key: "finished_at", Value: true}}},
		})
	if err != nil {
		return fmt.Errorf("record result: %w", err)
	}
	if result.MatchedCount == 0 {
		return fmt.Errorf("record result: attempt %d was superseded by another process", attempt)
	}
	return nil
}

// Status retorna a situação de todas as migrations, sem alterar o banco.
func (r *Runner) Status(ctx context.Context) ([]Entry, error) {
	history, err := r.history(ctx)
	if err != nil {
		return nil, err
	}

	entries := make([]Entry, 0, len(r.migrations))
	for _, m := range r.migrations {
		if _, found := history[m.Version]; !found {
			entries = append(entries, Entry{Version: m.Version, Name: m.Name, Status: StatusPending})
		}
	}
	for version, rec := range history {
		entries = append(entries, Entry{
			Version: version, Name: rec.Name, Status: rec.Status, Attempts: rec.Attempts,
			FinishedAt: rec.FinishedAt, Error: rec.Error, Unknown: !r.knows(version),
		})
	}
	slices.SortFunc(entries, func(a, b Entry) int { return cmp.Compare(a.Version, b.Version) })
	return entries, nil
}

func (r *Runner) history(ctx context.Context) (map[int]record, error) {
	cursor, err := r.coll().Find(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("read migration history: %w", err)
	}
	var records []record
	if err := cursor.All(ctx, &records); err != nil {
		return nil, fmt.Errorf("read migration history: %w", err)
	}

	history := make(map[int]record, len(records))
	for _, rec := range records {
		history[rec.Version] = rec
	}
	return history, nil
}

func (r *Runner) knows(version int) bool {
	return slices.ContainsFunc(r.migrations, func(m Migration) bool { return m.Version == version })
}

func (r *Runner) coll() *mongo.Collection {
	return r.db.Collection(historyCollection)
}

// detached retorna um contexto que ignora o cancelamento de ctx, com prazo próprio.
func detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
}
