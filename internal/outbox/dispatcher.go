// Package outbox publica no broker os eventos gravados junto com os pedidos. Não
// conhece MongoDB nem Kafka.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"
)

// ErrPermanent indica que o broker nunca aceitará o evento: repetir não resolve.
var ErrPermanent = errors.New("permanent publish failure")

const (
	defaultInterval  = 500 * time.Millisecond
	defaultBatchSize = 100

	// Prazo de um lote inteiro. Precisa ser menor que a reserva, para que ela não
	// vença durante a publicação, e que os 10 s que o Docker espera ao encerrar.
	batchTimeout   = 8 * time.Second
	publishTimeout = 5 * time.Second
	lease          = 30 * time.Second

	minBackoff = time.Second
	maxBackoff = time.Minute
)

// Event é um evento reservado para publicação.
type Event struct {
	ID       string
	Key      string // eventos com a mesma chave mantêm a ordem no broker
	Payload  string
	Attempts int // inclui a tentativa atual
}

// Store guarda os eventos. Um evento pendente nunca é descartado.
type Store interface {
	// Claim reserva até until um evento pendente cujo horário já chegou. Retorna
	// false se não houver nenhum. Vencida a reserva, ele volta a estar disponível.
	Claim(ctx context.Context, now, until time.Time) (Event, bool, error)
	MarkPublished(ctx context.Context, ids []string, now time.Time) error
	// Reschedule mantém o evento pendente, para nova tentativa em next.
	Reschedule(ctx context.Context, e Event, next time.Time, reason string) error
	// MarkFailed encerra as tentativas e guarda o motivo.
	MarkFailed(ctx context.Context, e Event, reason string) error
}

// Publisher envia eventos ao broker.
type Publisher interface {
	// Publish retorna um resultado por evento, na mesma ordem; nil significa
	// confirmado pelo broker. Falhas definitivas contêm ErrPermanent.
	Publish(ctx context.Context, events []Event) []error
}

// Dispatcher publica os eventos pendentes. A entrega é "pelo menos uma vez": se ele
// cair entre publicar e registrar, o evento será publicado de novo.
type Dispatcher struct {
	store     Store
	publisher Publisher
	logger    *slog.Logger
	interval  time.Duration
	batchSize int
}

// NewDispatcher cria um Dispatcher.
func NewDispatcher(store Store, publisher Publisher, logger *slog.Logger) *Dispatcher {
	return &Dispatcher{
		store: store, publisher: publisher, logger: logger,
		interval: defaultInterval, batchSize: defaultBatchSize,
	}
}

// Run publica eventos até ctx ser cancelado e então conclui o lote em andamento.
// Falhas são registradas e não interrompem o ciclo.
func (d *Dispatcher) Run(ctx context.Context) {
	for ctx.Err() == nil {
		claimed, err := d.dispatchBatch(ctx)
		if err != nil {
			d.logger.Error("dispatch batch", "error", err)
		}
		// Lote cheio indica que há mais eventos esperando: segue sem pausa.
		if err == nil && claimed == d.batchSize {
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(d.interval):
		}
	}
}

func (d *Dispatcher) dispatchBatch(ctx context.Context) (int, error) {
	// O lote não é cancelado junto com ctx: o que foi reservado é concluído.
	workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), batchTimeout)
	defer cancel()

	events, claimErr := d.claim(ctx, workCtx)
	if len(events) == 0 {
		return 0, claimErr
	}

	publishCtx, cancelPublish := context.WithTimeout(workCtx, publishTimeout)
	defer cancelPublish()
	results := d.publisher.Publish(publishCtx, events)

	return len(events), errors.Join(claimErr, d.record(workCtx, events, results))
}

// claim reserva até um lote. Se falhar no meio, retorna também os já reservados.
func (d *Dispatcher) claim(ctx, workCtx context.Context) ([]Event, error) {
	var events []Event
	for len(events) < d.batchSize && ctx.Err() == nil {
		now := time.Now()
		e, found, err := d.store.Claim(workCtx, now, now.Add(lease))
		if err != nil {
			return events, fmt.Errorf("claim event: %w", err)
		}
		if !found {
			break
		}
		events = append(events, e)
	}
	return events, nil
}

// record grava o resultado de cada evento. Se a gravação falhar, a reserva vence e o
// evento é publicado de novo.
func (d *Dispatcher) record(ctx context.Context, events []Event, results []error) error {
	var published []string
	var errs []error
	var retries int
	var lastFailure error

	for i, e := range events {
		err := results[i]
		switch {
		case err == nil:
			published = append(published, e.ID)
		case errors.Is(err, ErrPermanent):
			d.logger.Error("event failed permanently", "event_id", e.ID, "key", e.Key, "error", err)
			errs = append(errs, d.store.MarkFailed(ctx, e, err.Error()))
		default:
			retries++
			lastFailure = err
			errs = append(errs, d.store.Reschedule(ctx, e, time.Now().Add(backoff(e.Attempts)), err.Error()))
		}
	}
	if len(published) > 0 {
		errs = append(errs, d.store.MarkPublished(ctx, published, time.Now()))
		d.logger.Info("events published", "count", len(published))
	}
	if retries > 0 {
		// Um único registro por lote: com o broker fora do ar, todos falham juntos. O
		// motivo de cada evento fica no banco.
		d.logger.Warn("publish failed, will retry", "count", retries, "error", lastFailure)
	}
	return errors.Join(errs...)
}

// backoff dobra a espera a cada tentativa, até maxBackoff. A metade aleatória evita
// que todos os eventos sejam tentados de novo ao mesmo tempo.
func backoff(attempts int) time.Duration {
	d := maxBackoff
	if shift := max(attempts-1, 0); shift < 6 { // 2^6 s já passa de maxBackoff
		d = min(minBackoff<<shift, maxBackoff)
	}
	return d/2 + rand.N(d/2+1) //nolint:gosec // não é uso criptográfico
}
