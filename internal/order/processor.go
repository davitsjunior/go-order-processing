package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// processingTime é a duração do trabalho simulado, definida pelo desafio.
const processingTime = 2 * time.Second

var (
	// ErrNotFound indica que o pedido não existe.
	ErrNotFound = errors.New("order not found")
	// ErrUnprocessable indica uma mensagem que nunca poderá ser processada: repetir
	// não resolve.
	ErrUnprocessable = errors.New("unprocessable message")
)

// StatusStore é o que o processamento precisa da persistência.
type StatusStore interface {
	// UpdateStatus muda o estado para to somente se o atual estiver em from, em uma
	// única operação. Retorna false se não estiver, e ErrNotFound se o pedido não
	// existir.
	UpdateStatus(ctx context.Context, orderID string, to Status, from ...Status) (bool, error)
}

// Processor processa os pedidos recebidos do broker.
type Processor struct {
	store  StatusStore
	logger *slog.Logger
}

// NewProcessor cria um Processor.
func NewProcessor(store StatusStore, logger *slog.Logger) *Processor {
	return &Processor{store: store, logger: logger}
}

// Handle processa uma mensagem CreatedEvent em JSON. Mensagens inválidas e pedidos
// inexistentes resultam em ErrUnprocessable; os demais erros são temporários, e a
// mesma mensagem pode ser entregue de novo.
func (p *Processor) Handle(ctx context.Context, message []byte) error {
	event, err := decodeCreatedEvent(message)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnprocessable, err)
	}
	logger := p.logger.With("order_id", event.OrderID, "event_id", event.EventID)

	// PROCESSANDO também é aceito: se um Worker cair no meio, a mensagem volta e o
	// pedido precisa ser retomado.
	started, err := p.store.UpdateStatus(ctx, event.OrderID, StatusProcessing, StatusCreated, StatusProcessing)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %w", ErrUnprocessable, err)
	}
	if err != nil {
		return fmt.Errorf("start processing: %w", err)
	}
	if !started {
		logger.Info("order already concluded, message ignored")
		return nil
	}

	if err := work(ctx); err != nil {
		return fmt.Errorf("process order: %w", err)
	}

	finished, err := p.store.UpdateStatus(ctx, event.OrderID, StatusProcessed, StatusProcessing)
	if err != nil {
		return fmt.Errorf("finish processing: %w", err)
	}
	if !finished {
		logger.Info("order concluded by another worker")
		return nil
	}
	logger.Info("order processed")
	return nil
}

// work simula o processamento. Ao contrário de time.Sleep, respeita o prazo de ctx.
func work(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(processingTime):
		return nil
	}
}

func decodeCreatedEvent(message []byte) (CreatedEvent, error) {
	var event CreatedEvent
	if err := json.Unmarshal(message, &event); err != nil {
		return CreatedEvent{}, fmt.Errorf("decode message: %w", err)
	}
	if event.OrderID == "" {
		return CreatedEvent{}, errors.New("order_id is required")
	}
	if event.Status != StatusProcessing {
		return CreatedEvent{}, fmt.Errorf("unexpected status %q", event.Status)
	}
	return event, nil
}
