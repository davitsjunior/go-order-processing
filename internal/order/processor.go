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

	errTakenOver = errors.New("order taken over by another worker")
)

// ProcessingStore é o que o processamento precisa da persistência. Cada método é uma
// única operação atômica: vários Workers podem disputar o mesmo pedido.
type ProcessingStore interface {
	// StartProcessing muda o pedido de CRIADO ou PROCESSANDO para PROCESSANDO e retorna
	// o número desta tentativa, maior que o de todas as anteriores. Retorna false se o
	// pedido já foi concluído, e ErrNotFound se ele não existir.
	StartProcessing(ctx context.Context, orderID string) (attempt int, started bool, err error)
	// FinishProcessing muda o pedido para PROCESSADO. Retorna false, sem alterá-lo, se
	// attempt não for mais a tentativa atual.
	FinishProcessing(ctx context.Context, orderID string, attempt int) (bool, error)
}

// Processor processa os pedidos recebidos do broker.
type Processor struct {
	store  ProcessingStore
	logger *slog.Logger
}

// NewProcessor cria um Processor.
func NewProcessor(store ProcessingStore, logger *slog.Logger) *Processor {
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

	// Um pedido em PROCESSANDO é retomado: ou o Worker anterior caiu, ou perdeu a
	// partição. Neste caso, o número da tentativa o impede de concluir.
	attempt, started, err := p.store.StartProcessing(ctx, event.OrderID)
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
	logger = logger.With("attempt", attempt)
	if attempt > 1 {
		logger.Warn("resuming interrupted order")
	}

	if err := work(ctx); err != nil {
		return fmt.Errorf("process order: %w", err)
	}

	finished, err := p.store.FinishProcessing(ctx, event.OrderID, attempt)
	if err != nil {
		return fmt.Errorf("finish processing: %w", err)
	}
	if !finished {
		// Não é sucesso: quem assumiu ainda pode cair. A mensagem só pode ser confirmada
		// quando o pedido estiver concluído, o que a nova tentativa verifica.
		return errTakenOver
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
