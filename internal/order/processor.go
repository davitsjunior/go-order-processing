package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const (
	// processingTime é a duração do trabalho simulado, definida pelo desafio.
	processingTime = 2 * time.Second
	// maxFailures é quantas vezes o trabalho pode falhar antes de o pedido virar FALHOU.
	maxFailures = 3
)

var (
	// ErrNotFound indica que o pedido não existe.
	ErrNotFound = errors.New("order not found")
	// ErrUnprocessable indica uma mensagem que não deve ser tentada de novo: ou é
	// inválida, ou o pedido falhou em definitivo.
	ErrUnprocessable = errors.New("unprocessable message")

	errTakenOver = errors.New("order taken over by another worker")
)

// Claim é o resultado de tentar assumir um pedido.
type Claim struct {
	// Attempt é o número desta tentativa, maior que o de todas as anteriores. Zero indica
	// que o pedido não foi assumido, por já estar em um estado final.
	Attempt int
	// Failures é quantas vezes o trabalho deste pedido já falhou. Ao contrário de Attempt,
	// não aumenta quando um Worker cai ou o banco sai do ar.
	Failures int
	Status   Status
}

// Failure descreve uma falha do trabalho e o estado em que ela deixa o pedido.
type Failure struct {
	Failures int // total, incluindo esta
	Status   Status
	Reason   string
}

// ProcessingStore é o que o processamento precisa da persistência. Cada método é uma
// única operação atômica: vários Workers podem disputar o mesmo pedido.
type ProcessingStore interface {
	// StartProcessing muda o pedido de CRIADO ou PROCESSANDO para PROCESSANDO. Não altera
	// um pedido em estado final, e retorna ErrNotFound se ele não existir.
	StartProcessing(ctx context.Context, orderID string) (Claim, error)
	// FinishProcessing muda o pedido para PROCESSADO. Retorna false, sem alterá-lo, se
	// attempt não for mais a tentativa atual.
	FinishProcessing(ctx context.Context, orderID string, attempt int) (bool, error)
	// RecordFailure grava a falha no pedido. Retorna false, sem alterá-lo, se attempt não
	// for mais a tentativa atual.
	RecordFailure(ctx context.Context, orderID string, attempt int, failure Failure) (bool, error)
}

// Processor processa os pedidos recebidos do broker.
type Processor struct {
	store  ProcessingStore
	work   func(ctx context.Context) error
	logger *slog.Logger
}

// NewProcessor cria um Processor.
func NewProcessor(store ProcessingStore, logger *slog.Logger) *Processor {
	return &Processor{store: store, work: simulateWork, logger: logger}
}

// Handle processa uma mensagem CreatedEvent em JSON. Mensagens inválidas, pedidos
// inexistentes e pedidos em FALHOU resultam em ErrUnprocessable; os demais erros são
// temporários, e a mesma mensagem deve ser entregue de novo.
func (p *Processor) Handle(ctx context.Context, message []byte) error {
	event, err := decodeCreatedEvent(message)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnprocessable, err)
	}
	logger := p.logger.With("order_id", event.OrderID, "event_id", event.EventID)

	// Um pedido em PROCESSANDO é retomado: ou o Worker anterior caiu, ou perdeu a
	// partição. Neste caso, o número da tentativa o impede de concluir.
	claim, err := p.store.StartProcessing(ctx, event.OrderID)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %w", ErrUnprocessable, err)
	}
	if err != nil {
		return fmt.Errorf("start processing: %w", err)
	}
	if claim.Attempt == 0 {
		if claim.Status == StatusFailed {
			// O Worker pode ter caído antes de a mensagem chegar à DLQ. Rejeitá-la de novo
			// pode duplicá-la, mas ignorá-la poderia perdê-la.
			return fmt.Errorf("%w: order already failed", ErrUnprocessable)
		}
		logger.Info("order already concluded, message ignored")
		return nil
	}
	logger = logger.With("attempt", claim.Attempt)
	if claim.Attempt > 1 {
		logger.Warn("resuming order", "failures", claim.Failures)
	}

	if err := p.work(ctx); err != nil {
		if ctx.Err() != nil {
			// O prazo acabou, talvez por lentidão do banco: não é culpa do pedido.
			return fmt.Errorf("process order: %w", err)
		}
		return p.fail(ctx, event.OrderID, claim, err)
	}

	finished, err := p.store.FinishProcessing(ctx, event.OrderID, claim.Attempt)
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

// fail grava a falha do trabalho e sempre retorna um erro: temporário enquanto houver
// tentativas, ErrUnprocessable na última.
func (p *Processor) fail(ctx context.Context, orderID string, claim Claim, cause error) error {
	failure := Failure{Failures: claim.Failures + 1, Status: StatusProcessing, Reason: cause.Error()}
	if failure.Failures >= maxFailures {
		failure.Status = StatusFailed
	}
	recorded, err := p.store.RecordFailure(ctx, orderID, claim.Attempt, failure)
	if err != nil {
		return fmt.Errorf("record failure: %w (cause: %w)", err, cause)
	}
	if !recorded {
		return errTakenOver
	}
	err = fmt.Errorf("process order (failure %d of %d): %w", failure.Failures, maxFailures, cause)
	if failure.Status == StatusFailed {
		return fmt.Errorf("%w: %w", ErrUnprocessable, err)
	}
	return err
}

// simulateWork simula o processamento. Ao contrário de time.Sleep, respeita o prazo de ctx.
func simulateWork(ctx context.Context) error {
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
