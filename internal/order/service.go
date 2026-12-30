package order

import (
	"context"
	"fmt"
	"time"
)

// Store é o que o caso de uso precisa da persistência. A implementação fica em
// outro pacote, para que as regras não dependam do banco.
type Store interface {
	// Create grava o pedido e o evento juntos: ou ambos, ou nenhum.
	Create(ctx context.Context, o Order, event CreatedEvent) error
}

// Service reúne os casos de uso de pedidos.
type Service struct {
	store Store
	now   func() time.Time
}

// NewService cria um Service.
func NewService(store Store) *Service {
	return &Service{store: store, now: time.Now}
}

// Create valida e registra um pedido, junto com o evento que pede seu
// processamento. Dados inválidos resultam em *ValidationError.
func (s *Service) Create(ctx context.Context, product string, quantity int) (Order, error) {
	o, err := New(product, quantity, s.now())
	if err != nil {
		return Order{}, err
	}
	if err := s.store.Create(ctx, o, newCreatedEvent(o)); err != nil {
		return Order{}, fmt.Errorf("store order: %w", err)
	}
	return o, nil
}
