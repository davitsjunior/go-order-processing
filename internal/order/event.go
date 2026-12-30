package order

import (
	"time"
	"uuid"
)

// EventTypeCreated identifica o evento de pedido criado.
const EventTypeCreated = "order.created"

// CreatedEvent é a mensagem que pede o processamento de um pedido. As tags JSON
// fazem parte do contrato entre a API e o Worker.
type CreatedEvent struct {
	EventID string `json:"event_id"`
	OrderID string `json:"order_id"`
	// Status é o estado a ser aplicado pelo Worker, como pede o desafio, e não o
	// estado atual do pedido.
	Status    Status    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

func newCreatedEvent(o Order) CreatedEvent {
	return CreatedEvent{
		EventID:   uuid.NewV7().String(),
		OrderID:   o.ID,
		Status:    StatusProcessing,
		CreatedAt: o.CreatedAt,
	}
}
