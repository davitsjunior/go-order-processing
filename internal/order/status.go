package order

import (
	"errors"
	"fmt"
	"slices"
)

type Status string

const (
	StatusCreated    Status = "CRIADO"
	StatusProcessing Status = "PROCESSANDO"
	StatusProcessed  Status = "PROCESSADO"
	// StatusFailed é uma evolução: não consta do desafio original. Sem ele, um
	// pedido com falha definitiva ficaria em PROCESSANDO para sempre.
	StatusFailed Status = "FALHOU"
)

// ErrInvalidTransition indica uma mudança de estado não permitida.
var ErrInvalidTransition = errors.New("invalid status transition")

// transitions lista as únicas mudanças permitidas. Um estado ausente é final.
var transitions = map[Status][]Status{
	StatusCreated:    {StatusProcessing},
	StatusProcessing: {StatusProcessed, StatusFailed},
}

// CanTransitionTo informa se a mudança de s para next é permitida.
func (s Status) CanTransitionTo(next Status) bool {
	return slices.Contains(transitions[s], next)
}

// TransitionTo muda o estado do pedido. Se a mudança não for permitida, retorna
// ErrInvalidTransition e não altera o pedido.
//
// A verificação vale só para esta cópia em memória. Entre processos
// concorrentes, a proteção precisa estar também na atualização do banco.
func (o *Order) TransitionTo(next Status) error {
	if !o.Status.CanTransitionTo(next) {
		return fmt.Errorf("%w: from %q to %q", ErrInvalidTransition, o.Status, next)
	}
	o.Status = next
	return nil
}
