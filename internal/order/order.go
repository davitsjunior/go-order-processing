// Package order contém as regras de negócio dos pedidos. Não conhece HTTP,
// MongoDB nem Kafka.
package order

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
	"uuid"
)

// Limites definidos pelo projeto; o desafio não os especifica.
const (
	MaxProductLength = 200 // em caracteres, não em bytes
	MaxQuantity      = 10_000
)

// Order é um pedido. Use New para criar um pedido novo e TransitionTo para
// mudar seu estado.
type Order struct {
	ID        string
	Product   string
	Quantity  int
	Status    Status
	CreatedAt time.Time
}

// FieldError descreve o problema de um campo.
type FieldError struct {
	Field   string
	Message string
}

// ValidationError reúne todos os campos inválidos, para que o cliente possa
// corrigi-los de uma só vez.
type ValidationError struct {
	Fields []FieldError
}

func (e *ValidationError) Error() string {
	problems := make([]string, len(e.Fields))
	for i, f := range e.Fields {
		problems[i] = f.Field + " " + f.Message
	}
	return "invalid order: " + strings.Join(problems, "; ")
}

// New valida os dados e cria um pedido no estado CRIADO. Dados inválidos
// resultam em *ValidationError.
func New(product string, quantity int, now time.Time) (Order, error) {
	product = strings.TrimSpace(product)
	if err := validate(product, quantity); err != nil {
		return Order{}, err
	}
	return Order{
		// A versão 7 começa pelo horário: IDs novos ficam próximos no índice.
		ID:       uuid.NewV7().String(),
		Product:  product,
		Quantity: quantity,
		Status:   StatusCreated,
		// O MongoDB guarda milissegundos. Truncar já aqui evita que o valor
		// mude depois de gravado e lido.
		CreatedAt: now.UTC().Truncate(time.Millisecond),
	}, nil
}

func validate(product string, quantity int) error {
	var fields []FieldError
	if product == "" {
		fields = append(fields, FieldError{"product", "is required"})
	} else if utf8.RuneCountInString(product) > MaxProductLength {
		fields = append(fields, FieldError{"product", fmt.Sprintf("must have at most %d characters", MaxProductLength)})
	}
	if quantity < 1 || quantity > MaxQuantity {
		fields = append(fields, FieldError{"quantity", fmt.Sprintf("must be between 1 and %d", MaxQuantity)})
	}
	if len(fields) == 0 {
		// nil literal: um *ValidationError nulo dentro de error não seria nil.
		return nil
	}
	return &ValidationError{Fields: fields}
}
