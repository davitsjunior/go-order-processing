package order

import (
	"errors"
	"testing"
)

// Percorre todas as combinações: uma transição nova só passa se também for
// declarada aqui.
func TestTransitionTo(t *testing.T) {
	all := []Status{StatusCreated, StatusProcessing, StatusProcessed, StatusFailed}
	allowed := map[[2]Status]bool{
		{"CRIADO", "PROCESSANDO"}:     true,
		{"PROCESSANDO", "PROCESSADO"}: true,
		{"PROCESSANDO", "FALHOU"}:     true,
	}

	for _, from := range all {
		for _, to := range all {
			t.Run(string(from)+"->"+string(to), func(t *testing.T) {
				o := Order{Status: from}
				err := o.TransitionTo(to)

				if allowed[[2]Status{from, to}] {
					if err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
					if o.Status != to {
						t.Errorf("status = %q, want %q", o.Status, to)
					}
					return
				}
				if !errors.Is(err, ErrInvalidTransition) {
					t.Errorf("error = %v, want ErrInvalidTransition", err)
				}
				if o.Status != from {
					t.Errorf("rejected transition changed status to %q", o.Status)
				}
			})
		}
	}
}

func TestTransitionToRejectsUnknownStatus(t *testing.T) {
	for _, tc := range [][2]Status{
		{StatusCreated, "OUTRO"},
		{"OUTRO", StatusProcessing},
		{"", StatusCreated},
	} {
		o := Order{Status: tc[0]}
		if err := o.TransitionTo(tc[1]); !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("%q -> %q: error = %v, want ErrInvalidTransition", tc[0], tc[1], err)
		}
	}
}
