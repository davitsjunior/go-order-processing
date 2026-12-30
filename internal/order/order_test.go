package order

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"
)

func TestNew(t *testing.T) {
	now := time.Date(2026, 12, 30, 9, 0, 0, 123_456_789, time.FixedZone("BRT", -3*60*60))

	o, err := New("  Teclado mecânico ", 2, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	id, err := uuid.Parse(o.ID)
	if err != nil {
		t.Fatalf("invalid ID %q: %v", o.ID, err)
	}
	if version := id[6] >> 4; version != 7 {
		t.Errorf("UUID version = %d, want 7", version)
	}

	want := Order{
		ID:        o.ID,
		Product:   "Teclado mecânico",
		Quantity:  2,
		Status:    "CRIADO",
		CreatedAt: time.Date(2026, 12, 30, 12, 0, 0, 123_000_000, time.UTC),
	}
	if o != want {
		t.Errorf("order = %+v, want %+v", o, want)
	}
}

func TestNewGeneratesDistinctIDs(t *testing.T) {
	now := time.Now()
	a, errA := New("Mouse", 1, now)
	b, errB := New("Mouse", 1, now)
	if err := errors.Join(errA, errB); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if a.ID == b.ID {
		t.Errorf("both orders have ID %q", a.ID)
	}
}

func TestNewValidation(t *testing.T) {
	tests := []struct {
		name     string
		product  string
		quantity int
		invalid  []string // campos recusados; vazio significa pedido válido
	}{
		{"minimum values", "A", 1, nil},
		// "ç" ocupa 2 bytes: o limite deve contar caracteres.
		{"maximum values", strings.Repeat("ç", MaxProductLength), MaxQuantity, nil},
		{"spaces do not count", " " + strings.Repeat("a", MaxProductLength) + " ", 1, nil},
		{"empty product", "", 1, []string{"product"}},
		{"blank product", " \t\n", 1, []string{"product"}},
		{"product too long", strings.Repeat("a", MaxProductLength+1), 1, []string{"product"}},
		{"zero quantity", "A", 0, []string{"quantity"}},
		{"negative quantity", "A", -1, []string{"quantity"}},
		{"quantity too large", "A", MaxQuantity + 1, []string{"quantity"}},
		{"all fields invalid", "", 0, []string{"product", "quantity"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			o, err := New(tc.product, tc.quantity, time.Now())

			if tc.invalid == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			var validationErr *ValidationError
			if !errors.As(err, &validationErr) {
				t.Fatalf("error = %v, want *ValidationError", err)
			}
			var got []string
			for _, f := range validationErr.Fields {
				got = append(got, f.Field)
				if !strings.Contains(err.Error(), f.Field+" "+f.Message) {
					t.Errorf("message %q does not mention %+v", err.Error(), f)
				}
			}
			if !slices.Equal(got, tc.invalid) {
				t.Errorf("invalid fields = %v, want %v", got, tc.invalid)
			}
			if o != (Order{}) {
				t.Errorf("order = %+v, want zero value", o)
			}
		})
	}
}
