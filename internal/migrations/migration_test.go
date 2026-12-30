package migrations

import (
	"context"
	"slices"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

func noop(context.Context, *mongo.Database) error { return nil }

func versions(list []Migration) []int {
	var result []int
	for _, m := range list {
		result = append(result, m.Version)
	}
	return result
}

func TestAllIsValid(t *testing.T) {
	if _, err := sorted(All()); err != nil {
		t.Errorf("All() is invalid: %v", err)
	}
}

func TestSortedRejectsInvalid(t *testing.T) {
	tests := map[string][]Migration{
		"zero version":      {{Version: 0, Name: "a", Up: noop}},
		"missing name":      {{Version: 1, Up: noop}},
		"missing up":        {{Version: 1, Name: "a"}},
		"duplicate version": {{Version: 1, Name: "a", Up: noop}, {Version: 1, Name: "b", Up: noop}},
	}
	for name, list := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := sorted(list); err == nil {
				t.Error("sorted() expected error")
			}
		})
	}
}

func TestPending(t *testing.T) {
	list := []Migration{{Version: 1, Name: "a", Up: noop}, {Version: 2, Name: "b", Up: noop}, {Version: 3, Name: "c", Up: noop}}
	applied := func(name string) record { return record{Name: name, Status: StatusApplied} }

	tests := map[string]struct {
		history map[int]record
		want    []int
		wantErr string
	}{
		"empty history":        {want: []int{1, 2, 3}},
		"partially applied":    {history: map[int]record{1: applied("a")}, want: []int{2, 3}},
		"all applied":          {history: map[int]record{1: applied("a"), 2: applied("b"), 3: applied("c")}},
		"failed is retried":    {history: map[int]record{1: applied("a"), 2: {Name: "b", Status: StatusFailed}}, want: []int{2, 3}},
		"crashed is retried":   {history: map[int]record{1: {Name: "a", Status: StatusRunning}}, want: []int{1, 2, 3}},
		"database is newer":    {history: map[int]record{1: applied("a"), 2: applied("b"), 3: applied("c"), 4: applied("d")}},
		"renamed migration":    {history: map[int]record{1: applied("other")}, wantErr: `"other" in the database`},
		"out of order version": {history: map[int]record{1: applied("a"), 3: applied("c")}, wantErr: "older than the last applied"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := pending(list, tt.history)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("pending() error = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("pending() unexpected error: %v", err)
			}
			if g := versions(got); !slices.Equal(g, tt.want) {
				t.Errorf("pending() = %v, want %v", g, tt.want)
			}
		})
	}
}
