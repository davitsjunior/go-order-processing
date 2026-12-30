// Package migrations evolui a estrutura do MongoDB de forma ordenada e registrada.
package migrations

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Migration é uma mudança versionada do banco.
//
// Up deve ser idempotente: após uma falha no meio, ela é executada de novo desde o
// início. Depois de integrada à main, uma migration não deve ser alterada; correções
// entram como uma nova migration.
type Migration struct {
	Version int
	Name    string
	Up      func(ctx context.Context, db *mongo.Database) error
}

// All retorna as migrations da aplicação. Toda migration nova deve ser incluída aqui.
func All() []Migration {
	return []Migration{
		createOrders,
		createOutbox,
		addOutboxDispatchIndexes,
	}
}

// sorted valida as migrations e retorna uma cópia em ordem de versão.
func sorted(list []Migration) ([]Migration, error) {
	list = slices.Clone(list)
	slices.SortFunc(list, func(a, b Migration) int { return cmp.Compare(a.Version, b.Version) })

	for i, m := range list {
		if m.Version <= 0 || m.Name == "" || m.Up == nil {
			return nil, fmt.Errorf("migration %d (%q): positive version, name and Up are required", m.Version, m.Name)
		}
		if i > 0 && list[i-1].Version == m.Version {
			return nil, fmt.Errorf("duplicate migration version %d: %q and %q", m.Version, list[i-1].Name, m.Name)
		}
	}
	return list, nil
}

// pending compara as migrations do código com o histórico do banco e retorna as que
// faltam aplicar. Divergências que indiquem histórico adulterado são erros.
func pending(list []Migration, history map[int]record) ([]Migration, error) {
	lastApplied := 0
	for version, r := range history {
		if r.Status == StatusApplied {
			lastApplied = max(lastApplied, version)
		}
	}

	var result []Migration
	var errs []error
	for _, m := range list {
		r, found := history[m.Version]
		switch {
		case found && r.Name != m.Name:
			errs = append(errs, fmt.Errorf("migration %d is %q in the code but %q in the database", m.Version, m.Name, r.Name))
		case found && r.Status == StatusApplied:
			// Nada a fazer.
		case m.Version < lastApplied:
			errs = append(errs, fmt.Errorf("migration %d (%q) is older than the last applied version %d; renumber it", m.Version, m.Name, lastApplied))
		default:
			result = append(result, m)
		}
	}
	return result, errors.Join(errs...)
}
