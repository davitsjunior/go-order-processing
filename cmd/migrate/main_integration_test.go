//go:build integration

package main

import (
	"strings"
	"testing"

	"github.com/davitsjunior/go-order-processing/internal/mongotest"
)

func TestUpThenStatus(t *testing.T) {
	env := map[string]string{"MONGO_URI": mongotest.URI(t), "MONGO_DATABASE": "cmd_migrate"}
	getenv := func(key string) string { return env[key] }
	status := func() string {
		t.Helper()
		var out strings.Builder
		if err := run(t.Context(), []string{"status"}, getenv, &out); err != nil {
			t.Fatalf("status: %v", err)
		}
		return out.String()
	}

	if got := status(); !strings.Contains(got, "pending") {
		t.Errorf("status before up:\n%s", got)
	}
	var log strings.Builder
	if err := run(t.Context(), []string{"up"}, getenv, &log); err != nil {
		t.Fatalf("up: %v", err)
	}
	if got := status(); !strings.Contains(got, "create_orders") || !strings.Contains(got, "applied") || strings.Contains(got, "pending") {
		t.Errorf("status after up:\n%s", got)
	}
}
