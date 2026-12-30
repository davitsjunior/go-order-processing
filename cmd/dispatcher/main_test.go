package main

import (
	"io"
	"strings"
	"testing"
)

func TestRunRejectsInvalidConfig(t *testing.T) {
	err := run(t.Context(), func(string) string { return "" }, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "KAFKA_BROKERS") {
		t.Errorf("run() = %v, want an error about KAFKA_BROKERS", err)
	}
}
