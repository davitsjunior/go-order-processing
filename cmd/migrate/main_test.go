package main

import (
	"errors"
	"io"
	"strings"
	"testing"
)

func TestRunRejectsInvalidArguments(t *testing.T) {
	for _, args := range [][]string{nil, {"down"}, {"up", "extra"}} {
		if err := run(t.Context(), args, func(string) string { return "" }, io.Discard); !errors.Is(err, errUsage) {
			t.Errorf("run(%v) = %v, want %v", args, err, errUsage)
		}
	}
}

func TestRunRequiresMongoURI(t *testing.T) {
	err := run(t.Context(), []string{"up"}, func(string) string { return "" }, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "MONGO_URI") {
		t.Errorf("run() = %v, want error mentioning MONGO_URI", err)
	}
}
