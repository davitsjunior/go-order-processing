package kafka

import (
	"testing"
	"time"
)

func TestRetryDelayGrowsUpToLimit(t *testing.T) {
	for failures, full := range map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second, 4: 8 * time.Second,
		5: 10 * time.Second, 10: 10 * time.Second, 1000: 10 * time.Second,
	} {
		seen := map[time.Duration]bool{}
		for range 100 {
			got := retryDelay(failures)
			if got < full/2 || got > full {
				t.Fatalf("retryDelay(%d) = %v, want between %v and %v", failures, got, full/2, full)
			}
			seen[got] = true
		}
		if len(seen) < 2 {
			t.Errorf("retryDelay(%d) is always the same", failures)
		}
	}
}
