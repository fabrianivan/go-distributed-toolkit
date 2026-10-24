package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRetrySuccess(t *testing.T) {
	attempts := 0
	cfg := DefaultConfig()
	cfg.InitialDelay = 5 * time.Millisecond

	err := Do(context.Background(), cfg, func(ctx context.Context) error {
		attempts++
		if attempts < 3 {
			return errors.New("temporary blip")
		}
		return nil
	})

	if err != nil {
		t.Fatalf("expected operation to eventually succeed, got: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts)
	}
}
