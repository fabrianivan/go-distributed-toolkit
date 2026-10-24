package circuitbreaker

import (
	"errors"
	"testing"
	"time"
)

func TestBreakerLifecycle(t *testing.T) {
	cb := New(Options{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		Timeout:          50 * time.Millisecond,
	})

	failErr := errors.New("upstream failed")

	_ = cb.Execute(func() error { return failErr })
	if cb.State() != Closed {
		t.Fatalf("expected Closed, got %s", cb.State())
	}

	_ = cb.Execute(func() error { return failErr })
	if cb.State() != Open {
		t.Fatalf("expected Open, got %s", cb.State())
	}

	err := cb.Execute(func() error { return nil })
	if !errors.Is(err, ErrBreakerOpen) {
		t.Fatalf("expected ErrBreakerOpen, got %v", err)
	}

	time.Sleep(60 * time.Millisecond)

	_ = cb.Execute(func() error { return nil })
	if cb.State() != HalfOpen {
		t.Fatalf("expected HalfOpen, got %s", cb.State())
	}

	_ = cb.Execute(func() error { return nil })
	if cb.State() != Closed {
		t.Fatalf("expected Closed after recovery, got %s", cb.State())
	}
}
