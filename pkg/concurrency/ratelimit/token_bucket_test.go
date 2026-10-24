package ratelimit

import (
	"context"
	"testing"
	"time"
)

func TestTokenBucket(t *testing.T) {
	tb := NewTokenBucket(3, 10)

	for i := 0; i < 3; i++ {
		if !tb.Allow() {
			t.Fatalf("expected token %d to be allowed", i)
		}
	}

	if tb.Allow() {
		t.Fatal("expected 4th token to be rejected")
	}

	time.Sleep(150 * time.Millisecond)
	if !tb.Allow() {
		t.Fatal("expected refill after wait")
	}
}

func TestTokenBucketWait(t *testing.T) {
	tb := NewTokenBucket(1, 20)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	_ = tb.Allow()
	err := tb.Wait(ctx)
	if err != nil {
		t.Fatalf("expected Wait to succeed, got %v", err)
	}
}
