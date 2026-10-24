package lru

import (
	"testing"
)

func TestLRUEviction(t *testing.T) {
	evicted := make(map[string]int)
	c := New[string, int](2, func(k string, v int) {
		evicted[k] = v
	})

	c.Set("a", 1)
	c.Set("b", 2)
	c.Set("c", 3) // "a" should be evicted

	if _, ok := c.Get("a"); ok {
		t.Fatal("expected key 'a' to be evicted")
	}

	if evicted["a"] != 1 {
		t.Fatalf("expected eviction callback for 'a', got %d", evicted["a"])
	}

	if val, ok := c.Get("b"); !ok || val != 2 {
		t.Fatalf("expected 'b' to equal 2, got %d", val)
	}
}
