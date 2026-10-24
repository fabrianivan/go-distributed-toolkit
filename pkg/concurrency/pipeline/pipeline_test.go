package pipeline

import (
	"context"
	"testing"
)

func TestPipeline(t *testing.T) {
	ctx := context.Background()

	src := Source(ctx, 1, 2, 3, 4, 5, 6)
	even := Filter(ctx, src, func(n int) bool { return n%2 == 0 })
	doubled := Map(ctx, even, func(n int) int { return n * 10 })

	var results []int
	for res := range doubled {
		results = append(results, res)
	}

	if len(results) != 3 {
		t.Fatalf("expected 3 items, got %d", len(results))
	}
	if results[0] != 20 || results[1] != 40 || results[2] != 60 {
		t.Fatalf("unexpected pipeline outputs: %v", results)
	}
}
