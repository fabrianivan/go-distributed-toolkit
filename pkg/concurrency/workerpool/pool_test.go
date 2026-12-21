package workerpool

import (
	"context"
	"testing"
)

func TestPoolExecution(t *testing.T) {
	pool := NewPool[int, int](4, 20)
	defer pool.Stop()

	ctx := context.Background()
	results := make([]<-chan Result[int], 10)

	for i := 0; i < 10; i++ {
		res, err := pool.Submit(ctx, i, func(ctx context.Context, in int) (int, error) {
			return in * 2, nil
		})
		if err != nil {
			t.Fatalf("failed to submit task: %v", err)
		}
		results[i] = res
	}

	for i, ch := range results {
		res := <-ch
		if res.Err != nil {
			t.Fatalf("task returned unexpected error: %v", res.Err)
		}
		if res.Value != i*2 {
			t.Fatalf("expected %d, got %d", i*2, res.Value)
		}
	}

	if pool.CompletedTasks() != 10 {
		t.Fatalf("expected 10 completed tasks, got %d", pool.CompletedTasks())
	}
}

func BenchmarkPoolThroughput(b *testing.B) {
	pool := NewPool[int, int](8, 1000)
	defer pool.Stop()

	ctx := context.Background()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		ch, err := pool.Submit(ctx, i, func(ctx context.Context, in int) (int, error) {
			return in + 1, nil
		})
		if err == nil {
			<-ch
		}
	}
}

func TestSubmitConcurrentWithStop(t *testing.T) {
	for i := 0; i < 50; i++ {
		pool := NewPool[int, int](2, 1000)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for j := 0; j < 1000; j++ {
				_, _ = pool.Submit(context.Background(), j, func(ctx context.Context, in int) (int, error) {
					return in, nil
				})
			}
		}()
		pool.Stop()
		<-done
	}
}

func TestStopAnswersQueuedTasks(t *testing.T) {
	pool := NewPool[int, int](1, 10)
	block := make(chan struct{})
	first, err := pool.Submit(context.Background(), 0, func(ctx context.Context, in int) (int, error) {
		<-block
		return in, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	queued, err := pool.Submit(context.Background(), 1, func(ctx context.Context, in int) (int, error) {
		return in, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() { close(block) }()
	pool.Stop()
	<-first
	if res := <-queued; res.Err != nil && res.Err != ErrPoolClosed {
		t.Fatalf("unexpected error: %v", res.Err)
	}
}
