package eventbus

import (
	"context"
	"sync"
	"testing"
)

func TestEventBus(t *testing.T) {
	bus := New[string]()
	var wg sync.WaitGroup
	var received []string
	var mu sync.Mutex

	wg.Add(2)
	bus.Subscribe("order.created", func(ctx context.Context, p string) {
		mu.Lock()
		received = append(received, p)
		mu.Unlock()
		wg.Done()
	})

	bus.Subscribe("order.*", func(ctx context.Context, p string) {
		mu.Lock()
		received = append(received, p)
		mu.Unlock()
		wg.Done()
	})

	bus.Publish(context.Background(), "order.created", "Order #12345")
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 {
		t.Fatalf("expected 2 received events, got %d", len(received))
	}
}
