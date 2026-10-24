package eventbus

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
)

type Handler[T any] func(ctx context.Context, payload T)

type Bus[T any] struct {
	mu          sync.RWMutex
	subscribers map[string][]Handler[T]
	closed      atomic.Bool
}

func New[T any]() *Bus[T] {
	return &Bus[T]{
		subscribers: make(map[string][]Handler[T]),
	}
}

func (b *Bus[T]) Subscribe(topic string, handler Handler[T]) func() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.subscribers[topic] = append(b.subscribers[topic], handler)

	return func() {
		b.unsubscribe(topic, handler)
	}
}

func (b *Bus[T]) unsubscribe(topic string, handler Handler[T]) {
	b.mu.Lock()
	defer b.mu.Unlock()

	handlers := b.subscribers[topic]
	for i, h := range handlers {
		// Compare via slice address
		if &h == &handler {
			b.subscribers[topic] = append(handlers[:i], handlers[i+1:]...)
			break
		}
	}
}

func (b *Bus[T]) Publish(ctx context.Context, topic string, payload T) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for subTopic, handlers := range b.subscribers {
		if matchTopic(subTopic, topic) {
			for _, h := range handlers {
				go h(ctx, payload)
			}
		}
	}
}

func matchTopic(pattern, topic string) bool {
	if pattern == "*" || pattern == topic {
		return true
	}
	if strings.HasSuffix(pattern, ".*") {
		prefix := strings.TrimSuffix(pattern, ".*")
		return strings.HasPrefix(topic, prefix)
	}
	return false
}
