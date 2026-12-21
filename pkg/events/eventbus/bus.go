package eventbus

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
)

type Handler[T any] func(ctx context.Context, payload T)

type subscription[T any] struct {
	id      uint64
	handler Handler[T]
}

type Bus[T any] struct {
	mu          sync.RWMutex
	subscribers map[string][]subscription[T]
	nextID      atomic.Uint64
	closed      atomic.Bool
}

func New[T any]() *Bus[T] {
	return &Bus[T]{
		subscribers: make(map[string][]subscription[T]),
	}
}

func (b *Bus[T]) Subscribe(topic string, handler Handler[T]) func() {
	b.mu.Lock()
	defer b.mu.Unlock()

	id := b.nextID.Add(1)
	b.subscribers[topic] = append(b.subscribers[topic], subscription[T]{id: id, handler: handler})

	return func() {
		b.unsubscribe(topic, id)
	}
}

// unsubscribe removes the subscription with the given id. Functions are not
// comparable in Go, so each subscription is identified by an id instead.
func (b *Bus[T]) unsubscribe(topic string, id uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()

	subs := b.subscribers[topic]
	for i, s := range subs {
		if s.id == id {
			b.subscribers[topic] = append(subs[:i], subs[i+1:]...)
			break
		}
	}
}

func (b *Bus[T]) Publish(ctx context.Context, topic string, payload T) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for subTopic, subs := range b.subscribers {
		if matchTopic(subTopic, topic) {
			for _, s := range subs {
				go s.handler(ctx, payload)
			}
		}
	}
}

func matchTopic(pattern, topic string) bool {
	if pattern == "*" || pattern == topic {
		return true
	}
	if strings.HasSuffix(pattern, ".*") {
		// "order.*" matches "order.created" but not "orders.created".
		prefix := strings.TrimSuffix(pattern, "*")
		return strings.HasPrefix(topic, prefix)
	}
	return false
}
