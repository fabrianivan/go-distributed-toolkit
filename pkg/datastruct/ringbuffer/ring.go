package ringbuffer

import (
	"errors"
	"sync"
)

var (
	ErrFull  = errors.New("ringbuffer: buffer is full")
	ErrEmpty = errors.New("ringbuffer: buffer is empty")
)

type RingBuffer[T any] struct {
	mu       sync.Mutex
	data     []T
	capacity int
	head     int
	tail     int
	count    int
}

func New[T any](capacity int) *RingBuffer[T] {
	if capacity <= 0 {
		capacity = 64
	}
	return &RingBuffer[T]{
		data:     make([]T, capacity),
		capacity: capacity,
	}
}

func (r *RingBuffer[T]) Push(item T) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.count == r.capacity {
		return ErrFull
	}

	r.data[r.tail] = item
	r.tail = (r.tail + 1) % r.capacity
	r.count++
	return nil
}

func (r *RingBuffer[T]) Pop() (T, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var zero T
	if r.count == 0 {
		return zero, ErrEmpty
	}

	item := r.data[r.head]
	r.head = (r.head + 1) % r.capacity
	r.count--
	return item, nil
}

func (r *RingBuffer[T]) Size() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.count
}
