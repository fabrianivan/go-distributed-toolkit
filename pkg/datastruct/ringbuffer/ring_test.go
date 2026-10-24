package ringbuffer

import (
	"testing"
)

func TestRingBuffer(t *testing.T) {
	rb := New[int](3)

	_ = rb.Push(10)
	_ = rb.Push(20)
	_ = rb.Push(30)

	err := rb.Push(40)
	if err != ErrFull {
		t.Fatalf("expected ErrFull, got %v", err)
	}

	val, err := rb.Pop()
	if err != nil || val != 10 {
		t.Fatalf("expected 10, got %d", val)
	}

	_ = rb.Push(40)
	if rb.Size() != 3 {
		t.Fatalf("expected size 3, got %d", rb.Size())
	}
}
