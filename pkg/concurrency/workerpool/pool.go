package workerpool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

var (
	ErrPoolClosed   = errors.New("workerpool: pool is closed")
	ErrQueueFull    = errors.New("workerpool: job queue is full")
)

type Task[T any, R any] struct {
	Input  T
	Exec   func(ctx context.Context, input T) (R, error)
	Result chan Result[R]
}

type Result[R any] struct {
	Value R
	Err   error
}

type Pool[T any, R any] struct {
	numWorkers int
	queueCap   int
	tasksChan  chan Task[T, R]
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	closed     atomic.Bool
	active     atomic.Int64
	completed  atomic.Uint64
}

func NewPool[T any, R any](numWorkers, queueCap int) *Pool[T, R] {
	if numWorkers <= 0 {
		numWorkers = 1
	}
	if queueCap <= 0 {
		queueCap = 100
	}

	ctx, cancel := context.WithCancel(context.Background())
	p := &Pool[T, R]{
		numWorkers: numWorkers,
		queueCap:   queueCap,
		tasksChan:  make(chan Task[T, R], queueCap),
		ctx:        ctx,
		cancel:     cancel,
	}

	p.start()
	return p
}

func (p *Pool[T, R]) start() {
	for i := 0; i < p.numWorkers; i++ {
		p.wg.Add(1)
		go p.worker()
	}
}

func (p *Pool[T, R]) worker() {
	defer p.wg.Done()
	for {
		select {
		case <-p.ctx.Done():
			return
		case task, ok := <-p.tasksChan:
			if !ok {
				return
			}
			p.active.Add(1)
			val, err := task.Exec(p.ctx, task.Input)
			p.active.Add(-1)
			p.completed.Add(1)

			if task.Result != nil {
				task.Result <- Result[R]{Value: val, Err: err}
			}
		}
	}
}

func (p *Pool[T, R]) Submit(ctx context.Context, input T, exec func(ctx context.Context, in T) (R, error)) (<-chan Result[R], error) {
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}

	resChan := make(chan Result[R], 1)
	task := Task[T, R]{
		Input:  input,
		Exec:   exec,
		Result: resChan,
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.ctx.Done():
		return nil, ErrPoolClosed
	case p.tasksChan <- task:
		return resChan, nil
	default:
		return nil, ErrQueueFull
	}
}

func (p *Pool[T, R]) Stop() {
	if p.closed.CompareAndSwap(false, true) {
		p.cancel()
		close(p.tasksChan)
		p.wg.Wait()
	}
}

func (p *Pool[T, R]) CompletedTasks() uint64 {
	return p.completed.Load()
}

func (p *Pool[T, R]) ActiveWorkers() int64 {
	return p.active.Load()
}
