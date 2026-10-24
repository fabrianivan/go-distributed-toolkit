package circuitbreaker

import (
	"errors"
	"sync"
	"time"
)

var ErrBreakerOpen = errors.New("circuitbreaker: breaker is open")

type State string

const (
	Closed   State = "CLOSED"
	HalfOpen State = "HALF_OPEN"
	Open     State = "OPEN"
)

type Options struct {
	FailureThreshold uint32
	SuccessThreshold uint32
	Timeout          time.Duration
}

type Breaker struct {
	mu           sync.RWMutex
	state        State
	failures     uint32
	successes    uint32
	options      Options
	lastChanged  time.Time
}

func New(opts Options) *Breaker {
	if opts.FailureThreshold == 0 {
		opts.FailureThreshold = 5
	}
	if opts.SuccessThreshold == 0 {
		opts.SuccessThreshold = 2
	}
	if opts.Timeout == 0 {
		opts.Timeout = 10 * time.Second
	}

	return &Breaker{
		state:       Closed,
		options:     opts,
		lastChanged: time.Now(),
	}
}

func (b *Breaker) Execute(fn func() error) error {
	if err := b.beforeCall(); err != nil {
		return err
	}

	err := fn()
	b.afterCall(err)
	return err
}

func (b *Breaker) beforeCall() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	if b.state == Open {
		if now.Sub(b.lastChanged) > b.options.Timeout {
			b.state = HalfOpen
			b.successes = 0
			b.lastChanged = now
			return nil
		}
		return ErrBreakerOpen
	}
	return nil
}

func (b *Breaker) afterCall(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	if err != nil {
		b.failures++
		b.successes = 0
		if b.state == HalfOpen || b.failures >= b.options.FailureThreshold {
			b.state = Open
			b.lastChanged = now
		}
	} else {
		if b.state == HalfOpen {
			b.successes++
			if b.successes >= b.options.SuccessThreshold {
				b.state = Closed
				b.failures = 0
				b.lastChanged = now
			}
		} else if b.state == Closed {
			b.failures = 0
		}
	}
}

func (b *Breaker) State() State {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.state
}
