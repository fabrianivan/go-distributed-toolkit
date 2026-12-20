package retry

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"time"
)

var ErrMaxRetriesExceeded = errors.New("retry: max retry attempts exceeded")

type BackoffStrategy int

const (
	BackoffConstant BackoffStrategy = iota
	BackoffLinear
	BackoffExponential
)

type Config struct {
	MaxAttempts   int
	InitialDelay  time.Duration
	MaxDelay      time.Duration
	Multiplier    float64
	Strategy      BackoffStrategy
	Jitter        bool
	RetryableFunc func(err error) bool
}

func DefaultConfig() Config {
	return Config{
		MaxAttempts:  3,
		InitialDelay: 50 * time.Millisecond,
		MaxDelay:     2 * time.Second,
		Multiplier:   2.0,
		Strategy:     BackoffExponential,
		Jitter:       true,
		RetryableFunc: func(err error) bool {
			return true
		},
	}
}

func Do(ctx context.Context, cfg Config, op func(ctx context.Context) error) error {
	var lastErr error

	if cfg.MaxAttempts < 1 {
		cfg.MaxAttempts = 1
	}

	for attempt := 1; attempt <= cfg.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := op(ctx)
		if err == nil {
			return nil
		}
		lastErr = err

		if cfg.RetryableFunc != nil && !cfg.RetryableFunc(err) {
			return err
		}

		if attempt == cfg.MaxAttempts {
			break
		}

		delay := calculateDelay(cfg, attempt)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}

	return errors.Join(ErrMaxRetriesExceeded, lastErr)
}

func calculateDelay(cfg Config, attempt int) time.Duration {
	var delay time.Duration

	switch cfg.Strategy {
	case BackoffConstant:
		delay = cfg.InitialDelay
	case BackoffLinear:
		delay = cfg.InitialDelay * time.Duration(attempt)
	case BackoffExponential:
		mult := math.Pow(cfg.Multiplier, float64(attempt-1))
		delay = time.Duration(float64(cfg.InitialDelay) * mult)
	}

	// A zero MaxDelay means no cap.
	if cfg.MaxDelay > 0 && delay > cfg.MaxDelay {
		delay = cfg.MaxDelay
	}

	if cfg.Jitter && delay > 0 {
		jitterFactor := rand.Float64()
		delay = time.Duration(float64(delay) * (0.5 + 0.5*jitterFactor))
	}

	return delay
}
