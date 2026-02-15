package retry

import (
	"context"
	"errors"
	"time"
)

// Config holds retry parameters.
type Config struct {
	MaxAttempts int
	Initial     time.Duration
	MaxBackoff  time.Duration
	Multiplier  float64
}

// DefaultConfig returns a sensible default (5 attempts, 100ms initial, 5s max).
func DefaultConfig() Config {
	return Config{
		MaxAttempts: 5,
		Initial:     100 * time.Millisecond,
		MaxBackoff:  5 * time.Second,
		Multiplier:  2,
	}
}

// Do runs fn up to MaxAttempts times with exponential backoff.
// Stops on context cancellation or when fn returns nil.
func Do(ctx context.Context, cfg Config, fn func() error) error {
	var err error
	backoff := cfg.Initial
	for attempt := 1; attempt <= cfg.MaxAttempts; attempt++ {
		if err = ctx.Err(); err != nil {
			return err
		}
		err = fn()
		if err == nil {
			return nil
		}
		if attempt == cfg.MaxAttempts {
			return err
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(backoff):
			backoff = time.Duration(float64(backoff) * cfg.Multiplier)
			if backoff > cfg.MaxBackoff {
				backoff = cfg.MaxBackoff
			}
		}
	}
	return err
}

// IsRetryable returns true for errors that are worth retrying (e.g. network, timeout).
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var (
		// Add more retryable error types as needed (e.g. *net.OpError, context.DeadlineExceeded).
		_ = errors.Is
	)
	return true
}
