package retry

import (
	"context"
	"time"
)

// WithBackoff retries fn up to maxAttempts with exponential backoff.
func WithBackoff(ctx context.Context, maxAttempts int, initialDelay, maxDelay time.Duration, fn func() error) error {
	return WithBackoffAndSleep(ctx, maxAttempts, initialDelay, maxDelay, fn, func(d time.Duration) {
		select {
		case <-time.After(d):
		case <-ctx.Done():
		}
	})
}

// WithBackoffAndSleep is the testable version that accepts a custom sleep function.
func WithBackoffAndSleep(
	ctx context.Context,
	maxAttempts int,
	initialDelay, maxDelay time.Duration,
	fn func() error,
	sleepFn func(time.Duration),
) error {
	delay := initialDelay
	var lastErr error
	for range maxAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		lastErr = fn()
		if lastErr == nil {
			return nil
		}
		sleepFn(delay)
		delay *= 2
		if delay > maxDelay {
			delay = maxDelay
		}
	}
	return lastErr
}
