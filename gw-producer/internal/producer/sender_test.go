package producer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// Validates: Requirements 2.4
func TestPropertyExponentialBackoff(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		failCount := rapid.IntRange(2, 4).Draw(t, "failCount")

		var delays []time.Duration
		var mu sync.Mutex
		attempt := 0

		fn := func() error {
			attempt++
			if attempt <= failCount {
				return errors.New("mock kafka error")
			}
			return nil
		}

		sleepFn := func(d time.Duration) {
			mu.Lock()
			delays = append(delays, d)
			mu.Unlock()
		}

		err := retryWithBackoffAndSleep(context.Background(), 5, 10*time.Millisecond, 1*time.Second, fn, sleepFn)
		if err != nil {
			t.Fatalf("expected success after %d failures, got: %v", failCount, err)
		}
		if len(delays) != failCount {
			t.Fatalf("expected %d delays, got %d", failCount, len(delays))
		}
		for i := 1; i < len(delays); i++ {
			if delays[i] < delays[i-1]*2 {
				t.Fatalf("delay[%d]=%v < delay[%d]*2=%v", i, delays[i], i-1, delays[i-1]*2)
			}
		}
		if delays[0] != 10*time.Millisecond {
			t.Fatalf("first delay expected 10ms, got %v", delays[0])
		}
	})
}

func TestRetrySuccessOnFirstAttempt(t *testing.T) {
	sleepCount := 0
	err := retryWithBackoffAndSleep(context.Background(), 5, 10*time.Millisecond, 1*time.Second,
		func() error { return nil },
		func(d time.Duration) { sleepCount++ },
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if sleepCount != 0 {
		t.Fatalf("expected 0 sleeps, got %d", sleepCount)
	}
}

func TestRetryExhausted(t *testing.T) {
	mockErr := errors.New("persistent error")
	attempts := 0
	err := retryWithBackoffAndSleep(context.Background(), 3, 10*time.Millisecond, 1*time.Second,
		func() error { attempts++; return mockErr },
		func(d time.Duration) {},
	)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts)
	}
}

func TestRetryContextCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	attempts := 0
	err := retryWithBackoffAndSleep(ctx, 5, 10*time.Millisecond, 1*time.Second,
		func() error { attempts++; return errors.New("err") },
		func(d time.Duration) {},
	)
	if err == nil {
		t.Fatal("expected error due to cancelled context")
	}
	if attempts > 1 {
		t.Fatalf("expected at most 1 attempt, got %d", attempts)
	}
}

func TestRetryMaxDelayCap(t *testing.T) {
	var delays []time.Duration
	maxDelay := 25 * time.Millisecond
	_ = retryWithBackoffAndSleep(context.Background(), 5, 10*time.Millisecond, maxDelay,
		func() error { return errors.New("fail") },
		func(d time.Duration) { delays = append(delays, d) },
	)
	for _, d := range delays {
		if d > maxDelay {
			t.Fatalf("delay %v exceeds maxDelay %v", d, maxDelay)
		}
	}
}
