package consumer

// Validates: Requirements 5.5, 5.6

import (
	"context"
	"errors"
	"testing"
	"time"

	"gw-consumer/internal/model"

	"pgregory.net/rapid"
)

func TestPropertyClickHouseExponentialBackoff(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		failCount := rapid.IntRange(2, 2).Draw(t, "failCount")
		var delays []time.Duration
		attempt := 0

		err := retryWithBackoffAndSleep(
			context.Background(), 3, 500*time.Millisecond, 60*time.Second,
			func() error {
				attempt++
				if attempt <= failCount {
					return errors.New("mock clickhouse error")
				}
				return nil
			},
			func(d time.Duration) { delays = append(delays, d) },
		)
		if err != nil {
			t.Fatalf("expected success, got: %v", err)
		}
		if len(delays) != failCount {
			t.Fatalf("expected %d delays, got %d", failCount, len(delays))
		}
		if delays[0] != 500*time.Millisecond {
			t.Fatalf("expected first delay 500ms, got %v", delays[0])
		}
		for i := 1; i < len(delays); i++ {
			if delays[i] < delays[i-1]*2 {
				t.Fatalf("delay[%d]=%v < delay[%d]*2=%v", i, delays[i], i-1, delays[i-1]*2)
			}
		}
	})
}

type writerWithHooks struct {
	insertFn     func(ctx context.Context, events []model.PageViewEvent) error
	dlqFn        func(ctx context.Context, failures []model.FailedMessage) error
	maxAttempts  int
	initialDelay time.Duration
	maxDelay     time.Duration
	sleepFn      func(time.Duration)
}

func (w *writerWithHooks) WriteRaw(ctx context.Context, events []model.PageViewEvent) error {
	err := retryWithBackoffAndSleep(ctx, w.maxAttempts, w.initialDelay, w.maxDelay, func() error {
		return w.insertFn(ctx, events)
	}, w.sleepFn)
	if err != nil {
		failures := make([]model.FailedMessage, 0, len(events))
		for range events {
			failures = append(failures, model.FailedMessage{ErrorReason: err.Error(), ErrorTime: time.Now()})
		}
		return w.dlqFn(ctx, failures)
	}
	return nil
}

func TestPropertyExhaustedRetriesGoToDLQ(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		batchSize := rapid.IntRange(1, 20).Draw(t, "batchSize")
		events := make([]model.PageViewEvent, batchSize)
		for i := range events {
			events[i] = model.PageViewEvent{PageID: "page-1", UserID: "user-1", ViewDuration: 10000, Timestamp: time.Now()}
		}

		var dlqReceived []model.FailedMessage
		insertCallCount := 0

		w := &writerWithHooks{
			insertFn: func(ctx context.Context, evts []model.PageViewEvent) error {
				insertCallCount++
				return errors.New("clickhouse unavailable")
			},
			dlqFn: func(ctx context.Context, failures []model.FailedMessage) error {
				dlqReceived = append(dlqReceived, failures...)
				return nil
			},
			maxAttempts:  3,
			initialDelay: time.Millisecond,
			maxDelay:     10 * time.Millisecond,
			sleepFn:      func(d time.Duration) {},
		}

		if err := w.WriteRaw(context.Background(), events); err != nil {
			t.Fatalf("expected nil (DLQ handled error), got: %v", err)
		}
		if insertCallCount != 3 {
			t.Fatalf("expected 3 insert attempts, got %d", insertCallCount)
		}
		if len(dlqReceived) != batchSize {
			t.Fatalf("expected %d DLQ entries, got %d", batchSize, len(dlqReceived))
		}
	})
}
