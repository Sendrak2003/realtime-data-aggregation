package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"gw-consumer/internal/model"
	"gw-consumer/internal/retry"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Writer defines the interface for writing events to ClickHouse.
type Writer interface {
	WriteRaw(ctx context.Context, events []model.PageViewEvent) error
	WriteDLQ(ctx context.Context, failures []model.FailedMessage) error
	Close() error
}

const (
	writerMaxAttempts  = 3
	writerInitialDelay = 500 * time.Millisecond
	writerMaxDelay     = 60 * time.Second
)

// ClickHouseWriter writes events to ClickHouse with retry and DLQ support.
type ClickHouseWriter struct {
	conn         driver.Conn
	sleepFn      func(time.Duration)
	maxAttempts  int
	initialDelay time.Duration
	maxDelay     time.Duration
}

func NewClickHouseWriter(conn driver.Conn) *ClickHouseWriter {
	return &ClickHouseWriter{
		conn:         conn,
		sleepFn:      func(d time.Duration) { <-time.After(d) },
		maxAttempts:  writerMaxAttempts,
		initialDelay: writerInitialDelay,
		maxDelay:     writerMaxDelay,
	}
}

func NewClickHouseWriterWithSleep(conn driver.Conn, sleepFn func(time.Duration)) *ClickHouseWriter {
	return &ClickHouseWriter{
		conn:         conn,
		sleepFn:      sleepFn,
		maxAttempts:  writerMaxAttempts,
		initialDelay: writerInitialDelay,
		maxDelay:     writerMaxDelay,
	}
}

// WriteRaw inserts a batch of PageViewEvents into page_views_raw.
// On failure after all retries, the entire batch is sent to DLQ.
func (w *ClickHouseWriter) WriteRaw(ctx context.Context, events []model.PageViewEvent) error {
	err := retry.WithBackoffAndSleep(ctx, w.maxAttempts, w.initialDelay, w.maxDelay, func() error {
		return w.insertRaw(ctx, events)
	}, w.sleepFn)

	if err != nil {
		failures := make([]model.FailedMessage, 0, len(events))
		for _, e := range events {
			raw, _ := json.Marshal(e)
			failures = append(failures, model.FailedMessage{
				RawMessage:  raw,
				ErrorReason: fmt.Sprintf("clickhouse write failed after %d attempts: %v", w.maxAttempts, err),
				ErrorTime:   time.Now(),
			})
		}
		return w.WriteDLQ(ctx, failures)
	}
	return nil
}

func (w *ClickHouseWriter) insertRaw(ctx context.Context, events []model.PageViewEvent) error {
	batch, err := w.conn.PrepareBatch(ctx,
		`INSERT INTO page_views_raw (event_time, page_id, user_id, duration_ms, user_agent, ip_address, region, is_bounce, kafka_offset, kafka_partition)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("prepare batch: %w", err)
	}
	for _, e := range events {
		isBounce := uint8(0)
		if e.IsBounce {
			isBounce = 1
		}
		if err := batch.Append(
			e.Timestamp, e.PageID, e.UserID, uint32(e.ViewDuration),
			e.UserAgent, e.IPAddress, e.Region, isBounce,
			int64(0), int32(0),
		); err != nil {
			return fmt.Errorf("append row: %w", err)
		}
	}
	return batch.Send()
}

// WriteDLQ inserts failed messages into processing_errors.
func (w *ClickHouseWriter) WriteDLQ(ctx context.Context, failures []model.FailedMessage) error {
	batch, err := w.conn.PrepareBatch(ctx,
		`INSERT INTO processing_errors (error_time, raw_message, error_reason, kafka_offset, kafka_partition)
		 VALUES (?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("prepare dlq batch: %w", err)
	}
	for _, f := range failures {
		errTime := f.ErrorTime
		if errTime.IsZero() {
			errTime = time.Now()
		}
		if err := batch.Append(errTime, string(f.RawMessage), f.ErrorReason, f.Offset, f.Partition); err != nil {
			return fmt.Errorf("append dlq row: %w", err)
		}
	}
	return batch.Send()
}

func (w *ClickHouseWriter) Close() error { return w.conn.Close() }

// retryWithBackoffAndSleep is kept for backward compatibility with existing tests.
func retryWithBackoffAndSleep(
	ctx context.Context,
	maxAttempts int,
	initialDelay, maxDelay time.Duration,
	fn func() error,
	sleepFn func(time.Duration),
) error {
	return retry.WithBackoffAndSleep(ctx, maxAttempts, initialDelay, maxDelay, fn, sleepFn)
}
