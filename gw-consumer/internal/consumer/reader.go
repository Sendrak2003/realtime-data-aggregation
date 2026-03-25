package consumer

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// ReadMode defines how the consumer accumulates messages before processing.
type ReadMode int

const (
	ReadModeBatch  ReadMode = iota // accumulate N messages
	ReadModeTime                   // process every X seconds
	ReadModeHybrid                 // whichever comes first
)

// MessageFetcher abstracts the low-level Kafka fetch operation for testability.
type MessageFetcher interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// Reader defines the interface for reading messages from Kafka.
type Reader interface {
	ReadBatch(ctx context.Context) ([]kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// KafkaReader reads messages from Kafka using the configured ReadMode.
type KafkaReader struct {
	fetcher      MessageFetcher
	mode         ReadMode
	batchSize    int
	batchTimeout time.Duration
}

type kafkaReaderFetcher struct{ r *kafka.Reader }

func (f *kafkaReaderFetcher) FetchMessage(ctx context.Context) (kafka.Message, error) {
	return f.r.FetchMessage(ctx)
}
func (f *kafkaReaderFetcher) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	return f.r.CommitMessages(ctx, msgs...)
}
func (f *kafkaReaderFetcher) Close() error { return f.r.Close() }

func NewKafkaReader(cfg kafka.ReaderConfig, mode ReadMode, batchSize int, timeout time.Duration) *KafkaReader {
	return &KafkaReader{
		fetcher:      &kafkaReaderFetcher{r: kafka.NewReader(cfg)},
		mode:         mode,
		batchSize:    batchSize,
		batchTimeout: timeout,
	}
}

func newKafkaReaderWithFetcher(fetcher MessageFetcher, mode ReadMode, batchSize int, timeout time.Duration) *KafkaReader {
	return &KafkaReader{fetcher: fetcher, mode: mode, batchSize: batchSize, batchTimeout: timeout}
}

// ReadBatch reads a batch of messages according to the configured ReadMode.
func (r *KafkaReader) ReadBatch(ctx context.Context) ([]kafka.Message, error) {
	switch r.mode {
	case ReadModeBatch:
		return r.readByCount(ctx)
	case ReadModeTime:
		return r.readByTime(ctx)
	case ReadModeHybrid:
		return r.readHybrid(ctx)
	default:
		return nil, fmt.Errorf("unknown read mode: %d", r.mode)
	}
}

func (r *KafkaReader) readByCount(ctx context.Context) ([]kafka.Message, error) {
	msgs := make([]kafka.Message, 0, r.batchSize)
	for len(msgs) < r.batchSize {
		msg, err := r.fetcher.FetchMessage(ctx)
		if err != nil {
			if len(msgs) > 0 {
				return msgs, nil
			}
			return nil, err
		}
		msgs = append(msgs, msg)
	}
	return msgs, nil
}

func (r *KafkaReader) readByTime(ctx context.Context) ([]kafka.Message, error) {
	tctx, cancel := context.WithDeadline(ctx, time.Now().Add(r.batchTimeout))
	defer cancel()
	var msgs []kafka.Message
	for {
		msg, err := r.fetcher.FetchMessage(tctx)
		if err != nil {
			return msgs, nil
		}
		msgs = append(msgs, msg)
	}
}

func (r *KafkaReader) readHybrid(ctx context.Context) ([]kafka.Message, error) {
	var msgs []kafka.Message
	timer := time.NewTimer(r.batchTimeout)
	defer timer.Stop()

	msgCh := make(chan kafka.Message, r.batchSize)
	errCh := make(chan error, 1)

	go func() {
		for {
			msg, err := r.fetcher.FetchMessage(ctx)
			if err != nil {
				errCh <- err
				return
			}
			msgCh <- msg
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return msgs, ctx.Err()
		case err := <-errCh:
			return msgs, err
		case <-timer.C:
			return msgs, nil
		case msg := <-msgCh:
			msgs = append(msgs, msg)
			if len(msgs) >= r.batchSize {
				return msgs, nil
			}
		}
	}
}

func (r *KafkaReader) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	return r.fetcher.CommitMessages(ctx, msgs...)
}

func (r *KafkaReader) Close() error { return r.fetcher.Close() }

// HybridBatchCollector accumulates a batch by N messages or timeout X, whichever comes first.
type HybridBatchCollector struct {
	maxSize int
	timeout time.Duration
	msgCh   chan kafka.Message
}

func NewHybridBatchCollector(maxSize int, timeout time.Duration) *HybridBatchCollector {
	return &HybridBatchCollector{
		maxSize: maxSize,
		timeout: timeout,
		msgCh:   make(chan kafka.Message, maxSize),
	}
}

func (h *HybridBatchCollector) Collect(ctx context.Context) ([]kafka.Message, error) {
	timer := time.NewTimer(h.timeout)
	defer timer.Stop()
	batch := make([]kafka.Message, 0, h.maxSize)
	for {
		select {
		case msg := <-h.msgCh:
			batch = append(batch, msg)
			if len(batch) >= h.maxSize {
				return batch, nil
			}
		case <-timer.C:
			return batch, nil
		case <-ctx.Done():
			return batch, ctx.Err()
		}
	}
}

func (h *HybridBatchCollector) Send(msg kafka.Message) { h.msgCh <- msg }
