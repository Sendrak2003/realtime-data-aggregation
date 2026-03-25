package producer

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"gw-producer/internal/model"
	"gw-producer/internal/retry"

	"github.com/segmentio/kafka-go"
)

// Sender defines strategies for sending events to Kafka.
type Sender interface {
	SendSync(ctx context.Context, event model.PageViewEvent) error
	SendAsync(ctx context.Context, event model.PageViewEvent, callback func(error))
	SendBatch(ctx context.Context, events []model.PageViewEvent) error
	Close() error
}

const (
	retryMaxAttempts  = 5
	retryInitialDelay = 100 * time.Millisecond
	retryMaxDelay     = 30 * time.Second
)

// KafkaSender sends PageViewEvents to a Kafka topic.
type KafkaSender struct {
	writer      *kafka.Writer
	partitioner Partitioner
	numParts    int
}

// KafkaSenderConfig holds configuration for KafkaSender.
type KafkaSenderConfig struct {
	Brokers       []string
	Topic         string
	Partitioner   Partitioner
	NumPartitions int
}

func NewKafkaSender(cfg KafkaSenderConfig) *KafkaSender {
	numParts := cfg.NumPartitions
	if numParts <= 0 {
		numParts = 1
	}
	return &KafkaSender{
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(cfg.Brokers...),
			Topic:                  cfg.Topic,
			Balancer:               &kafka.Hash{},
			AllowAutoTopicCreation: true,
		},
		partitioner: cfg.Partitioner,
		numParts:    numParts,
	}
}

func (s *KafkaSender) eventToMessage(event model.PageViewEvent) (kafka.Message, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return kafka.Message{}, fmt.Errorf("marshal event: %w", err)
	}
	return kafka.Message{Key: []byte(event.PageID), Value: data}, nil
}

// SendSync sends a single event synchronously with exponential backoff retry.
func (s *KafkaSender) SendSync(ctx context.Context, event model.PageViewEvent) error {
	msg, err := s.eventToMessage(event)
	if err != nil {
		return err
	}
	return retry.WithBackoff(ctx, retryMaxAttempts, retryInitialDelay, retryMaxDelay, func() error {
		return s.writer.WriteMessages(ctx, msg)
	})
}

// SendAsync sends a single event asynchronously, calling callback with the result.
func (s *KafkaSender) SendAsync(ctx context.Context, event model.PageViewEvent, callback func(error)) {
	go func() { callback(s.SendSync(ctx, event)) }()
}

// SendBatch sends a batch of events in a single write with retry.
func (s *KafkaSender) SendBatch(ctx context.Context, events []model.PageViewEvent) error {
	msgs := make([]kafka.Message, 0, len(events))
	for _, e := range events {
		msg, err := s.eventToMessage(e)
		if err != nil {
			return err
		}
		msgs = append(msgs, msg)
	}
	return retry.WithBackoff(ctx, retryMaxAttempts, retryInitialDelay, retryMaxDelay, func() error {
		return s.writer.WriteMessages(ctx, msgs...)
	})
}

func (s *KafkaSender) Close() error { return s.writer.Close() }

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
