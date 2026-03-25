package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"gw-consumer/internal/model"

	"github.com/segmentio/kafka-go"
)

// Processor validates and processes Kafka messages into PageViewEvents.
type Processor interface {
	Validate(msg kafka.Message) (*model.PageViewEvent, error)
	ProcessBatch(ctx context.Context, msgs []kafka.Message) (valid []model.PageViewEvent, invalid []model.FailedMessage)
}

// EventProcessor is the default implementation of Processor.
type EventProcessor struct{}

func NewEventProcessor() *EventProcessor { return &EventProcessor{} }

// Validate deserializes and validates a single Kafka message.
func (p *EventProcessor) Validate(msg kafka.Message) (*model.PageViewEvent, error) {
	var event model.PageViewEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	if event.PageID == "" {
		return nil, fmt.Errorf("empty page_id")
	}
	if event.ViewDuration < 0 {
		return nil, fmt.Errorf("negative duration")
	}
	if event.Timestamp.IsZero() {
		return nil, fmt.Errorf("zero timestamp")
	}
	return &event, nil
}

// ProcessBatch splits messages into valid events and failed messages.
func (p *EventProcessor) ProcessBatch(ctx context.Context, msgs []kafka.Message) (valid []model.PageViewEvent, invalid []model.FailedMessage) {
	for _, msg := range msgs {
		event, err := p.Validate(msg)
		if err != nil {
			invalid = append(invalid, model.FailedMessage{
				RawMessage:  msg.Value,
				ErrorReason: err.Error(),
				Offset:      msg.Offset,
				Partition:   int32(msg.Partition),
				ErrorTime:   time.Now(),
			})
			continue
		}
		valid = append(valid, *event)
	}
	return valid, invalid
}
