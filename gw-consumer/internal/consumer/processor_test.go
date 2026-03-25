package consumer

// Validates: Requirements 6.3, 6.4

import (
	"testing"

	"github.com/segmentio/kafka-go"
	"pgregory.net/rapid"
)

func TestPropertyInvalidMessagesGoToDLQ(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		invalidType := rapid.IntRange(0, 1).Draw(t, "invalidType")
		var rawMsg []byte
		switch invalidType {
		case 0:
			rawMsg = []byte(`{invalid json`)
		case 1:
			rawMsg = []byte(`{"page_id":"","user_id":"user-123","view_duration_ms":10000,"timestamp":"2024-01-01T00:00:00Z","is_bounce":false}`)
		}

		proc := NewEventProcessor()
		event, err := proc.Validate(kafka.Message{Value: rawMsg})
		if err == nil {
			t.Fatalf("expected error for invalid message, got nil (event: %+v)", event)
		}
		if event != nil {
			t.Fatalf("expected nil event, got %+v", event)
		}
	})
}
