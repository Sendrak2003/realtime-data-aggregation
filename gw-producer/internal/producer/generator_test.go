package producer

import (
	"testing"

	"pgregory.net/rapid"
)

// Validates: Requirements 1.5
func TestPropertyNormalEventDuration(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		gen := NewEventGenerator()
		var found bool
		for i := 0; i < 200; i++ {
			event := gen.Generate()
			if !event.IsBounce && !isErrorEvent(event) {
				if event.ViewDuration < 10000 || event.ViewDuration > 600000 {
					t.Fatalf("normal event duration %d outside [10000, 600000]", event.ViewDuration)
				}
				found = true
			}
		}
		if !found {
			t.Skip("no normal events generated")
		}
	})
}

// Validates: Requirements 1.6
func TestPropertyBounceEventDuration(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		gen := NewEventGenerator()
		var found bool
		for i := 0; i < 200; i++ {
			event := gen.Generate()
			if event.IsBounce {
				if event.ViewDuration >= 5000 {
					t.Fatalf("bounce event duration %d is not < 5000", event.ViewDuration)
				}
				found = true
			}
		}
		if !found {
			t.Skip("no bounce events generated")
		}
	})
}

// Validates: Requirements 1.1
func TestPropertyRequiredFields(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		gen := NewEventGenerator()
		for i := 0; i < 200; i++ {
			event := gen.Generate()
			if isErrorEvent(event) {
				continue
			}
			if event.PageID == "" {
				t.Fatalf("non-error event has empty page_id")
			}
			if event.UserID == "" {
				t.Fatalf("non-error event has empty user_id")
			}
			if event.Timestamp.IsZero() {
				t.Fatalf("non-error event has zero timestamp")
			}
		}
	})
}
