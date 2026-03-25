package consumer

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"pgregory.net/rapid"
)

type mockFetcher struct {
	messages []kafka.Message
	idx      int
	delay    time.Duration
}

func (m *mockFetcher) FetchMessage(ctx context.Context) (kafka.Message, error) {
	if m.idx >= len(m.messages) {
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	if m.delay > 0 {
		time.Sleep(m.delay)
	}
	msg := m.messages[m.idx]
	m.idx++
	return msg, nil
}

func (m *mockFetcher) CommitMessages(_ context.Context, _ ...kafka.Message) error { return nil }
func (m *mockFetcher) Close() error                                               { return nil }

// Validates: Requirements 4.3
func TestPropertyHybridBatchByCount(t *testing.T) {
	batchSize := 5
	messages := make([]kafka.Message, batchSize)
	for i := range messages {
		messages[i] = kafka.Message{Value: []byte("msg")}
	}
	fetcher := &mockFetcher{messages: messages, delay: 1 * time.Millisecond}
	reader := newKafkaReaderWithFetcher(fetcher, ReadModeHybrid, batchSize, 5*time.Second)

	start := time.Now()
	batch, err := reader.ReadBatch(context.Background())
	if time.Since(start) >= 5*time.Second {
		t.Fatal("hybrid mode waited for timeout instead of returning on count")
	}
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(batch) != batchSize {
		t.Fatalf("expected %d messages, got %d", batchSize, len(batch))
	}
}

// Validates: Requirements 4.3
func TestPropertyHybridBatchByTimeout(t *testing.T) {
	messages := []kafka.Message{{Value: []byte("msg1")}, {Value: []byte("msg2")}}
	timeout := 50 * time.Millisecond
	fetcher := &mockFetcher{messages: messages, delay: 1 * time.Millisecond}
	reader := newKafkaReaderWithFetcher(fetcher, ReadModeHybrid, 100, timeout)

	start := time.Now()
	batch, _ := reader.ReadBatch(context.Background())
	if time.Since(start) < timeout {
		t.Fatalf("hybrid mode returned before timeout")
	}
	if len(batch) > 100 {
		t.Fatalf("batch size %d exceeds max", len(batch))
	}
}

// Validates: Requirements 4.3
func TestPropertyHybridCollectorByCount(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 10).Draw(t, "n")
		collector := NewHybridBatchCollector(n, 5*time.Second)
		go func() {
			for i := 0; i < n; i++ {
				collector.Send(kafka.Message{Value: []byte("msg")})
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		batch, err := collector.Collect(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(batch) != n {
			t.Fatalf("expected %d messages, got %d", n, len(batch))
		}
	})
}

// Validates: Requirements 4.3
func TestPropertyHybridCollectorByTimeout(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 5).Draw(t, "n")
		maxSize := n + rapid.IntRange(1, 5).Draw(t, "extra")
		collector := NewHybridBatchCollector(maxSize, 100*time.Millisecond)
		go func() {
			for i := 0; i < n; i++ {
				collector.Send(kafka.Message{Value: []byte("msg")})
				time.Sleep(5 * time.Millisecond)
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		batch, err := collector.Collect(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(batch) != n {
			t.Fatalf("expected %d messages (by timeout), got %d", n, len(batch))
		}
	})
}
