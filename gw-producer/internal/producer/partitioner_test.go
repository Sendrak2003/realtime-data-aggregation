package producer

import (
	"testing"

	"pgregory.net/rapid"
)

// Validates: Requirements 2.5, 2.6
func TestPropertyKeyPartitionerDeterministic(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		pageID := rapid.StringMatching(`[a-z0-9-]{1,50}`).Draw(t, "pageID")
		numPartitions := rapid.IntRange(1, 100).Draw(t, "numPartitions")

		p := NewKeyPartitioner()
		r1 := p.Partition(pageID, numPartitions)
		r2 := p.Partition(pageID, numPartitions)

		if r1 != r2 {
			t.Fatalf("partition(%q, %d) = %d != %d", pageID, numPartitions, r1, r2)
		}
		if r1 < 0 || r1 >= numPartitions {
			t.Fatalf("partition result %d out of range [0, %d)", r1, numPartitions)
		}
	})
}
