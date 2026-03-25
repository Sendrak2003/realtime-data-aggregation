package producer

import (
	"hash/fnv"
	"math/rand"
	"sync/atomic"
)

// PartitionStrategy defines how messages are assigned to partitions.
type PartitionStrategy int

const (
	StrategyByKey      PartitionStrategy = iota // hash(page_id) % numPartitions
	StrategyRoundRobin                          // round-robin
	StrategyRandom                              // random
)

// Partitioner assigns a partition number to a given page_id.
type Partitioner interface {
	Partition(pageID string, numPartitions int) int
}

// KeyPartitioner assigns partitions deterministically by hashing page_id.
type KeyPartitioner struct{}

func NewKeyPartitioner() *KeyPartitioner { return &KeyPartitioner{} }

func (p *KeyPartitioner) Partition(pageID string, numPartitions int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(pageID))
	return int(h.Sum32()) % numPartitions
}

// RoundRobinPartitioner assigns partitions sequentially using an atomic counter.
type RoundRobinPartitioner struct {
	counter atomic.Uint64
}

func NewRoundRobinPartitioner() *RoundRobinPartitioner { return &RoundRobinPartitioner{} }

func (p *RoundRobinPartitioner) Partition(_ string, numPartitions int) int {
	return int(p.counter.Add(1)-1) % numPartitions
}

// RandomPartitioner assigns a random partition on each call.
type RandomPartitioner struct{}

func NewRandomPartitioner() *RandomPartitioner { return &RandomPartitioner{} }

func (p *RandomPartitioner) Partition(_ string, numPartitions int) int {
	return rand.Intn(numPartitions)
}
