package broker

import (
	"hash/fnv"
	"strconv"
	"sync/atomic"

	mqlog "github.com/raamsubash032-arch/go-project/internal/log"
)

// Topic is a named stream split into a fixed number of partitions. Each
// partition is an independent commit log: ordering is guaranteed within a
// partition, not across partitions.
type Topic struct {
	Name       string
	partitions []*mqlog.Log
	rr         atomic.Uint32 // round-robin counter for records without a key

	// Cluster mode; only touched by the single apply goroutine and at open.
	// last[p]: Raft position of the last record in partition p.
	// replay[p]: where the search for already-applied records resumes during
	// a replay (see Broker.AppendRecord).
	last   []RaftPos
	replay []uint64
}

// NumPartitions returns how many partitions the topic has.
func (t *Topic) NumPartitions() uint32 { return uint32(len(t.partitions)) }

// Partition returns partition p's log.
func (t *Topic) Partition(p uint32) (*mqlog.Log, error) {
	if p >= t.NumPartitions() {
		return nil, errorf(ErrUnknownPartition, "topic %q has %d partitions, no partition %d",
			t.Name, t.NumPartitions(), p)
	}
	return t.partitions[p], nil
}

// partitionFor picks the partition for a record.
//
// With a key: FNV-1a hash of the key mod N. The same key always lands in the
// same partition, so all events for one user/order/device stay in order.
// Without a key: round-robin, to spread load evenly.
//
// Consequence: the partition count can't change without remapping keys, so
// (like Kafka) we don't support adding partitions to an existing topic.
func (t *Topic) partitionFor(key []byte) uint32 {
	n := t.NumPartitions()
	if len(key) == 0 {
		return (t.rr.Add(1) - 1) % n
	}
	h := fnv.New32a()
	h.Write(key)
	return h.Sum32() % n
}

// loadLastRaftIndexes reads the last record of each partition to learn the
// Raft index it was written by, so replay after a restart skips it.
func (t *Topic) loadLastRaftIndexes() error {
	t.last = make([]RaftPos, len(t.partitions))
	t.replay = make([]uint64, len(t.partitions))
	for p, l := range t.partitions {
		t.replay[p] = l.LowestOffset()
		next := l.NextOffset()
		if next == 0 || next <= l.LowestOffset() {
			continue // empty partition
		}
		raw, err := l.Read(next - 1)
		if err != nil {
			return err
		}
		r, err := decodeRecord(raw)
		if err != nil {
			return err
		}
		t.last[p] = r.raftPos()
	}
	return nil
}

// Info returns a snapshot of the topic's partitions and their offset ranges.
func (t *Topic) Info() TopicInfo {
	info := TopicInfo{Name: t.Name, Partitions: make([]PartitionInfo, len(t.partitions))}
	for i, l := range t.partitions {
		info.Partitions[i] = PartitionInfo{
			Partition:    uint32(i),
			LowestOffset: l.LowestOffset(),
			NextOffset:   l.NextOffset(),
		}
	}
	return info
}

func (t *Topic) close() error {
	var firstErr error
	for _, l := range t.partitions {
		if err := l.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func partitionDir(p int) string { return strconv.Itoa(p) }

// TopicInfo describes a topic.
type TopicInfo struct {
	Name       string
	Partitions []PartitionInfo
}

// PartitionInfo describes one partition's offset range [LowestOffset, NextOffset).
type PartitionInfo struct {
	Partition    uint32
	LowestOffset uint64
	NextOffset   uint64
}
