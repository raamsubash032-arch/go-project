package broker

import (
	"encoding/json"
	"fmt"
	"sync"

	mqlog "github.com/raamsubash032-arch/go-project/internal/log"
)

// offsetStore keeps each consumer group's committed position per partition.
//
// Commits are appended to an internal commit log (dogfooding our own storage
// engine, like Kafka's __consumer_offsets topic) and mirrored in a map. On
// startup the log is replayed; the latest commit for each key wins.
//
// Convention (same as Kafka): the committed offset is the NEXT offset to read,
// i.e. "everything before this has been processed".
//
// Limitation: the log only grows. Kafka solves this with log compaction
// (keep only the latest record per key); that's a good later exercise.
type offsetStore struct {
	mu       sync.Mutex
	log      *mqlog.Log
	offsets  map[offsetKey]uint64
	lastRaft uint64 // highest Raft index applied (cluster mode)
}

type offsetKey struct {
	Group     string `json:"g"`
	Topic     string `json:"t"`
	Partition uint32 `json:"p"`
}

type offsetCommit struct {
	offsetKey
	Offset    uint64 `json:"o"`
	RaftIndex uint64 `json:"i,omitempty"` // cluster mode only
}

func openOffsetStore(dir string) (*offsetStore, error) {
	var c mqlog.Config
	c.SyncEvery = 1 // a commit is acknowledged only once it's on disk
	l, err := mqlog.NewLog(dir, c)
	if err != nil {
		return nil, err
	}
	s := &offsetStore{log: l, offsets: make(map[offsetKey]uint64)}
	for off := l.LowestOffset(); off < l.NextOffset(); off++ {
		b, err := l.Read(off)
		if err != nil {
			l.Close()
			return nil, fmt.Errorf("replay offset commit %d: %w", off, err)
		}
		var c offsetCommit
		if err := json.Unmarshal(b, &c); err != nil {
			l.Close()
			return nil, fmt.Errorf("decode offset commit %d: %w", off, err)
		}
		s.offsets[c.offsetKey] = c.Offset
		s.lastRaft = max(s.lastRaft, c.RaftIndex)
	}
	return s, nil
}

func (s *offsetStore) commit(group, topic string, partition uint32, offset, raftIndex uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if raftIndex != 0 && raftIndex <= s.lastRaft {
		return ErrAlreadyApplied // replay after restart
	}
	k := offsetKey{Group: group, Topic: topic, Partition: partition}
	b, err := json.Marshal(offsetCommit{offsetKey: k, Offset: offset, RaftIndex: raftIndex})
	if err != nil {
		return err
	}
	if _, err := s.log.Append(b); err != nil {
		return err
	}
	s.offsets[k] = offset
	s.lastRaft = max(s.lastRaft, raftIndex)
	return nil
}

// fetch returns the group's committed offsets for a topic, by partition.
func (s *offsetStore) fetch(group, topic string) map[uint32]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[uint32]uint64)
	for k, off := range s.offsets {
		if k.Group == group && k.Topic == topic {
			out[k.Partition] = off
		}
	}
	return out
}

func (s *offsetStore) close() error { return s.log.Close() }
