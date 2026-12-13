// Package broker manages topics, partitions and consumer groups on top of
// the storage engine in internal/log.
//
// On disk:
//
//	<dir>/orders/topic.json          topic metadata (partition count)
//	<dir>/orders/0/  <dir>/orders/1/ one commit log per partition
//	<dir>/__consumer_offsets/        committed offsets of consumer groups
package broker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"time"

	mqlog "github.com/raamsubash032-arch/go-project/internal/log"
)

// Config configures a Broker.
type Config struct {
	Dir string       // data directory
	Log mqlog.Config // settings for every partition log (segments, retention, fsync)

	// AutoCreateTopics: producing to an unknown topic creates it with
	// DefaultPartitions partitions (Kafka's auto.create.topics.enable).
	AutoCreateTopics  bool
	DefaultPartitions uint32

	// RetentionInterval: how often to apply retention to every partition in
	// the background. 0 disables the background loop.
	RetentionInterval time.Duration

	// SessionTimeout: a group member that hasn't heartbeated for this long is
	// removed. Members should heartbeat every HeartbeatInterval().
	SessionTimeout time.Duration
}

const (
	offsetsDir           = "__consumer_offsets"
	topicMetaFile        = "topic.json"
	maxPartitions        = 1024
	defaultSessionTimout = 10 * time.Second
)

// Topic names: letters, digits, '.', '_', '-'; 1-249 chars (Kafka's rule).
// Names starting with "__" are reserved for internal use.
var validTopic = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)

// Broker owns all topics and consumer groups in one data directory.
type Broker struct {
	cfg Config

	mu     sync.RWMutex
	topics map[string]*Topic
	closed bool

	offsets *offsetStore
	groups  *coordinator

	stop chan struct{}
	wg   sync.WaitGroup
}

type topicMeta struct {
	Partitions uint32 `json:"partitions"`
}

// Open loads every topic in cfg.Dir and starts background work
// (retention, expiring dead group members).
func Open(cfg Config) (*Broker, error) {
	if cfg.DefaultPartitions == 0 {
		cfg.DefaultPartitions = 1
	}
	if cfg.SessionTimeout == 0 {
		cfg.SessionTimeout = defaultSessionTimout
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}

	b := &Broker{
		cfg:    cfg,
		topics: make(map[string]*Topic),
		groups: newCoordinator(cfg.SessionTimeout),
		stop:   make(chan struct{}),
	}
	var err error
	if b.offsets, err = openOffsetStore(filepath.Join(cfg.Dir, offsetsDir)); err != nil {
		return nil, err
	}
	if err := b.loadTopics(); err != nil {
		b.Close()
		return nil, err
	}

	b.wg.Add(1)
	go b.expireLoop()
	if cfg.RetentionInterval > 0 {
		b.wg.Add(1)
		go b.retentionLoop()
	}
	return b, nil
}

func (b *Broker) loadTopics() error {
	entries, err := os.ReadDir(b.cfg.Dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() || !validTopic.MatchString(e.Name()) || isInternal(e.Name()) {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(b.cfg.Dir, e.Name(), topicMetaFile))
		if errors.Is(err, os.ErrNotExist) {
			continue // creation crashed before metadata was written: ignore
		}
		if err != nil {
			return err
		}
		var meta topicMeta
		if err := json.Unmarshal(raw, &meta); err != nil {
			return errorf(ErrInvalidArgument, "topic %q metadata: %v", e.Name(), err)
		}
		t, err := b.openTopic(e.Name(), meta.Partitions)
		if err != nil {
			return err
		}
		b.topics[t.Name] = t
	}
	return nil
}

func isInternal(name string) bool { return len(name) >= 2 && name[:2] == "__" }

func (b *Broker) openTopic(name string, partitions uint32) (*Topic, error) {
	t := &Topic{Name: name}
	for p := 0; p < int(partitions); p++ {
		l, err := mqlog.NewLog(filepath.Join(b.cfg.Dir, name, partitionDir(p)), b.cfg.Log)
		if err != nil {
			t.close()
			return nil, err
		}
		t.partitions = append(t.partitions, l)
	}
	if err := t.loadLastRaftIndexes(); err != nil {
		t.close()
		return nil, err
	}
	return t, nil
}

// CreateTopic creates a topic with the given number of partitions.
func (b *Broker) CreateTopic(name string, partitions uint32) (*Topic, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.createTopicLocked(name, partitions)
}

func (b *Broker) createTopicLocked(name string, partitions uint32) (*Topic, error) {
	if b.closed {
		return nil, ErrClosed
	}
	if !validTopic.MatchString(name) || isInternal(name) || name == "." || name == ".." {
		return nil, errorf(ErrInvalidArgument,
			"invalid topic name %q (use 1-249 of [a-zA-Z0-9._-], not starting with __)", name)
	}
	if partitions == 0 || partitions > maxPartitions {
		return nil, errorf(ErrInvalidArgument, "partitions must be 1-%d, got %d", maxPartitions, partitions)
	}
	if _, ok := b.topics[name]; ok {
		return nil, errorf(ErrTopicExists, "%q", name)
	}

	t, err := b.openTopic(name, partitions)
	if err != nil {
		return nil, err
	}
	// Metadata is written LAST and atomically: a crash mid-creation leaves a
	// directory without topic.json, which loadTopics ignores.
	raw, _ := json.Marshal(topicMeta{Partitions: partitions})
	if err := writeFileAtomic(filepath.Join(b.cfg.Dir, name, topicMetaFile), raw); err != nil {
		t.close()
		return nil, err
	}
	b.topics[name] = t
	return t, nil
}

// Topic returns a topic by name.
func (b *Broker) Topic(name string) (*Topic, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return nil, ErrClosed
	}
	t, ok := b.topics[name]
	if !ok {
		return nil, errorf(ErrUnknownTopic, "%q", name)
	}
	return t, nil
}

// Topics lists all topics, sorted by name.
func (b *Broker) Topics() []TopicInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]TopicInfo, 0, len(b.topics))
	for _, t := range b.topics {
		out = append(out, t.Info())
	}
	slices.SortFunc(out, func(a, b TopicInfo) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})
	return out
}

// topicForProduce returns the topic, creating it if auto-creation is on.
func (b *Broker) topicForProduce(name string) (*Topic, error) {
	t, err := b.Topic(name)
	if err == nil || !errors.Is(err, ErrUnknownTopic) || !b.cfg.AutoCreateTopics {
		return t, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if t, ok := b.topics[name]; ok { // another producer created it first
		return t, nil
	}
	return b.createTopicLocked(name, b.cfg.DefaultPartitions)
}

// Produce appends a record to the topic and returns where it was stored.
func (b *Broker) Produce(topic string, key, value []byte) (partition uint32, offset uint64, err error) {
	t, err := b.topicForProduce(topic)
	if err != nil {
		return 0, 0, err
	}
	partition = t.partitionFor(key)
	offset, err = t.partitions[partition].Append(encodeRecord(key, value, time.Now(), RaftPos{}))
	return partition, offset, b.mapErr(err)
}

// --- cluster mode: the Raft leader decides, every broker applies ---

// AutoCreate reports whether producing to an unknown topic creates it, and
// with how many partitions.
func (b *Broker) AutoCreate() (bool, uint32) {
	return b.cfg.AutoCreateTopics, b.cfg.DefaultPartitions
}

// PickPartition chooses the partition for a record, exactly as Produce does.
// In cluster mode the leader calls it BEFORE proposing, so that every broker
// applies the record to the same partition (round-robin state lives only on
// the leader).
func (b *Broker) PickPartition(topic string, key []byte) (uint32, error) {
	t, err := b.Topic(topic)
	if err != nil {
		return 0, err
	}
	return t.partitionFor(key), nil
}

// AppendRecord appends a fully decided record (partition and timestamp
// chosen by the leader) written by Raft entry pos. If this broker applied
// that entry before a restart, it returns the record's original offset with
// ErrAlreadyApplied (or ErrAlreadyAppliedGone if retention deleted it).
//
// Must only be called from one goroutine (the cluster's apply loop).
func (b *Broker) AppendRecord(topic string, partition uint32, key, value []byte, ts time.Time, pos RaftPos) (uint64, error) {
	t, err := b.Topic(topic)
	if err != nil {
		return 0, err
	}
	l, err := t.Partition(partition)
	if err != nil {
		return 0, err
	}
	if pos.Index != 0 && !t.last[partition].Less(pos) {
		return t.findReplayed(partition, l, pos)
	}
	off, err := l.Append(encodeRecord(key, value, ts, pos))
	if err != nil {
		return 0, b.mapErr(err)
	}
	t.last[partition] = pos
	return off, nil
}

// findReplayed finds the offset of an already-applied record. Replay visits
// entries in log order and Raft positions increase with offsets, so a cursor
// that only moves forward finds each one: one pass over the partition for a
// whole replay.
func (t *Topic) findReplayed(p uint32, l *mqlog.Log, pos RaftPos) (uint64, error) {
	c := max(t.replay[p], l.LowestOffset())
	for ; c < l.NextOffset(); c++ {
		raw, err := l.Read(c)
		if err != nil {
			return 0, err
		}
		r, err := decodeRecord(raw)
		if err != nil {
			return 0, err
		}
		if rp := r.raftPos(); rp == pos {
			t.replay[p] = c + 1
			return c, ErrAlreadyApplied
		} else if pos.Less(rp) {
			break // the record was deleted by retention
		}
	}
	t.replay[p] = c
	return 0, ErrAlreadyAppliedGone
}

// Read returns the record at (topic, partition, offset).
func (b *Broker) Read(topic string, partition uint32, offset uint64) (Record, error) {
	l, err := b.partition(topic, partition)
	if err != nil {
		return Record{}, err
	}
	raw, err := l.Read(offset)
	if err != nil {
		return Record{}, b.mapErr(err)
	}
	return decodeRecord(raw)
}

// WaitFor blocks until offset exists in the partition (see log.WaitFor).
func (b *Broker) WaitFor(ctx context.Context, topic string, partition uint32, offset uint64) error {
	l, err := b.partition(topic, partition)
	if err != nil {
		return err
	}
	return b.mapErr(l.WaitFor(ctx, offset))
}

func (b *Broker) partition(topic string, partition uint32) (*mqlog.Log, error) {
	t, err := b.Topic(topic)
	if err != nil {
		return nil, err
	}
	return t.Partition(partition)
}

// mapErr turns a closed partition log into ErrClosed (happens during shutdown).
func (b *Broker) mapErr(err error) error {
	if errors.Is(err, mqlog.ErrClosed) {
		return ErrClosed
	}
	return err
}

// --- consumer groups ---

// HeartbeatInterval is how often group members should heartbeat.
func (b *Broker) HeartbeatInterval() time.Duration { return b.cfg.SessionTimeout / 3 }

// JoinGroup adds a member to a group consuming topic. Pass the previous
// memberID to rejoin without triggering a rebalance.
func (b *Broker) JoinGroup(group, topic, memberID string) (Assignment, error) {
	t, err := b.Topic(topic)
	if err != nil {
		return Assignment{}, err
	}
	return b.groups.join(group, t, memberID)
}

// Heartbeat keeps a member alive and returns its current assignment.
func (b *Broker) Heartbeat(group, memberID string) (Assignment, error) {
	return b.groups.heartbeat(group, memberID)
}

// LeaveGroup removes a member; its partitions move to the remaining members.
func (b *Broker) LeaveGroup(group, memberID string) error {
	return b.groups.leave(group, memberID)
}

// CommitOffset records that the member processed everything before offset in
// partition. Fenced: rejected for stale generations or unassigned partitions.
func (b *Broker) CommitOffset(group, memberID string, generation uint64, partition uint32, offset uint64) error {
	return b.groups.commit(b.offsets, group, memberID, generation, partition, offset)
}

// ValidateCommit applies the fencing rules to a commit without writing it,
// returning the group's topic (cluster mode: validate on the leader, then
// replicate the commit through Raft).
func (b *Broker) ValidateCommit(group, memberID string, generation uint64, partition uint32) (string, error) {
	return b.groups.validate(group, memberID, generation, partition)
}

// ApplyCommitOffset stores a commit that was validated by the leader and
// replicated as Raft entry raftIndex. ErrAlreadyApplied on replay.
func (b *Broker) ApplyCommitOffset(group, topic string, partition uint32, offset, raftIndex uint64) error {
	return b.offsets.commit(group, topic, partition, offset, raftIndex)
}

// FetchOffsets returns the group's committed offsets for topic, by partition.
func (b *Broker) FetchOffsets(group, topic string) map[uint32]uint64 {
	return b.offsets.fetch(group, topic)
}

// --- background work ---

func (b *Broker) expireLoop() {
	defer b.wg.Done()
	tick := time.NewTicker(b.cfg.SessionTimeout / 4)
	defer tick.Stop()
	for {
		select {
		case <-b.stop:
			return
		case <-tick.C:
			b.groups.expire()
		}
	}
}

func (b *Broker) retentionLoop() {
	defer b.wg.Done()
	tick := time.NewTicker(b.cfg.RetentionInterval)
	defer tick.Stop()
	for {
		select {
		case <-b.stop:
			return
		case <-tick.C:
			b.ApplyRetention(time.Now())
		}
	}
}

// ApplyRetention applies retention to every partition. Returns segments removed.
func (b *Broker) ApplyRetention(now time.Time) int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	removed := 0
	for _, t := range b.topics {
		for _, l := range t.partitions {
			n, _ := l.ApplyRetention(now) // errors only on closed logs during shutdown
			removed += n
		}
	}
	return removed
}

// Close stops background work and closes every log.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.mu.Unlock()

	close(b.stop)
	b.wg.Wait()

	b.mu.Lock()
	defer b.mu.Unlock()
	var firstErr error
	for _, t := range b.topics {
		if err := t.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if b.offsets != nil {
		if err := b.offsets.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// writeFileAtomic writes data so readers see either the old file or the
// complete new one, never a partial write: write a temp file, fsync it,
// rename over the target, fsync the directory.
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
