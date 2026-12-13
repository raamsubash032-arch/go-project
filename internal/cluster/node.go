package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/raamsubash032-arch/go-project/internal/broker"
	"github.com/raamsubash032-arch/go-project/internal/cluster/raftpb"
	"github.com/raamsubash032-arch/go-project/internal/raft"
	"github.com/raamsubash032-arch/go-project/internal/server"
)

// Config configures one cluster node.
type Config struct {
	ID    string            // this node's ID, a key of Peers
	Peers map[string]string // every node's ID -> gRPC address, this one included
	// ClientAddrs optionally overrides the address sent to clients in
	// leader redirects, per node ID: e.g. a published port on the host when
	// the brokers talk to each other over a container network.
	ClientAddrs map[string]string
	Dir         string // broker data goes in Dir/broker, Raft state in Dir/raft

	// Broker configures the local broker. Dir is ignored (see above).
	Broker broker.Config

	// Raft timings. Defaults: elections after 300-600 ms without a leader,
	// heartbeats every 75 ms. Real networks need more slack than the
	// in-memory test network the raft package defaults are tuned for.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration

	// CommitTimeout bounds how long a write waits to be committed and
	// applied before giving up with Unavailable (the client then retries).
	// Default: 5s.
	CommitTimeout time.Duration

	Logger *slog.Logger // default: slog.Default()
}

// Errors.
var (
	// ErrNotLeader: writes and group operations go to the leader. The error
	// is a *NotLeaderError that carries the leader's address, if known.
	ErrNotLeader = errors.New("not the leader")
	// ErrLeadershipLost: the write was not committed, because leadership
	// changed before it could be; it's safe to retry.
	ErrLeadershipLost = fmt.Errorf("%w: leadership lost before the write was committed", server.ErrUnavailable)
	// ErrCommitTimeout: the write's fate is unknown (it may still commit).
	// Retrying is safe for at-least-once delivery but may duplicate.
	ErrCommitTimeout = fmt.Errorf("%w: timed out waiting for commit", server.ErrUnavailable)
)

// NotLeaderError tells the client where the leader is. It implements
// server.LeaderRedirect, so the gRPC server forwards the address.
type NotLeaderError struct {
	LeaderID string // "" while an election is in progress
	Addr     string
}

func (e *NotLeaderError) Error() string {
	if e.Addr == "" {
		return "not the leader (no leader elected yet)"
	}
	return fmt.Sprintf("not the leader: leader is %s at %s", e.LeaderID, e.Addr)
}
func (e *NotLeaderError) LeaderAddr() string { return e.Addr }
func (e *NotLeaderError) Unwrap() error      { return ErrNotLeader }

// Node is a broker replicated by Raft. It implements server.Backend.
//
// Reads (Consume, ListTopics) are served from the local copy on any node and
// may lag the leader slightly. Writes and consumer-group operations must go
// to the leader; other nodes answer with a *NotLeaderError.
type Node struct {
	cfg       Config
	log       *slog.Logger
	b         *broker.Broker
	storage   *raft.FileStorage
	transport *transport
	raft      *raft.Node

	// mu orders proposals and their waiter registration against the apply
	// loop: an entry can't be applied between Propose returning its index
	// and the waiter for that index being registered.
	mu      sync.Mutex
	waiters map[uint64]*waiter
	closed  bool

	// Group commit (produce.go): produce requests queue here and a batcher
	// turns everything queued into one Raft entry.
	produceCh   chan *pendingRecord
	batcherDone chan struct{}

	// Idempotent producers (produce.go).
	dedupMu   sync.Mutex
	producers map[uint64]*producerSeqs       // applied (producer, seq) -> position
	inflight  map[producerSeq]*pendingRecord // submitted, not yet finished
	readyMu   sync.Mutex
	readyTerm atomic.Uint64 // term whose barrier this leader has applied

	stop      chan struct{} // closed by Close
	applyDone chan struct{}
	closeOnce sync.Once
}

var _ server.Backend = (*Node)(nil)

type waiter struct {
	term uint64 // term the entry was proposed in
	ch   chan result
}

type result struct {
	partition uint32
	offset    uint64
	topic     broker.TopicInfo
	batch     []result // opBatch: one result per record
	term      uint64   // term of the applied entry
	err       error
}

// Open starts a node: opens its broker and Raft log, and begins taking part
// in elections. Register the node's Raft service on the gRPC server (see
// Register) and start serving, or the other nodes can't reach it.
func Open(cfg Config) (*Node, error) {
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("node ID %q is not in the peer list", cfg.ID)
	}
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 300 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax == 0 {
		cfg.ElectionTimeoutMax = 2 * cfg.ElectionTimeoutMin
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = cfg.ElectionTimeoutMin / 4
	}
	if cfg.CommitTimeout == 0 {
		cfg.CommitTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	bcfg := cfg.Broker
	bcfg.Dir = filepath.Join(cfg.Dir, "broker")
	b, err := broker.Open(bcfg)
	if err != nil {
		return nil, err
	}
	storage, err := raft.NewFileStorage(filepath.Join(cfg.Dir, "raft"))
	if err != nil {
		b.Close()
		return nil, err
	}

	others := make(map[string]string)
	for id, addr := range cfg.Peers {
		if id != cfg.ID {
			others[id] = addr
		}
	}
	tr := newTransport(others)
	logger := cfg.Logger.With("node", cfg.ID)
	lastLeader := "" // only touched by the raft goroutine (OnStateChange)
	rn, err := raft.New(raft.Config{
		OnStateChange: func(s raft.State) {
			if s.Leader != lastLeader {
				lastLeader = s.Leader
				if s.Leader == "" {
					logger.Info("raft: no leader", "term", s.Term)
				} else {
					logger.Info("raft: new leader", "leader", s.Leader, "term", s.Term)
				}
			}
		},
		ID:                 cfg.ID,
		Peers:              slices.Sorted(maps.Keys(others)),
		Transport:          tr,
		Storage:            storage,
		ElectionTimeoutMin: cfg.ElectionTimeoutMin,
		ElectionTimeoutMax: cfg.ElectionTimeoutMax,
		HeartbeatInterval:  cfg.HeartbeatInterval,
		// Entries are batches of up to maxBatchBytes; keep one
		// AppendEntries message well under the gRPC limit.
		MaxEntriesPerAppend: maxRaftMsg / maxBatchBytes / 2,
	})
	if err != nil {
		storage.Close()
		b.Close()
		return nil, err
	}

	n := &Node{
		cfg:       cfg,
		log:       logger,
		b:         b,
		storage:   storage,
		transport: tr,
		raft:      rn,
		waiters:   make(map[uint64]*waiter),
		applyDone: make(chan struct{}),

		produceCh:   make(chan *pendingRecord, maxQueued),
		batcherDone: make(chan struct{}),
		producers:   make(map[uint64]*producerSeqs),
		inflight:    make(map[producerSeq]*pendingRecord),
		stop:        make(chan struct{}),
	}
	rn.Start()
	go n.applyLoop()
	go n.batcher()
	return n, nil
}

// Register adds the node's Raft service (used by the other nodes) to gs.
func (n *Node) Register(gs *grpc.Server) {
	raftpb.RegisterRaftServer(gs, &raftService{node: n.raft})
}

// ServerOptions are the gRPC server options a cluster node needs: Raft
// messages can be larger than gRPC's 4 MiB default.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{grpc.MaxRecvMsgSize(maxRaftMsg)}
}

// Close stops the node. Pending writes fail.
func (n *Node) Close() error {
	var err error
	n.closeOnce.Do(func() {
		close(n.stop)
		<-n.batcherDone // fails whatever is still queued
		n.raft.Stop()   // closes the Apply channel, which ends applyLoop
		<-n.applyDone
		n.mu.Lock()
		n.closed = true
		for idx, w := range n.waiters {
			w.ch <- result{err: broker.ErrClosed}
			delete(n.waiters, idx)
		}
		n.mu.Unlock()
		n.transport.close()
		err = errors.Join(n.b.Close(), n.storage.Close())
	})
	return err
}

// ID returns the node's ID.
func (n *Node) ID() string { return n.cfg.ID }

// Broker gives access to the local broker (tests, metrics).
func (n *Node) Broker() *broker.Broker { return n.b }

// RaftState reports the node's Raft term, role and leader.
func (n *Node) RaftState() raft.State { return n.raft.State() }

// IsLeader reports whether this node currently believes it is the leader.
func (n *Node) IsLeader() bool { return n.raft.State().Role == raft.Leader }

// ---------------------------------------------------------------------------
// Applying committed commands (every node)
// ---------------------------------------------------------------------------

func (n *Node) applyLoop() {
	defer close(n.applyDone)
	for msg := range n.raft.Apply() {
		res := n.apply(msg)

		n.mu.Lock()
		if w, ok := n.waiters[msg.Index]; ok {
			delete(n.waiters, msg.Index)
			if w.term != msg.Term {
				// A new leader overwrote our entry with its own.
				res = result{err: ErrLeadershipLost}
			}
			res.term = msg.Term
			w.ch <- res
		}
		// No-op entries (one per new leader) aren't delivered on Apply. If
		// one replaced an entry we were waiting for, the next delivered
		// index passes it: the entry is gone for good.
		for idx, w := range n.waiters {
			if idx < msg.Index {
				delete(n.waiters, idx)
				w.ch <- result{err: ErrLeadershipLost}
			}
		}
		n.mu.Unlock()
	}
}

// apply executes one committed command against the local broker. It must be
// deterministic: every node runs it on the same entries in the same order.
func (n *Node) apply(msg raft.ApplyMsg) result {
	cmd, err := decodeCommand(msg.Data)
	if err != nil {
		n.log.Error("skipping undecodable raft entry", "index", msg.Index, "err", err)
		return result{err: err}
	}
	var res result
	switch cmd.Op {
	case opBarrier:
	case opCreateTopic:
		var t *broker.Topic
		t, res.err = n.b.CreateTopic(cmd.Topic, cmd.Partitions)
		if res.err == nil {
			res.topic = t.Info()
		}
		// On replay the topic exists already: ErrTopicExists, nobody waits.
	case opProduce: // week 7a entries (one record each); still replayed
		res.partition = cmd.Partition
		res.offset, res.err = n.b.AppendRecord(cmd.Topic, cmd.Partition, cmd.Key, cmd.Value,
			time.UnixMilli(cmd.TimestampMs), broker.RaftPos{Index: msg.Index})
	case opBatch:
		res.batch = n.applyBatch(msg.Index, cmd.Batch)
	case opCommit:
		res.err = n.b.ApplyCommitOffset(cmd.Group, cmd.Topic, cmd.Partition, cmd.Offset, msg.Index)
	default:
		res.err = fmt.Errorf("unknown command %q", cmd.Op)
	}
	if errors.Is(res.err, broker.ErrAlreadyApplied) || errors.Is(res.err, broker.ErrAlreadyAppliedGone) {
		return result{} // replay after restart; nobody waits for it
	}
	if res.err != nil && cmd.Op != opCreateTopic {
		// The leader validates before proposing, so this means local
		// trouble (disk full, I/O error): this replica may now diverge.
		n.log.Error("applying raft entry failed", "index", msg.Index, "op", cmd.Op, "err", res.err)
	}
	return res
}

// ---------------------------------------------------------------------------
// Proposing (leader)
// ---------------------------------------------------------------------------

// propose replicates cmd and waits until it is committed and applied here.
func (n *Node) propose(ctx context.Context, cmd command) (result, error) {
	ctx, cancel := context.WithTimeout(ctx, n.cfg.CommitTimeout)
	defer cancel()
	idx, w, err := n.submit(ctx, cmd.encode())
	if err != nil {
		return result{}, err
	}
	return n.wait(ctx, idx, w)
}

// submit appends data to the Raft log (on the leader) and registers a
// waiter for its index.
func (n *Node) submit(ctx context.Context, data []byte) (uint64, *waiter, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return 0, nil, broker.ErrClosed
	}
	idx, term, err := n.raft.Propose(ctx, data)
	if err != nil {
		return 0, nil, n.mapRaftErr(err)
	}
	w := &waiter{term: term, ch: make(chan result, 1)}
	n.waiters[idx] = w
	return idx, w, nil
}

// wait waits for a submitted entry to be applied here.
func (n *Node) wait(ctx context.Context, idx uint64, w *waiter) (result, error) {
	select {
	case res := <-w.ch:
		return res, res.err
	case <-ctx.Done():
		n.mu.Lock()
		delete(n.waiters, idx)
		n.mu.Unlock()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return result{}, ErrCommitTimeout
		}
		return result{}, ctx.Err()
	}
}

func (n *Node) mapRaftErr(err error) error {
	var nl *raft.NotLeaderError
	if errors.As(err, &nl) {
		return n.notLeader(nl.Leader)
	}
	if errors.Is(err, raft.ErrStopped) {
		return broker.ErrClosed
	}
	return err
}

func (n *Node) notLeader(leaderID string) error {
	addr, ok := n.cfg.ClientAddrs[leaderID]
	if !ok {
		addr = n.cfg.Peers[leaderID]
	}
	return &NotLeaderError{LeaderID: leaderID, Addr: addr}
}

// requireLeader fails with a redirect unless this node is the leader.
func (n *Node) requireLeader() error {
	s := n.raft.State()
	if s.Role != raft.Leader {
		return n.notLeader(s.Leader)
	}
	return nil
}

// ensureReady makes sure this leader has applied every entry committed
// before its term. A newly elected leader may lag its own commit index (and
// entries from earlier terms only commit once one from its own term does),
// so it proposes a barrier and waits for it: once that's applied, so is
// everything before it. Done once per term: concurrent callers wait for
// the one barrier instead of each proposing their own (a herd of barriers,
// each holding n.mu through an fsync, was a measured bottleneck).
func (n *Node) ensureReady(ctx context.Context) error {
	if n.readyTerm.Load() == n.raft.State().Term {
		return nil
	}
	n.readyMu.Lock()
	defer n.readyMu.Unlock()
	if n.readyTerm.Load() == n.raft.State().Term {
		return nil // another caller just did it
	}
	res, err := n.propose(ctx, command{Op: opBarrier})
	if err != nil {
		return err
	}
	n.readyTerm.Store(res.term)
	return nil
}

// topic returns a topic on the leader, after making sure the leader has
// applied every earlier topic creation.
func (n *Node) topic(ctx context.Context, name string) (*broker.Topic, error) {
	if err := n.ensureReady(ctx); err != nil {
		return nil, err
	}
	return n.b.Topic(name)
}

// ---------------------------------------------------------------------------
// server.Backend
// ---------------------------------------------------------------------------

func (n *Node) CreateTopic(ctx context.Context, name string, partitions uint32) (broker.TopicInfo, error) {
	res, err := n.propose(ctx, command{Op: opCreateTopic, Topic: name, Partitions: partitions})
	return res.topic, err
}

func (n *Node) Topics() []broker.TopicInfo { return n.b.Topics() }

func (n *Node) Read(topic string, partition uint32, offset uint64) (broker.Record, error) {
	return n.b.Read(topic, partition, offset)
}

func (n *Node) WaitFor(ctx context.Context, topic string, partition uint32, offset uint64) error {
	return n.b.WaitFor(ctx, topic, partition, offset)
}

// Consumer groups are coordinated by the leader alone; membership lives in
// its memory. After a failover, members get "unknown member" from the new
// leader and rejoin (committed offsets are replicated, so nothing is lost).

func (n *Node) JoinGroup(ctx context.Context, group, topic, memberID string) (broker.Assignment, error) {
	if err := n.requireLeader(); err != nil {
		return broker.Assignment{}, err
	}
	if _, err := n.topic(ctx, topic); err != nil {
		return broker.Assignment{}, err
	}
	return n.b.JoinGroup(group, topic, memberID)
}

func (n *Node) Heartbeat(_ context.Context, group, memberID string) (broker.Assignment, error) {
	if err := n.requireLeader(); err != nil {
		return broker.Assignment{}, err
	}
	return n.b.Heartbeat(group, memberID)
}

func (n *Node) LeaveGroup(_ context.Context, group, memberID string) error {
	if err := n.requireLeader(); err != nil {
		return err
	}
	return n.b.LeaveGroup(group, memberID)
}

func (n *Node) CommitOffset(ctx context.Context, group, memberID string, generation uint64, partition uint32, offset uint64) error {
	if err := n.requireLeader(); err != nil {
		return err
	}
	topic, err := n.b.ValidateCommit(group, memberID, generation, partition)
	if err != nil {
		return err
	}
	_, err = n.propose(ctx, command{Op: opCommit, Group: group, Topic: topic, Partition: partition, Offset: offset})
	return err
}

// FetchOffsets is served by the leader, whose copy is the most up to date
// (a follower's could lag and cause extra redelivery).
func (n *Node) FetchOffsets(_ context.Context, group, topic string) (map[uint32]uint64, error) {
	if err := n.requireLeader(); err != nil {
		return nil, err
	}
	return n.b.FetchOffsets(group, topic), nil
}

func (n *Node) HeartbeatInterval() time.Duration { return n.b.HeartbeatInterval() }
