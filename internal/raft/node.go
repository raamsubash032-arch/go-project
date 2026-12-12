package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

// Config configures a Node.
type Config struct {
	ID        string
	Peers     []string // IDs of the OTHER nodes in the cluster
	Transport Transport
	Storage   Storage

	// Election timeouts are randomized in [Min, Max) so nodes rarely time out
	// together and split the vote (paper §5.2). Defaults: 150-300 ms.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	// HeartbeatInterval must be well below ElectionTimeoutMin. Default: Min/3.
	HeartbeatInterval time.Duration
	// MaxEntriesPerAppend caps one AppendEntries batch. Default: 256.
	MaxEntriesPerAppend int

	// OnStateChange, if set, is called (from the node's goroutine) after every
	// change of term, role, known leader, log length or commit index. It must
	// not block.
	OnStateChange func(State)
}

// Node is one Raft server.
type Node struct {
	cfg Config

	// --- owned by the run goroutine; never touched elsewhere ---
	term     uint64
	votedFor string
	role     Role
	leader   string
	log      []Entry // log[i].Index == i+1; index 0 is the empty "before the log"
	commit   uint64  // highest index known to be committed
	queued   uint64  // highest index handed to the applier
	votes    map[string]bool
	timer    *time.Timer // election timer (CheckQuorum timer for leaders)

	// leader-only replication state, per follower (paper Figure 2)
	nextIndex   map[string]uint64    // next entry to send
	matchIndex  map[string]uint64    // highest entry known to be replicated
	inflight    map[string]bool      // one AppendEntries in flight per follower
	lastContact map[string]time.Time // for CheckQuorum

	// --- channels into the run goroutine ---
	rpcs        chan rpcCall
	voteResults chan voteResult
	appendRes   chan appendResult

	// --- applier: delivers committed entries without blocking the loop ---
	applyMu     sync.Mutex
	applyQueue  []Entry
	applySignal chan struct{}
	applyCh     chan ApplyMsg
	applierDone chan struct{}

	// --- lifecycle ---
	ctx    context.Context // cancelled on Stop: aborts in-flight outgoing RPCs
	cancel context.CancelFunc
	done   chan struct{}

	// --- snapshot for State(), safe from any goroutine ---
	mu    sync.RWMutex
	state State
}

type rpcCall struct {
	vote    *RequestVoteArgs
	append  *AppendEntriesArgs
	propose []byte
	isProp  bool
	reply   chan rpcReply
}

type rpcReply struct {
	vote   RequestVoteReply
	append AppendEntriesReply
	index  uint64
	term   uint64
	err    error
}

type voteResult struct {
	peer  string
	term  uint64 // the term the request was sent in
	reply RequestVoteReply
	err   error
}

type appendResult struct {
	peer  string
	args  AppendEntriesArgs // what we sent, to know what a success covers
	reply AppendEntriesReply
	err   error
}

// New creates a node and loads its persisted state and log. Call Start.
func New(cfg Config) (*Node, error) {
	if cfg.ID == "" || cfg.Transport == nil || cfg.Storage == nil {
		return nil, errors.New("raft: ID, Transport and Storage are required")
	}
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 150 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax <= cfg.ElectionTimeoutMin {
		cfg.ElectionTimeoutMax = 2 * cfg.ElectionTimeoutMin
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = cfg.ElectionTimeoutMin / 3
	}
	if cfg.MaxEntriesPerAppend == 0 {
		cfg.MaxEntriesPerAppend = 256
	}
	hs, err := cfg.Storage.LoadState()
	if err != nil {
		return nil, fmt.Errorf("raft: load state: %w", err)
	}
	entries, err := cfg.Storage.LoadEntries()
	if err != nil {
		return nil, fmt.Errorf("raft: load log: %w", err)
	}
	for i, e := range entries {
		if e.Index != uint64(i)+1 {
			return nil, fmt.Errorf("raft: log entry %d has index %d", i+1, e.Index)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:         cfg,
		term:        hs.Term,
		votedFor:    hs.VotedFor,
		role:        Follower, // every node starts (and restarts) as a follower
		log:         entries,
		rpcs:        make(chan rpcCall),
		voteResults: make(chan voteResult, len(cfg.Peers)),
		appendRes:   make(chan appendResult, len(cfg.Peers)),
		applySignal: make(chan struct{}, 1),
		applyCh:     make(chan ApplyMsg, 64),
		applierDone: make(chan struct{}),
		ctx:         ctx,
		cancel:      cancel,
		done:        make(chan struct{}),
	}
	// The commit index is volatile (paper Figure 2): after a restart it is
	// relearned from the leader, and entries are re-applied from index 1.
	n.state = n.snapshot()
	return n, nil
}

// Start runs the node in the background.
func (n *Node) Start() {
	go n.run()
	go n.applier()
}

// Stop shuts the node down and waits for its goroutines to exit. The Apply()
// channel is closed.
func (n *Node) Stop() {
	n.cancel()
	<-n.done
	<-n.applierDone
}

// State returns a snapshot of the node's term, role, leader and log progress.
func (n *Node) State() State {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state
}

// Apply returns the channel of committed entries, in log order, starting
// from index 1 after every (re)start. The channel is closed by Stop.
func (n *Node) Apply() <-chan ApplyMsg { return n.applyCh }

// Propose appends data to the log if this node is the leader and returns the
// index and term it was given. It returns as soon as the entry is in the
// leader's (durable) log: wait for it on Apply() to know it's committed.
//
// An entry can still be lost if the leader fails before replicating it; a
// client that sees a different entry applied at `index` knows to retry.
// Returns a *NotLeaderError (errors.Is ErrNotLeader) on followers.
func (n *Node) Propose(ctx context.Context, data []byte) (index, term uint64, err error) {
	r, err := n.call(ctx, rpcCall{propose: data, isProp: true})
	return r.index, r.term, err
}

// HandleRequestVote is called by the transport when a peer asks for a vote.
func (n *Node) HandleRequestVote(ctx context.Context, args RequestVoteArgs) (RequestVoteReply, error) {
	r, err := n.call(ctx, rpcCall{vote: &args})
	return r.vote, err
}

// HandleAppendEntries is called by the transport for entries or heartbeats.
func (n *Node) HandleAppendEntries(ctx context.Context, args AppendEntriesArgs) (AppendEntriesReply, error) {
	r, err := n.call(ctx, rpcCall{append: &args})
	return r.append, err
}

// call hands a request to the run goroutine and waits for its answer.
func (n *Node) call(ctx context.Context, c rpcCall) (rpcReply, error) {
	c.reply = make(chan rpcReply, 1)
	select {
	case n.rpcs <- c:
	case <-ctx.Done():
		return rpcReply{}, ctx.Err()
	case <-n.done:
		return rpcReply{}, ErrStopped
	}
	select {
	case r := <-c.reply:
		return r, r.err
	case <-ctx.Done():
		return rpcReply{}, ctx.Err()
	case <-n.done:
		return rpcReply{}, ErrStopped
	}
}

// applier delivers committed entries on applyCh. It runs separately so a slow
// consumer can never stall elections or replication.
func (n *Node) applier() {
	defer close(n.applierDone)
	defer close(n.applyCh)
	for {
		select {
		case <-n.applySignal:
		case <-n.ctx.Done():
			return
		}
		n.applyMu.Lock()
		batch := n.applyQueue
		n.applyQueue = nil
		n.applyMu.Unlock()
		for _, e := range batch {
			if e.Type == EntryNoop {
				continue
			}
			select {
			case n.applyCh <- ApplyMsg{Index: e.Index, Term: e.Term, Data: e.Data}:
			case <-n.ctx.Done():
				return
			}
		}
	}
}

// ---------------------------------------------------------------------------
// The event loop. Everything below runs only on the run goroutine.
// ---------------------------------------------------------------------------

func (n *Node) run() {
	defer close(n.done)
	n.timer = time.NewTimer(n.randomElectionTimeout())
	defer n.timer.Stop()
	heartbeat := time.NewTicker(n.cfg.HeartbeatInterval)
	defer heartbeat.Stop()

	for {
		select {
		case <-n.ctx.Done():
			return

		case <-n.timer.C:
			if n.role == Leader {
				n.checkQuorum()
			} else {
				// No word from a leader (or no election win) in time.
				n.startElection()
			}
			n.resetElectionTimer()

		case <-heartbeat.C:
			if n.role == Leader {
				n.replicateAll() // carries new entries, or is a plain heartbeat
			}

		case c := <-n.rpcs:
			var r rpcReply
			switch {
			case c.vote != nil:
				r.vote, r.err = n.handleRequestVote(*c.vote)
			case c.append != nil:
				r.append, r.err = n.handleAppendEntries(*c.append)
			case c.isProp:
				r.index, r.term, r.err = n.handlePropose(c.propose)
			}
			c.reply <- r

		case res := <-n.voteResults:
			n.handleVoteResult(res)

		case res := <-n.appendRes:
			n.handleAppendResult(res)
		}
	}
}

// --- log helpers ---

func (n *Node) lastLogIndex() uint64 { return uint64(len(n.log)) }
func (n *Node) lastLogTerm() uint64  { return n.termAt(n.lastLogIndex()) }

// termAt returns the term of the entry at index (0 for index 0).
func (n *Node) termAt(index uint64) uint64 {
	if index == 0 || index > uint64(len(n.log)) {
		return 0
	}
	return n.log[index-1].Term
}

// appendToLog durably replaces everything from index `from` with entries.
func (n *Node) appendToLog(from uint64, entries []Entry) error {
	if from <= n.commit {
		// Committed entries are permanent (Log Matching + Leader Completeness).
		// Reaching this would mean a bug in the safety rules: refuse loudly.
		return fmt.Errorf("raft: SAFETY: refusing to overwrite committed entry %d (commit %d)", from, n.commit)
	}
	if err := n.cfg.Storage.StoreEntries(from, entries); err != nil {
		return err
	}
	n.log = append(n.log[:from-1], entries...)
	return nil
}

// --- elections (week 5) ---

func (n *Node) startElection() {
	n.term++
	n.role = Candidate
	n.votedFor = n.cfg.ID
	n.leader = ""
	if err := n.persist(); err != nil {
		// Can't campaign without durably recording our own vote. Back off as
		// a follower; the timer will trigger another attempt.
		n.role = Follower
		n.publish()
		return
	}
	n.votes = map[string]bool{n.cfg.ID: true}
	n.publish()

	if n.hasMajority(len(n.votes)) { // single-node cluster
		n.becomeLeader()
		return
	}

	args := RequestVoteArgs{
		Term:         n.term,
		CandidateID:  n.cfg.ID,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}
	for _, peer := range n.cfg.Peers {
		go func() {
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeoutMin)
			defer cancel()
			reply, err := n.cfg.Transport.RequestVote(ctx, peer, args)
			select {
			case n.voteResults <- voteResult{peer: peer, term: args.Term, reply: reply, err: err}:
			case <-n.ctx.Done():
			}
		}()
	}
}

func (n *Node) handleVoteResult(res voteResult) {
	if res.err != nil {
		return // unreachable peer: the next election will try again
	}
	if res.reply.Term > n.term {
		n.becomeFollower(res.reply.Term, "")
		return
	}
	if n.role != Candidate || res.term != n.term || !res.reply.VoteGranted {
		return // reply from an old election, or we already won or lost
	}
	n.votes[res.peer] = true
	if n.hasMajority(len(n.votes)) {
		n.becomeLeader()
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.cfg.ID
	now := time.Now()
	n.nextIndex = make(map[string]uint64, len(n.cfg.Peers))
	n.matchIndex = make(map[string]uint64, len(n.cfg.Peers))
	n.inflight = make(map[string]bool, len(n.cfg.Peers))
	n.lastContact = make(map[string]time.Time, len(n.cfg.Peers))
	for _, p := range n.cfg.Peers {
		n.nextIndex[p] = n.lastLogIndex() + 1 // optimistic: assume followers match us
		n.matchIndex[p] = 0
		n.lastContact[p] = now // CheckQuorum grace period
	}

	// Append a no-op for our term (paper §8): it lets us commit, and thereby
	// learn, every entry from earlier terms.
	noop := Entry{Index: n.lastLogIndex() + 1, Term: n.term, Type: EntryNoop}
	if err := n.appendToLog(noop.Index, []Entry{noop}); err != nil {
		n.becomeFollower(n.term, "") // can't lead without a working disk
		return
	}
	n.publish()
	n.advanceCommit() // single-node cluster commits immediately
	n.replicateAll()
}

// becomeFollower steps down. A higher term always wins: adopt it and forget
// our vote (it was for an older term).
func (n *Node) becomeFollower(term uint64, leader string) {
	if term > n.term {
		n.term = term
		n.votedFor = ""
		// If this fails we still step down; the term is re-learned from the
		// next message. Votes are only granted after a successful persist.
		n.persist()
	}
	n.role = Follower
	n.leader = leader
	n.publish()
}

func (n *Node) handleRequestVote(args RequestVoteArgs) (RequestVoteReply, error) {
	if args.Term < n.term {
		return RequestVoteReply{Term: n.term}, nil // stale candidate
	}
	if args.Term > n.term {
		n.becomeFollower(args.Term, "")
	}
	canVote := n.votedFor == "" || n.votedFor == args.CandidateID // one vote per term
	if !canVote || !n.candidateLogUpToDate(args) {
		return RequestVoteReply{Term: n.term}, nil
	}
	n.votedFor = args.CandidateID
	if err := n.persist(); err != nil {
		n.votedFor = "" // never grant a vote we couldn't record durably
		return RequestVoteReply{}, err
	}
	n.resetElectionTimer() // granting a vote: give the candidate time to win
	n.publish()
	return RequestVoteReply{Term: n.term, VoteGranted: true}, nil
}

// candidateLogUpToDate is the election restriction (paper §5.4.1): vote only
// for a candidate whose log is at least as up-to-date as ours (higher last
// term, or same last term and at least as long). Since a committed entry is on
// a majority, and a winner needs a majority of votes, every new leader is
// guaranteed to hold every committed entry (Leader Completeness).
func (n *Node) candidateLogUpToDate(args RequestVoteArgs) bool {
	if args.LastLogTerm != n.lastLogTerm() {
		return args.LastLogTerm > n.lastLogTerm()
	}
	return args.LastLogIndex >= n.lastLogIndex()
}

// checkQuorum makes a leader step down if it hasn't heard from a majority
// within the last election timeout (see DECISIONS.md: found by a test).
func (n *Node) checkQuorum() {
	cutoff := time.Now().Add(-n.cfg.ElectionTimeoutMax)
	reachable := 1
	for _, p := range n.cfg.Peers {
		if n.lastContact[p].After(cutoff) {
			reachable++
		}
	}
	if !n.hasMajority(reachable) {
		n.becomeFollower(n.term, "")
	}
}

// --- replication (week 6) ---

func (n *Node) handlePropose(data []byte) (uint64, uint64, error) {
	if n.role != Leader {
		return 0, 0, &NotLeaderError{Leader: n.leader}
	}
	e := Entry{Index: n.lastLogIndex() + 1, Term: n.term, Type: EntryNormal, Data: data}
	if err := n.appendToLog(e.Index, []Entry{e}); err != nil {
		return 0, 0, err
	}
	n.publish()
	n.advanceCommit() // single-node cluster
	n.replicateAll()  // don't wait for the next heartbeat
	return e.Index, e.Term, nil
}

func (n *Node) replicateAll() {
	for _, p := range n.cfg.Peers {
		n.sendAppend(p)
	}
}

// sendAppend sends the follower everything from nextIndex on (in batches),
// or an empty heartbeat if it's up to date.
func (n *Node) sendAppend(peer string) {
	if n.inflight[peer] {
		return // one request at a time per follower keeps reasoning simple
	}
	next := n.nextIndex[peer]
	prev := next - 1
	end := min(n.lastLogIndex(), prev+uint64(n.cfg.MaxEntriesPerAppend))
	args := AppendEntriesArgs{
		Term:         n.term,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: prev,
		PrevLogTerm:  n.termAt(prev),
		LeaderCommit: n.commit,
		// Clone: our log's backing array can be reused after we step down and
		// truncate, while this request is still in flight.
		Entries: slices.Clone(n.log[prev:end]),
	}
	n.inflight[peer] = true
	go func() {
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeoutMin)
		defer cancel()
		reply, err := n.cfg.Transport.AppendEntries(ctx, peer, args)
		select {
		case n.appendRes <- appendResult{peer: peer, args: args, reply: reply, err: err}:
		case <-n.ctx.Done():
		}
	}()
}

func (n *Node) handleAppendResult(res appendResult) {
	if n.inflight != nil {
		delete(n.inflight, res.peer)
	}
	if res.err != nil {
		return // retried on the next heartbeat
	}
	if res.reply.Term > n.term {
		n.becomeFollower(res.reply.Term, "") // we're a stale leader
		return
	}
	if n.role != Leader || res.args.Term != n.term {
		return // reply to a request from an older term
	}
	n.lastContact[res.peer] = time.Now()

	if res.reply.Success {
		// Everything we sent is now on the follower. Compute from the request,
		// not from nextIndex: replies can arrive late or out of order.
		match := res.args.PrevLogIndex + uint64(len(res.args.Entries))
		if match > n.matchIndex[res.peer] {
			n.matchIndex[res.peer] = match
		}
		n.nextIndex[res.peer] = max(n.nextIndex[res.peer], n.matchIndex[res.peer]+1)
		n.advanceCommit()
	} else {
		// Consistency check failed: back up using the follower's hint.
		next := res.reply.ConflictIndex
		if res.reply.ConflictTerm != 0 {
			if last := n.lastIndexOfTerm(res.reply.ConflictTerm); last > 0 {
				next = last + 1 // we have that term: resume right after our last entry of it
			}
		}
		// Never go below what's known to match, never past the end.
		next = max(next, n.matchIndex[res.peer]+1, 1)
		next = min(next, n.lastLogIndex()+1)
		n.nextIndex[res.peer] = next
	}

	if n.nextIndex[res.peer] <= n.lastLogIndex() {
		n.sendAppend(res.peer) // more to send: keep the follower catching up
	}
}

func (n *Node) lastIndexOfTerm(term uint64) uint64 {
	for i := len(n.log) - 1; i >= 0; i-- {
		if n.log[i].Term == term {
			return n.log[i].Index
		}
		if n.log[i].Term < term {
			break
		}
	}
	return 0
}

// advanceCommit commits the highest index stored on a majority, but ONLY if
// that entry is from the current term (paper §5.4.2 and Figure 8: counting
// replicas of an older-term entry is unsafe). Earlier entries are then
// committed indirectly, by the Log Matching property.
func (n *Node) advanceCommit() {
	for idx := n.lastLogIndex(); idx > n.commit; idx-- {
		if n.termAt(idx) != n.term {
			break // older terms only get committed indirectly
		}
		count := 1 // the leader itself
		for _, p := range n.cfg.Peers {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		if n.hasMajority(count) {
			n.setCommit(idx)
			return
		}
	}
}

func (n *Node) setCommit(idx uint64) {
	if idx <= n.commit {
		return
	}
	n.commit = idx
	// Hand newly committed entries to the applier.
	n.applyMu.Lock()
	n.applyQueue = append(n.applyQueue, n.log[n.queued:n.commit]...)
	n.applyMu.Unlock()
	n.queued = n.commit
	select {
	case n.applySignal <- struct{}{}:
	default: // already signalled
	}
	n.publish()
}

// handleAppendEntries implements the AppendEntries receiver (paper Figure 2).
func (n *Node) handleAppendEntries(args AppendEntriesArgs) (AppendEntriesReply, error) {
	if args.Term < n.term {
		return AppendEntriesReply{Term: n.term}, nil // stale leader: tell it the new term
	}
	if args.Term == n.term && n.role == Leader {
		return AppendEntriesReply{Term: n.term},
			fmt.Errorf("raft: SAFETY: two leaders in term %d (%s and %s)", n.term, n.cfg.ID, args.LeaderID)
	}
	if args.Term > n.term || n.role != Follower || n.leader != args.LeaderID {
		n.becomeFollower(args.Term, args.LeaderID)
	}
	n.resetElectionTimer()

	// Consistency check: we must already have the entry right before the new
	// ones, with the same term. If not, tell the leader where we diverge.
	if args.PrevLogIndex > n.lastLogIndex() {
		return AppendEntriesReply{Term: n.term, ConflictIndex: n.lastLogIndex() + 1}, nil
	}
	if t := n.termAt(args.PrevLogIndex); t != args.PrevLogTerm {
		first := args.PrevLogIndex
		for first > 1 && n.termAt(first-1) == t {
			first--
		}
		return AppendEntriesReply{Term: n.term, ConflictTerm: t, ConflictIndex: first}, nil
	}

	// Append new entries. Skip ones we already have (this request may be a
	// late duplicate); truncate only at a real conflict. Truncating on a mere
	// duplicate could delete entries a newer request already added.
	for i, e := range args.Entries {
		if e.Index <= n.lastLogIndex() && n.termAt(e.Index) == e.Term {
			continue
		}
		if err := n.appendToLog(e.Index, args.Entries[i:]); err != nil {
			return AppendEntriesReply{}, err
		}
		n.publish()
		break
	}

	// Commit what the leader has committed, but only up to the last entry this
	// request vouched for: beyond that our log may still differ from the leader's.
	lastNew := args.PrevLogIndex + uint64(len(args.Entries))
	if args.LeaderCommit > n.commit {
		n.setCommit(min(args.LeaderCommit, lastNew))
	}
	return AppendEntriesReply{Term: n.term, Success: true}, nil
}

// --- small helpers ---

func (n *Node) hasMajority(count int) bool {
	return count > (len(n.cfg.Peers)+1)/2
}

func (n *Node) persist() error {
	return n.cfg.Storage.SaveState(HardState{Term: n.term, VotedFor: n.votedFor})
}

func (n *Node) randomElectionTimeout() time.Duration {
	lo, hi := n.cfg.ElectionTimeoutMin, n.cfg.ElectionTimeoutMax
	return lo + rand.N(hi-lo)
}

// resetElectionTimer restarts the countdown with a fresh random timeout.
// (Since Go 1.23, Reset also discards an already-fired, unread tick.)
func (n *Node) resetElectionTimer() {
	n.timer.Reset(n.randomElectionTimeout())
}

func (n *Node) snapshot() State {
	return State{
		ID: n.cfg.ID, Term: n.term, Role: n.role, Leader: n.leader,
		LastLogIndex: n.lastLogIndex(), CommitIndex: n.commit,
	}
}

// publish updates the externally visible snapshot and notifies the observer.
func (n *Node) publish() {
	s := n.snapshot()
	n.mu.Lock()
	changed := s != n.state
	n.state = s
	n.mu.Unlock()
	if changed && n.cfg.OnStateChange != nil {
		n.cfg.OnStateChange(s)
	}
}
