package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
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
	// HeartbeatInterval must be well below ElectionTimeoutMin. Default: 50 ms.
	HeartbeatInterval time.Duration

	// OnStateChange, if set, is called (from the node's goroutine) after every
	// change of term, role or known leader. It must not block.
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
	votes    map[string]bool // votes received in the current election
	timer    *time.Timer     // election timer (also the CheckQuorum timer for leaders)

	// lastContact: when each follower last answered us (leaders only).
	lastContact map[string]time.Time

	// --- channels into the run goroutine ---
	rpcs         chan rpcCall
	voteResults  chan voteResult
	appendResult chan appendResult

	// --- lifecycle ---
	ctx    context.Context // cancelled on Stop: aborts in-flight outgoing RPCs
	cancel context.CancelFunc
	done   chan struct{}

	// --- snapshot for State(), safe from any goroutine ---
	mu    sync.RWMutex
	state State
}

type rpcCall struct {
	vote   *RequestVoteArgs
	append *AppendEntriesArgs
	reply  chan rpcReply
}

type rpcReply struct {
	vote   RequestVoteReply
	append AppendEntriesReply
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
	term  uint64
	reply AppendEntriesReply
	err   error
}

// New creates a node and loads its persisted state. Call Start to run it.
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
	hs, err := cfg.Storage.LoadState()
	if err != nil {
		return nil, fmt.Errorf("raft: load state: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:          cfg,
		term:         hs.Term,
		votedFor:     hs.VotedFor,
		role:         Follower, // every node starts (and restarts) as a follower
		rpcs:         make(chan rpcCall),
		voteResults:  make(chan voteResult, len(cfg.Peers)),
		appendResult: make(chan appendResult, len(cfg.Peers)),
		ctx:          ctx,
		cancel:       cancel,
		done:         make(chan struct{}),
	}
	n.state = State{ID: cfg.ID, Term: n.term, Role: Follower}
	return n, nil
}

// Start runs the node in the background.
func (n *Node) Start() { go n.run() }

// Stop shuts the node down and waits for its goroutine to exit.
func (n *Node) Stop() {
	n.cancel()
	<-n.done
}

// State returns a snapshot of the node's term, role and known leader.
func (n *Node) State() State {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.state
}

// HandleRequestVote is called by the transport when a peer asks for a vote.
func (n *Node) HandleRequestVote(ctx context.Context, args RequestVoteArgs) (RequestVoteReply, error) {
	r, err := n.call(ctx, rpcCall{vote: &args})
	return r.vote, err
}

// HandleAppendEntries is called by the transport when a leader sends entries
// or a heartbeat.
func (n *Node) HandleAppendEntries(ctx context.Context, args AppendEntriesArgs) (AppendEntriesReply, error) {
	r, err := n.call(ctx, rpcCall{append: &args})
	return r.append, err
}

// call hands an RPC to the run goroutine and waits for its answer.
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
				// No word from a leader (or no election win) in time: start an election.
				n.startElection()
			}
			n.resetElectionTimer()

		case <-heartbeat.C:
			if n.role == Leader {
				n.broadcastHeartbeats()
			}

		case c := <-n.rpcs:
			var r rpcReply
			if c.vote != nil {
				r.vote, r.err = n.handleRequestVote(*c.vote)
			} else {
				r.append, r.err = n.handleAppendEntries(*c.append)
			}
			c.reply <- r

		case res := <-n.voteResults:
			n.handleVoteResult(res)

		case res := <-n.appendResult:
			n.handleAppendResult(res)
		}
	}
}

// startElection: increment the term, vote for ourselves, ask everyone else.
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
		n.becomeFollower(res.reply.Term, "") // someone is ahead of us
		return
	}
	// Ignore replies from an old election, or if we already won or lost.
	if n.role != Candidate || res.term != n.term || !res.reply.VoteGranted {
		return
	}
	n.votes[res.peer] = true
	if n.hasMajority(len(n.votes)) {
		n.becomeLeader()
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.leader = n.cfg.ID
	// Grace period: count every follower as just heard from.
	n.lastContact = make(map[string]time.Time, len(n.cfg.Peers))
	now := time.Now()
	for _, p := range n.cfg.Peers {
		n.lastContact[p] = now
	}
	n.publish()
	n.broadcastHeartbeats() // assert leadership immediately, before others time out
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

func (n *Node) broadcastHeartbeats() {
	args := AppendEntriesArgs{Term: n.term, LeaderID: n.cfg.ID}
	for _, peer := range n.cfg.Peers {
		go func() {
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.HeartbeatInterval*2)
			defer cancel()
			reply, err := n.cfg.Transport.AppendEntries(ctx, peer, args)
			select {
			case n.appendResult <- appendResult{peer: peer, term: args.Term, reply: reply, err: err}:
			case <-n.ctx.Done():
			}
		}()
	}
}

func (n *Node) handleAppendResult(res appendResult) {
	if res.err != nil {
		return
	}
	if res.reply.Term > n.term {
		// A follower has seen a newer term: we're a stale leader. Step down.
		n.becomeFollower(res.reply.Term, "")
		return
	}
	if n.role == Leader && res.term == n.term {
		n.lastContact[res.peer] = time.Now()
	}
	// Week 6: track per-follower replication progress here.
}

// checkQuorum makes a leader step down if it hasn't heard from a majority
// within the last election timeout.
//
// Plain Raft lets a leader cut off in a minority partition believe it's the
// leader forever: it never sees a higher term. It can't commit anything, but
// clients talking to it would be misled. etcd and others add this check.
func (n *Node) checkQuorum() {
	cutoff := time.Now().Add(-n.cfg.ElectionTimeoutMax)
	reachable := 1 // ourselves
	for _, p := range n.cfg.Peers {
		if n.lastContact[p].After(cutoff) {
			reachable++
		}
	}
	if !n.hasMajority(reachable) {
		n.becomeFollower(n.term, "")
	}
}

// handleRequestVote implements the RequestVote receiver rules (paper Figure 2).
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

// handleAppendEntries implements the AppendEntries receiver rules for
// heartbeats (paper Figure 2). Week 6 adds the log consistency check.
func (n *Node) handleAppendEntries(args AppendEntriesArgs) (AppendEntriesReply, error) {
	if args.Term < n.term {
		return AppendEntriesReply{Term: n.term}, nil // stale leader: tell it the new term
	}
	if args.Term == n.term && n.role == Leader {
		// Two leaders in one term would violate Election Safety; Raft's
		// voting rules make it impossible. Refuse rather than corrupt state.
		return AppendEntriesReply{Term: n.term}, fmt.Errorf("raft: two leaders in term %d (%s and %s)", n.term, n.cfg.ID, args.LeaderID)
	}
	// A valid leader for this (or a newer) term: follow it.
	if args.Term > n.term || n.role != Follower || n.leader != args.LeaderID {
		n.becomeFollower(args.Term, args.LeaderID)
	}
	n.resetElectionTimer()
	return AppendEntriesReply{Term: n.term, Success: true}, nil
}

// candidateLogUpToDate is the election restriction (paper §5.4.1): only vote
// for a candidate whose log is at least as up-to-date as ours, so a leader
// always holds every committed entry. Logs arrive in week 6; until then every
// log is empty and this is always true.
func (n *Node) candidateLogUpToDate(args RequestVoteArgs) bool {
	if args.LastLogTerm != n.lastLogTerm() {
		return args.LastLogTerm > n.lastLogTerm()
	}
	return args.LastLogIndex >= n.lastLogIndex()
}

func (n *Node) lastLogIndex() uint64 { return 0 } // week 6
func (n *Node) lastLogTerm() uint64  { return 0 } // week 6

func (n *Node) hasMajority(votes int) bool {
	return votes > (len(n.cfg.Peers)+1)/2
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

// publish updates the externally visible snapshot and notifies the observer.
func (n *Node) publish() {
	s := State{ID: n.cfg.ID, Term: n.term, Role: n.role, Leader: n.leader}
	n.mu.Lock()
	changed := s != n.state
	n.state = s
	n.mu.Unlock()
	if changed && n.cfg.OnStateChange != nil {
		n.cfg.OnStateChange(s)
	}
}
