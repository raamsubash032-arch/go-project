package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

// network is an in-memory fake network for testing Raft under failures:
// nodes can be disconnected, links cut (partitions), and messages dropped or
// delayed at random.
type network struct {
	mu        sync.Mutex
	nodes     map[string]*Node
	connected map[string]bool
	cut       map[[2]string]bool // directional: {from, to}
	dropRate  float64            // probability a request or reply is lost
	maxDelay  time.Duration      // random delay added to each delivery
}

var errUnreachable = errors.New("network: unreachable")

func newNetwork() *network {
	return &network{
		nodes:     map[string]*Node{},
		connected: map[string]bool{},
		cut:       map[[2]string]bool{},
	}
}

func (nw *network) register(id string, n *Node) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.nodes[id] = n
	nw.connected[id] = true
}

// setConnected connects or isolates a node from everyone.
func (nw *network) setConnected(id string, up bool) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.connected[id] = up
}

// partition splits the cluster: nodes can only talk within their own group.
func (nw *network) partition(groups ...[]string) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.cut = map[[2]string]bool{}
	groupOf := map[string]int{}
	for i, g := range groups {
		for _, id := range g {
			groupOf[id] = i
		}
	}
	for a := range nw.nodes {
		for b := range nw.nodes {
			if groupOf[a] != groupOf[b] {
				nw.cut[[2]string{a, b}] = true
			}
		}
	}
}

func (nw *network) heal() {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.cut = map[[2]string]bool{}
	for id := range nw.connected {
		nw.connected[id] = true
	}
}

func (nw *network) setUnreliable(dropRate float64, maxDelay time.Duration) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.dropRate, nw.maxDelay = dropRate, maxDelay
}

// route decides the fate of one message from -> to: the target node, a
// delay, and whether it gets through.
func (nw *network) route(from, to string) (*Node, time.Duration, bool) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	target := nw.nodes[to]
	ok := target != nil && nw.connected[from] && nw.connected[to] &&
		!nw.cut[[2]string{from, to}] && rand.Float64() >= nw.dropRate
	var delay time.Duration
	if nw.maxDelay > 0 {
		delay = rand.N(nw.maxDelay)
	}
	return target, delay, ok
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// deliver sends a request and its reply through the network. Either leg can
// be lost; a lost reply means the receiver DID process the request, which is
// the realistic, harder case.
func deliver[Req, Rep any](ctx context.Context, nw *network, from, to string, req Req,
	handle func(*Node, context.Context, Req) (Rep, error)) (Rep, error) {
	var zero Rep
	target, delay, ok := nw.route(from, to)
	if err := sleepCtx(ctx, delay); err != nil {
		return zero, err
	}
	if !ok {
		return zero, errUnreachable
	}
	rep, err := handle(target, ctx, req)
	if err != nil {
		return zero, err
	}
	if _, delay, ok := nw.route(to, from); !ok {
		return zero, errUnreachable
	} else if err := sleepCtx(ctx, delay); err != nil {
		return zero, err
	}
	return rep, nil
}

// transport is the Transport one node uses on the fake network.
type transport struct {
	nw   *network
	from string
}

func (t *transport) RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error) {
	return deliver(ctx, t.nw, t.from, peer, args, (*Node).HandleRequestVote)
}

func (t *transport) AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	return deliver(ctx, t.nw, t.from, peer, args, (*Node).HandleAppendEntries)
}

// ---------------------------------------------------------------------------
// cluster: a test harness of N nodes on one fake network.
// ---------------------------------------------------------------------------

type cluster struct {
	t        *testing.T
	nw       *network
	ids      []string
	nodesMu  sync.RWMutex // guards nodes writes vs. reads from other goroutines
	nodes    map[string]*Node
	storages map[string]*MemoryStorage

	// Election Safety checker: every leader ever observed, per term.
	mu            sync.Mutex
	leadersByTerm map[uint64]map[string]bool

	// State Machine Safety checker: what each node applied, and what was
	// applied at each index by anyone. Two different values at one index =
	// a Raft safety violation.
	applied   map[string]map[uint64]string // node -> index -> data
	lastApply map[string]uint64            // node -> last applied index
	committed map[uint64]string            // index -> data (first applier wins)
	appliers  sync.WaitGroup
}

// Test timing: shorter than production defaults so tests run fast, but with
// the same ratios (heartbeat << election timeout).
const (
	testElectionMin = 100 * time.Millisecond
	testElectionMax = 200 * time.Millisecond
	testHeartbeat   = 30 * time.Millisecond
)

func newCluster(t *testing.T, size int) *cluster {
	t.Helper()
	c := &cluster{
		t:             t,
		nw:            newNetwork(),
		nodes:         map[string]*Node{},
		storages:      map[string]*MemoryStorage{},
		leadersByTerm: map[uint64]map[string]bool{},
		applied:       map[string]map[uint64]string{},
		lastApply:     map[string]uint64{},
		committed:     map[uint64]string{},
	}
	for i := 0; i < size; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i))
	}
	for _, id := range c.ids {
		c.storages[id] = &MemoryStorage{}
		c.start(id)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.Stop()
		}
		c.appliers.Wait()
		c.checkElectionSafety()
	})
	return c
}

// start creates (or re-creates, after a crash) node id and runs it.
func (c *cluster) start(id string) {
	c.t.Helper()
	var peers []string
	for _, p := range c.ids {
		if p != id {
			peers = append(peers, p)
		}
	}
	n, err := New(Config{
		ID:                 id,
		Peers:              peers,
		Transport:          &transport{nw: c.nw, from: id},
		Storage:            c.storages[id], // survives restarts, like a disk
		ElectionTimeoutMin: testElectionMin,
		ElectionTimeoutMax: testElectionMax,
		HeartbeatInterval:  testHeartbeat,
		OnStateChange:      c.observe,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodesMu.Lock()
	c.nodes[id] = n
	c.nodesMu.Unlock()
	c.nw.register(id, n)

	// A restarted node rebuilds its state machine by re-applying from index 1.
	c.mu.Lock()
	c.applied[id] = map[uint64]string{}
	c.lastApply[id] = 0
	c.mu.Unlock()
	c.appliers.Add(1)
	go c.collectApplies(id, n.Apply())

	n.Start()
}

func (c *cluster) collectApplies(id string, ch <-chan ApplyMsg) {
	defer c.appliers.Done()
	for m := range ch {
		c.mu.Lock()
		if m.Index <= c.lastApply[id] {
			c.t.Errorf("ORDER VIOLATED: %s applied index %d after %d", id, m.Index, c.lastApply[id])
		}
		c.lastApply[id] = m.Index
		c.applied[id][m.Index] = string(m.Data)
		if prev, ok := c.committed[m.Index]; ok && prev != string(m.Data) {
			c.t.Errorf("STATE MACHINE SAFETY VIOLATED: index %d applied as %q on %s, but %q elsewhere",
				m.Index, m.Data, id, prev)
		}
		c.committed[m.Index] = string(m.Data)
		c.mu.Unlock()
	}
}

// nApplied counts nodes that applied exactly `data` at `index`.
func (c *cluster) nApplied(index uint64, data string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for _, m := range c.applied {
		if m[index] == data {
			count++
		}
	}
	return count
}

// one submits data and waits until at least `expected` nodes applied it.
// Like a real client, it tries every node until it finds the leader, and
// retries if a leader accepted the entry but lost it (e.g. it was isolated).
func (c *cluster) one(data string, expected int) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	start := 0
	for time.Now().Before(deadline) {
		for i := range c.ids {
			id := c.ids[(start+i)%len(c.ids)]
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			index, _, err := c.nodes[id].Propose(ctx, []byte(data))
			cancel()
			if err != nil {
				continue // not the leader, or stopped
			}
			// Found a leader: wait for the entry to be applied widely enough.
			wait := time.Now().Add(2 * time.Second)
			for time.Now().Before(wait) {
				if c.nApplied(index, data) >= expected {
					return index
				}
				time.Sleep(10 * time.Millisecond)
			}
			break // lost (leader deposed?): try again
		}
		start++
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("one(%q, %d): not committed in time", data, expected)
	return 0
}

// crash stops a node abruptly; restart brings it back with its persisted state.
func (c *cluster) crash(id string) {
	c.nodes[id].Stop()
	c.nw.setConnected(id, false)
}

func (c *cluster) restart(id string) { c.start(id) }

// proposeTo proposes on node id; safe to call from any goroutine.
func (c *cluster) proposeTo(ctx context.Context, id, data string) {
	c.nodesMu.RLock()
	n := c.nodes[id]
	c.nodesMu.RUnlock()
	n.Propose(ctx, []byte(data))
}

func (c *cluster) observe(s State) {
	if s.Role != Leader {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leadersByTerm[s.Term] == nil {
		c.leadersByTerm[s.Term] = map[string]bool{}
	}
	c.leadersByTerm[s.Term][s.ID] = true
}

// checkElectionSafety: Raft's core guarantee, checked over the WHOLE test,
// not just at the end: at most one leader was ever elected in any term.
func (c *cluster) checkElectionSafety() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for term, leaders := range c.leadersByTerm {
		if len(leaders) > 1 {
			c.t.Errorf("ELECTION SAFETY VIOLATED: term %d had %d leaders: %v", term, len(leaders), leaders)
		}
	}
}

// checkOneLeader waits until the given nodes agree on exactly one leader
// (the one in the highest term among them) and returns it.
func (c *cluster) checkOneLeader(among []string) string {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(testElectionMax)
		leaders := map[uint64][]string{}
		var top uint64
		for _, id := range among {
			s := c.nodes[id].State()
			if s.Role == Leader {
				leaders[s.Term] = append(leaders[s.Term], id)
				top = max(top, s.Term)
			}
		}
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
		}
		if len(leaders) > 0 {
			return leaders[top][0]
		}
	}
	c.t.Fatalf("no leader elected among %v", among)
	return ""
}

// checkNoLeader asserts that none of the given nodes thinks it's the leader.
func (c *cluster) checkNoLeader(among []string) {
	c.t.Helper()
	for _, id := range among {
		if s := c.nodes[id].State(); s.Role == Leader {
			c.t.Fatalf("%s is leader in term %d, expected no leader among %v", id, s.Term, among)
		}
	}
}

// terms returns the current term of every given node.
func (c *cluster) terms(among []string) map[string]uint64 {
	out := map[string]uint64{}
	for _, id := range among {
		out[id] = c.nodes[id].State().Term
	}
	return out
}

func without(ids []string, drop ...string) []string {
	var out []string
	for _, id := range ids {
		skip := false
		for _, d := range drop {
			if id == d {
				skip = true
			}
		}
		if !skip {
			out = append(out, id)
		}
	}
	return out
}
