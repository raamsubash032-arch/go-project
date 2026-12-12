package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// Every test here also runs two always-on checkers (see network_test.go):
//   - Election Safety: at most one leader per term
//   - State Machine Safety: no two nodes ever apply different data at the
//     same index, and every node applies in increasing index order

func TestBasicAgreement(t *testing.T) {
	c := newCluster(t, 3)
	for i := 0; i < 10; i++ {
		c.one(fmt.Sprintf("cmd-%d", i), 3)
	}
	// Every node applied exactly the same sequence.
	var want []string
	for _, id := range c.ids {
		got := c.appliedSequence(id)
		if want == nil {
			want = got
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s applied %v, %s applied %v", c.ids[0], want, id, got)
		}
	}
	if len(want) != 10 {
		t.Fatalf("applied %d entries, want 10", len(want))
	}
}

func TestProposeOnFollowerIsRejected(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.checkOneLeader(c.ids)
	follower := without(c.ids, leader)[0]
	time.Sleep(testElectionMin) // let the follower learn who leads

	_, _, err := c.nodes[follower].Propose(context.Background(), []byte("x"))
	var nle *NotLeaderError
	if !errors.Is(err, ErrNotLeader) || !errors.As(err, &nle) {
		t.Fatalf("Propose on follower = %v, want NotLeaderError", err)
	}
	if nle.Leader != leader {
		t.Fatalf("leader hint = %q, want %q", nle.Leader, leader)
	}
}

func TestFollowerFailure(t *testing.T) {
	c := newCluster(t, 3)
	c.one("a", 3)

	// One follower down: the other two are still a majority, so we commit.
	leader := c.checkOneLeader(c.ids)
	down := without(c.ids, leader)[0]
	c.nw.setConnected(down, false)
	c.one("b", 2)
	c.one("c", 2)

	// It comes back and catches up on everything it missed.
	c.nw.setConnected(down, true)
	idx := c.one("d", 3)
	waitUntil(t, "the returning follower to apply everything", func() bool {
		return c.nApplied(idx, "d") == 3 && len(c.appliedSequence(down)) == 4
	})
}

func TestLeaderFailure(t *testing.T) {
	c := newCluster(t, 3)
	c.one("a", 3)

	old := c.checkOneLeader(c.ids)
	c.nw.setConnected(old, false)
	c.one("b", 2) // the remaining two elect a leader and commit

	// The old leader returns as a follower and gets the entries it missed.
	c.nw.setConnected(old, true)
	idx := c.one("c", 3)
	waitUntil(t, "old leader to catch up", func() bool { return c.nApplied(idx, "c") == 3 })
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 5)
	c.one("start", 5)

	// Leader keeps only one follower: 2 of 5 is not a majority.
	leader := c.checkOneLeader(c.ids)
	keep := without(c.ids, leader)[0]
	for _, id := range without(c.ids, leader, keep) {
		c.nw.setConnected(id, false)
	}
	index, _, err := c.nodes[leader].Propose(context.Background(), []byte("lonely"))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(4 * testElectionMax)
	if n := c.nApplied(index, "lonely"); n != 0 {
		t.Fatalf("entry applied on %d nodes without a majority", n)
	}

	// Majority back: the cluster makes progress again (the lonely entry may be
	// committed or replaced; State Machine Safety is checked either way).
	c.nw.heal()
	c.one("after", 5)
}

func TestConflictingLogsAreRepaired(t *testing.T) {
	c := newCluster(t, 5)
	c.one("base", 5)

	// Leader 1 is isolated and accepts entries that can never commit.
	leader1 := c.checkOneLeader(c.ids)
	c.nw.setConnected(leader1, false)
	for i := 0; i < 5; i++ {
		c.nodes[leader1].Propose(context.Background(), []byte(fmt.Sprintf("doomed-%d", i)))
	}

	// The other four elect a new leader and commit different entries at the
	// same indexes.
	rest := without(c.ids, leader1)
	for i := 0; i < 5; i++ {
		c.one(fmt.Sprintf("winner-%d", i), 4)
	}

	// Leader 1 returns: its conflicting entries must be overwritten, and it
	// must apply the winners. (Applying "doomed-*" would trip the safety checker.)
	c.nw.setConnected(leader1, true)
	idx := c.one("final", 5)
	waitUntil(t, "the old leader to converge", func() bool { return c.nApplied(idx, "final") == 5 })
	for _, v := range c.appliedSequence(leader1) {
		if len(v) > 6 && v[:6] == "doomed" {
			t.Fatalf("uncommitted entry %q was applied", v)
		}
	}
	_ = rest
}

// TestFastBackup: a follower far behind, with many conflicting entries,
// must be repaired in a few round trips, not one per entry.
func TestFastBackup(t *testing.T) {
	c := newCluster(t, 5)
	c.one("base", 5)

	// Leader + 1 follower get cut off together and pile up 50 uncommitted entries.
	leader1 := c.checkOneLeader(c.ids)
	buddy := without(c.ids, leader1)[0]
	others := without(c.ids, leader1, buddy)
	c.nw.partition([]string{leader1, buddy}, others)
	for i := 0; i < 50; i++ {
		c.nodes[leader1].Propose(context.Background(), []byte(fmt.Sprintf("stale-%d", i)))
	}

	// The majority side commits 50 different entries.
	for i := 0; i < 50; i++ {
		c.one(fmt.Sprintf("fresh-%d", i), 3)
	}

	// Heal: two nodes with 50 conflicting entries each must converge quickly.
	c.nw.heal()
	start := time.Now()
	idx := c.one("converged", 5)
	waitUntil(t, "all five to converge", func() bool { return c.nApplied(idx, "converged") == 5 })
	if d := time.Since(start); d > 5*time.Second { // generous for slow CI machines
		t.Fatalf("log repair took %v; conflict hints should make it fast", d)
	}
}

func TestCrashRestartKeepsLog(t *testing.T) {
	c := newCluster(t, 3)
	for i := 0; i < 5; i++ {
		c.one(fmt.Sprintf("before-%d", i), 3)
	}

	// Crash every node, then restart them all from their persisted logs.
	for _, id := range c.ids {
		c.crash(id)
	}
	for _, id := range c.ids {
		c.restart(id)
	}
	c.nw.heal()

	// After a restart nodes re-apply from index 1 (the commit index isn't
	// persisted): once a new leader commits, all old entries come back.
	idx := c.one("after", 3)
	waitUntil(t, "restarted nodes to re-apply the old entries", func() bool {
		for _, id := range c.ids {
			if len(c.appliedSequence(id)) != 6 {
				return false
			}
		}
		return c.nApplied(idx, "after") == 3
	})
}

func TestUnreliableAgreement(t *testing.T) {
	c := newCluster(t, 5)
	c.nw.setUnreliable(0.1, 5*time.Millisecond) // 10% message loss, random delays

	// Concurrent clients.
	done := make(chan struct{})
	for client := 0; client < 4; client++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for i := 0; i < 5; i++ {
				c.one(fmt.Sprintf("client%d-cmd%d", client, i), 1)
			}
		}()
	}
	for client := 0; client < 4; client++ {
		<-done
	}
	c.nw.setUnreliable(0, 0)
	idx := c.one("end", 5)
	waitUntil(t, "everyone to apply everything", func() bool { return c.nApplied(idx, "end") == 5 })
}

// TestChaos throws everything at the cluster at once: random crashes and
// restarts, partitions, message loss and concurrent proposals. Safety is
// checked continuously; at the end the cluster must still make progress.
func TestChaos(t *testing.T) {
	c := newCluster(t, 5)
	c.nw.setUnreliable(0.05, 5*time.Millisecond)

	stop := make(chan struct{})
	proposerDone := make(chan struct{})
	go func() { // a client proposing continuously to whoever will take it
		defer close(proposerDone)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			for _, id := range c.ids {
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				c.proposeTo(ctx, id, fmt.Sprintf("chaos-%d", i))
				cancel()
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	crashed := map[string]bool{}
	for round := 0; round < 15; round++ {
		switch rand.IntN(3) {
		case 0: // crash or restart a random node (keep a majority alive)
			id := c.ids[rand.IntN(len(c.ids))]
			if crashed[id] {
				c.restart(id)
				delete(crashed, id)
			} else if len(crashed) < 2 {
				c.crash(id)
				crashed[id] = true
			}
		case 1: // random partition
			perm := rand.Perm(len(c.ids))
			cut := 1 + rand.IntN(len(c.ids)-1)
			var a, b []string
			for i, p := range perm {
				if i < cut {
					a = append(a, c.ids[p])
				} else {
					b = append(b, c.ids[p])
				}
			}
			c.nw.partition(a, b)
		case 2:
			c.nw.partition() // heal links (crashed nodes stay down)
		}
		time.Sleep(time.Duration(50+rand.IntN(250)) * time.Millisecond)
	}

	close(stop)
	<-proposerDone
	for id := range crashed {
		c.restart(id)
	}
	c.nw.setUnreliable(0, 0)
	c.nw.heal()
	idx := c.one("survived", 5)
	waitUntil(t, "full convergence after chaos", func() bool { return c.nApplied(idx, "survived") == 5 })
}

// --- AppendEntries receiver rules, tested directly on one node ---

func TestFollowerTruncatesOnlyRealConflicts(t *testing.T) {
	ctx := context.Background()
	n := isolatedNode(t, &MemoryStorage{})
	e := func(i, term uint64) Entry { return Entry{Index: i, Term: term, Data: []byte(fmt.Sprint(i, "@", term))} }

	// Leader (term 2) sends entries 1-3.
	r, err := n.HandleAppendEntries(ctx, AppendEntriesArgs{Term: 2, LeaderID: "a",
		Entries: []Entry{e(1, 1), e(2, 2), e(3, 2)}})
	if err != nil || !r.Success {
		t.Fatalf("initial append: %+v %v", r, err)
	}

	// A delayed duplicate of an OLDER request (entries 1-2 only) must not
	// truncate entry 3.
	if r, _ := n.HandleAppendEntries(ctx, AppendEntriesArgs{Term: 2, LeaderID: "a",
		Entries: []Entry{e(1, 1), e(2, 2)}}); !r.Success {
		t.Fatal("duplicate rejected")
	}
	if got := n.State().LastLogIndex; got != 3 {
		t.Fatalf("duplicate request truncated the log to %d entries", got)
	}

	// Consistency check: prev entry (3, term 5) doesn't match ours (3, term 2).
	r, _ = n.HandleAppendEntries(ctx, AppendEntriesArgs{Term: 5, LeaderID: "b",
		PrevLogIndex: 3, PrevLogTerm: 5, Entries: []Entry{e(4, 5)}})
	if r.Success || r.ConflictTerm != 2 || r.ConflictIndex != 2 {
		t.Fatalf("mismatch reply = %+v, want ConflictTerm 2, ConflictIndex 2", r)
	}

	// Log too short: hint says where it ends.
	r, _ = n.HandleAppendEntries(ctx, AppendEntriesArgs{Term: 5, LeaderID: "b", PrevLogIndex: 10, PrevLogTerm: 5})
	if r.Success || r.ConflictTerm != 0 || r.ConflictIndex != 4 {
		t.Fatalf("short-log reply = %+v, want ConflictIndex 4", r)
	}

	// A real conflict at index 2 (term 5 vs our term 2): truncate from 2.
	r, _ = n.HandleAppendEntries(ctx, AppendEntriesArgs{Term: 5, LeaderID: "b",
		PrevLogIndex: 1, PrevLogTerm: 1, Entries: []Entry{e(2, 5)}})
	if !r.Success || n.State().LastLogIndex != 2 {
		t.Fatalf("conflict: %+v, log length %d, want 2", r, n.State().LastLogIndex)
	}
}

func TestFileStorageLog(t *testing.T) {
	dir := t.TempDir()
	s, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	e := func(i, term uint64, d string) Entry { return Entry{Index: i, Term: term, Data: []byte(d)} }
	if err := s.StoreEntries(1, []Entry{e(1, 1, "a"), e(2, 1, "b"), e(3, 2, "c")}); err != nil {
		t.Fatal(err)
	}
	if err := s.StoreEntries(3, []Entry{e(3, 3, "C"), e(4, 3, "D")}); err != nil { // replace from 3
		t.Fatal(err)
	}
	if err := s.StoreEntries(9, nil); err == nil {
		t.Fatal("a gap in the log should be rejected")
	}
	s.Close()

	// Simulate a crash mid-write: half a record at the end of the file.
	f, _ := os.OpenFile(filepath.Join(dir, "raft.log"), os.O_WRONLY|os.O_APPEND, 0)
	f.Write(encodeEntry(e(5, 3, "torn"))[:10])
	f.Close()

	s, err = NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err := s.LoadEntries()
	if err != nil {
		t.Fatal(err)
	}
	var vals []string
	for _, g := range got {
		vals = append(vals, fmt.Sprintf("%d@%d=%s", g.Index, g.Term, g.Data))
	}
	if want := []string{"1@1=a", "2@1=b", "3@3=C", "4@3=D"}; !slices.Equal(vals, want) {
		t.Fatalf("reloaded log = %v, want %v", vals, want)
	}
	// The torn tail was cut, so appending continues cleanly.
	if err := s.StoreEntries(5, []Entry{e(5, 4, "E")}); err != nil {
		t.Fatal(err)
	}
}

// --- helpers ---

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// appliedSequence returns a node's applied values in index order.
func (c *cluster) appliedSequence(id string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var idx []uint64
	for i := range c.applied[id] {
		idx = append(idx, i)
	}
	slices.Sort(idx)
	out := make([]string, len(idx))
	for i, k := range idx {
		out[i] = c.applied[id][k]
	}
	return out
}
