package raft

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"
)

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.checkOneLeader(c.ids)

	// Everyone agrees on the term and on who the leader is.
	time.Sleep(2 * testElectionMax)
	terms := c.terms(c.ids)
	for _, id := range c.ids {
		s := c.nodes[id].State()
		if s.Term != terms[leader] || s.Leader != leader {
			t.Fatalf("%s: term %d leader %q; want term %d leader %q", id, s.Term, s.Leader, terms[leader], leader)
		}
	}

	// With no failures, heartbeats prevent any new election.
	time.Sleep(4 * testElectionMax)
	for id, term := range c.terms(c.ids) {
		if term != terms[leader] {
			t.Fatalf("%s moved to term %d with no failures (was %d)", id, term, terms[leader])
		}
	}
}

func TestReElection(t *testing.T) {
	c := newCluster(t, 3)
	leader1 := c.checkOneLeader(c.ids)

	// Leader cut off: the other two elect a new leader in a higher term.
	c.nw.setConnected(leader1, false)
	rest := without(c.ids, leader1)
	leader2 := c.checkOneLeader(rest)
	if leader2 == leader1 {
		t.Fatal("isolated leader still leads the majority")
	}

	// Old leader returns: it sees the higher term and steps down. One leader.
	c.nw.setConnected(leader1, true)
	leader := c.checkOneLeader(c.ids)
	if s := c.nodes[leader1].State(); s.Role == Leader && leader != leader1 {
		t.Fatalf("old leader %s didn't step down", leader1)
	}

	// No majority (2 of 3 gone): nobody can be elected.
	c.nw.setConnected(leader, false)
	other := without(c.ids, leader)[0]
	c.nw.setConnected(other, false)
	time.Sleep(4 * testElectionMax)
	c.checkNoLeader(without(c.ids, leader, other))

	// Majority restored: a leader is elected again.
	c.nw.setConnected(other, true)
	c.checkOneLeader(without(c.ids, leader))
}

func TestManyElections(t *testing.T) {
	c := newCluster(t, 7)
	c.checkOneLeader(c.ids)

	for round := 0; round < 8; round++ {
		// Disconnect 3 random nodes; the 4 left are still a majority of 7.
		perm := rand.Perm(len(c.ids))
		down := []string{c.ids[perm[0]], c.ids[perm[1]], c.ids[perm[2]]}
		for _, id := range down {
			c.nw.setConnected(id, false)
		}
		c.checkOneLeader(without(c.ids, down...))
		for _, id := range down {
			c.nw.setConnected(id, true)
		}
	}
	c.checkOneLeader(c.ids)
}

func TestPartition(t *testing.T) {
	c := newCluster(t, 5)
	c.checkOneLeader(c.ids)

	// Split 2 | 3. Only the majority side can elect a leader.
	minority, majority := c.ids[:2], c.ids[2:]
	c.nw.partition(minority, majority)
	c.checkOneLeader(majority)
	time.Sleep(4 * testElectionMax)
	c.checkNoLeader(minority)

	// Heal: the cluster converges on a single leader again.
	c.nw.heal()
	c.checkOneLeader(c.ids)
}

func TestUnreliableNetwork(t *testing.T) {
	c := newCluster(t, 5)
	c.nw.setUnreliable(0.2, 10*time.Millisecond) // 20% of messages lost, random delays
	for round := 0; round < 5; round++ {
		leader := c.checkOneLeader(c.ids)
		c.nw.setConnected(leader, false)
		c.checkOneLeader(without(c.ids, leader))
		c.nw.setConnected(leader, true)
	}
	// Election Safety is checked for every term in t.Cleanup.
}

func TestCrashAndRestart(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.checkOneLeader(c.ids)
	termBefore := c.nodes[leader].State().Term

	c.crash(leader)
	c.checkOneLeader(without(c.ids, leader))

	// The restarted node comes back as a follower with its persisted term
	// (not 0) and joins the new leader.
	c.restart(leader)
	if s := c.nodes[leader].State(); s.Term < termBefore || s.Role != Follower {
		t.Fatalf("restarted node: term %d role %v; want term >= %d as follower", s.Term, s.Role, termBefore)
	}
	c.checkOneLeader(c.ids)
}

func TestSingleNodeCluster(t *testing.T) {
	c := newCluster(t, 1)
	if leader := c.checkOneLeader(c.ids); leader != "n0" {
		t.Fatalf("leader = %q, want n0", leader)
	}
}

// --- RequestVote rules, tested directly on a single node ---

// isolatedNode is a node whose peers never answer, driven by direct RPCs.
// Long timeouts keep it from starting its own elections during the test.
func isolatedNode(t *testing.T, storage Storage) *Node {
	t.Helper()
	n, err := New(Config{
		ID:                 "me",
		Peers:              []string{"a", "b"},
		Transport:          &transport{nw: newNetwork(), from: "me"},
		Storage:            storage,
		ElectionTimeoutMin: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	t.Cleanup(n.Stop)
	return n
}

func TestVoteRules(t *testing.T) {
	ctx := context.Background()
	n := isolatedNode(t, &MemoryStorage{})

	// First request in term 5: granted, and our term moves to 5.
	r, err := n.HandleRequestVote(ctx, RequestVoteArgs{Term: 5, CandidateID: "a"})
	if err != nil || !r.VoteGranted || r.Term != 5 {
		t.Fatalf("first vote in term 5: %+v, %v", r, err)
	}
	// Same candidate asking again (e.g. a retry): still granted.
	if r, _ := n.HandleRequestVote(ctx, RequestVoteArgs{Term: 5, CandidateID: "a"}); !r.VoteGranted {
		t.Fatal("repeat request from the same candidate should be granted")
	}
	// Another candidate in the same term: refused (one vote per term).
	if r, _ := n.HandleRequestVote(ctx, RequestVoteArgs{Term: 5, CandidateID: "b"}); r.VoteGranted {
		t.Fatal("voted twice in term 5")
	}
	// Stale term: refused, and we report our newer term.
	if r, _ := n.HandleRequestVote(ctx, RequestVoteArgs{Term: 4, CandidateID: "b"}); r.VoteGranted || r.Term != 5 {
		t.Fatalf("stale-term request: %+v", r)
	}
	// Newer term: our old vote no longer applies.
	if r, _ := n.HandleRequestVote(ctx, RequestVoteArgs{Term: 6, CandidateID: "b"}); !r.VoteGranted || r.Term != 6 {
		t.Fatalf("new-term request: %+v", r)
	}
}

func TestVotePersistsAcrossRestart(t *testing.T) {
	ctx := context.Background()
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer storage.Close()

	n := isolatedNode(t, storage)
	if r, _ := n.HandleRequestVote(ctx, RequestVoteArgs{Term: 7, CandidateID: "a"}); !r.VoteGranted {
		t.Fatal("vote not granted")
	}
	n.Stop()

	// "Crash" and restart from disk: the node must remember it voted for "a"
	// in term 7, or it could elect a second leader in the same term.
	n2 := isolatedNode(t, storage)
	if s := n2.State(); s.Term != 7 {
		t.Fatalf("term after restart = %d, want 7", s.Term)
	}
	if r, _ := n2.HandleRequestVote(ctx, RequestVoteArgs{Term: 7, CandidateID: "b"}); r.VoteGranted {
		t.Fatal("forgot its vote after restart: voted twice in term 7")
	}
	if r, _ := n2.HandleRequestVote(ctx, RequestVoteArgs{Term: 7, CandidateID: "a"}); !r.VoteGranted {
		t.Fatal("should still accept the candidate it voted for")
	}
}

func TestAppendEntriesRules(t *testing.T) {
	ctx := context.Background()
	n := isolatedNode(t, &MemoryStorage{})

	// A leader in term 3: accepted; we follow it.
	r, err := n.HandleAppendEntries(ctx, AppendEntriesArgs{Term: 3, LeaderID: "a"})
	if err != nil || !r.Success || r.Term != 3 {
		t.Fatalf("heartbeat from term-3 leader: %+v, %v", r, err)
	}
	if s := n.State(); s.Leader != "a" || s.Role != Follower || s.Term != 3 {
		t.Fatalf("state after heartbeat: %+v", s)
	}
	// A stale leader (term 2): rejected, told about term 3.
	if r, _ := n.HandleAppendEntries(ctx, AppendEntriesArgs{Term: 2, LeaderID: "b"}); r.Success || r.Term != 3 {
		t.Fatalf("stale leader: %+v", r)
	}
	if s := n.State(); s.Leader != "a" {
		t.Fatalf("stale leader changed our leader to %q", s.Leader)
	}
}

func TestFileStorage(t *testing.T) {
	s, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if hs, err := s.LoadState(); err != nil || hs != (HardState{}) {
		t.Fatalf("empty load = %+v, %v", hs, err)
	}
	want := HardState{Term: 42, VotedFor: "n3"}
	if err := s.SaveState(want); err != nil {
		t.Fatal(err)
	}
	if got, err := s.LoadState(); err != nil || got != want {
		t.Fatalf("load = %+v, %v; want %+v", got, err, want)
	}
}

func TestLeaderStepsDownWithoutQuorum(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.checkOneLeader(c.ids)

	// Cut the leader off from both followers (but keep it running).
	c.nw.setConnected(leader, false)

	// CheckQuorum: within about one election timeout it notices it can't
	// reach a majority and steps down, instead of claiming leadership forever.
	deadline := time.Now().Add(3 * testElectionMax)
	for c.nodes[leader].State().Role == Leader {
		if time.Now().After(deadline) {
			t.Fatalf("isolated leader %s still thinks it leads", leader)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
