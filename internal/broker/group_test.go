package broker

import (
	"errors"
	"slices"
	"testing"
	"time"

	mqlog "github.com/raamsubash032-arch/go-project/internal/log"
)

// fakeClock lets tests move time forward instantly.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestCoordinator() (*coordinator, *fakeClock, *Topic) {
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	c := newCoordinator(10 * time.Second)
	c.now = clock.now
	topic := &Topic{Name: "orders", partitions: make([]*mqlog.Log, 6)}
	return c, clock, topic
}

func allPartitions(as ...Assignment) []uint32 {
	var all []uint32
	for _, a := range as {
		all = append(all, a.Partitions...)
	}
	slices.Sort(all)
	return all
}

func TestGroupJoinAndRebalance(t *testing.T) {
	c, _, topic := newTestCoordinator()

	a, err := c.join("g", topic, "")
	if err != nil {
		t.Fatal(err)
	}
	if a.Generation != 1 || len(a.Partitions) != 6 {
		t.Fatalf("first member: gen %d, partitions %v; want gen 1 with all 6", a.Generation, a.Partitions)
	}

	b, err := c.join("g", topic, "")
	if err != nil {
		t.Fatal(err)
	}
	if b.Generation != 2 {
		t.Fatalf("second join generation = %d, want 2", b.Generation)
	}
	// The first member learns about the rebalance via heartbeat.
	a, err = c.heartbeat("g", a.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if a.Generation != 2 || len(a.Partitions) != 3 || len(b.Partitions) != 3 {
		t.Fatalf("after rebalance: a=%v b=%v, want 3 each at gen 2", a, b)
	}
	if got := allPartitions(a, b); !slices.Equal(got, []uint32{0, 1, 2, 3, 4, 5}) {
		t.Fatalf("partitions not covered exactly once: %v", got)
	}

	// Rejoining with a known member ID doesn't rebalance.
	again, err := c.join("g", topic, a.MemberID)
	if err != nil {
		t.Fatal(err)
	}
	if again.Generation != 2 || !slices.Equal(again.Partitions, a.Partitions) {
		t.Fatalf("idempotent rejoin changed the assignment: %v", again)
	}
}

func TestGroupUnevenAndIdleMembers(t *testing.T) {
	c, _, topic := newTestCoordinator() // 6 partitions
	var ids []string
	for i := 0; i < 4; i++ {
		a, err := c.join("g", topic, "")
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, a.MemberID)
	}
	var sizes []int
	var as []Assignment
	for _, id := range ids {
		a, _ := c.heartbeat("g", id)
		as = append(as, a)
		sizes = append(sizes, len(a.Partitions))
	}
	slices.Sort(sizes)
	if !slices.Equal(sizes, []int{1, 1, 2, 2}) { // 6 over 4: two get 2, two get 1
		t.Fatalf("assignment sizes = %v, want [1 1 2 2]", sizes)
	}
	if got := allPartitions(as...); !slices.Equal(got, []uint32{0, 1, 2, 3, 4, 5}) {
		t.Fatalf("coverage = %v", got)
	}

	// More members than partitions: extras are idle, nothing is double-assigned.
	for i := 0; i < 4; i++ {
		a, _ := c.join("g", topic, "")
		ids = append(ids, a.MemberID)
	}
	as = nil
	idle := 0
	for _, id := range ids {
		a, _ := c.heartbeat("g", id)
		as = append(as, a)
		if len(a.Partitions) == 0 {
			idle++
		}
	}
	if idle != 2 {
		t.Fatalf("idle members = %d, want 2 (8 members, 6 partitions)", idle)
	}
	if got := allPartitions(as...); !slices.Equal(got, []uint32{0, 1, 2, 3, 4, 5}) {
		t.Fatalf("coverage = %v", got)
	}
}

func TestGroupLeaveAndExpire(t *testing.T) {
	c, clock, topic := newTestCoordinator()
	a, _ := c.join("g", topic, "")
	b, _ := c.join("g", topic, "")
	cc, _ := c.join("g", topic, "")

	// b leaves cleanly.
	if err := c.leave("g", b.MemberID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.heartbeat("g", b.MemberID); !errors.Is(err, ErrUnknownMember) {
		t.Fatalf("heartbeat after leave = %v, want ErrUnknownMember", err)
	}

	// cc stops heartbeating (crashed); a keeps going.
	clock.advance(6 * time.Second)
	c.heartbeat("g", a.MemberID)
	clock.advance(6 * time.Second) // cc silent for 12s > 10s timeout
	if removed := c.expire(); removed != 1 {
		t.Fatalf("expired %d members, want 1", removed)
	}
	if _, err := c.heartbeat("g", cc.MemberID); !errors.Is(err, ErrUnknownMember) {
		t.Fatalf("expired member heartbeat = %v, want ErrUnknownMember", err)
	}
	a, _ = c.heartbeat("g", a.MemberID)
	if len(a.Partitions) != 6 {
		t.Fatalf("survivor should own all 6 partitions, got %v", a.Partitions)
	}
}

func TestCommitFencing(t *testing.T) {
	dir := t.TempDir()
	store, err := openOffsetStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	c, _, topic := newTestCoordinator()

	a, _ := c.join("g", topic, "")
	if err := c.commit(store, "g", a.MemberID, a.Generation, 0, 100); err != nil {
		t.Fatalf("valid commit: %v", err)
	}

	// A second member joins -> generation 2. a hasn't heard yet (no heartbeat):
	// its commit with generation 1 must be rejected.
	b, _ := c.join("g", topic, "")
	if err := c.commit(store, "g", a.MemberID, 1, 0, 200); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("stale-generation commit = %v, want ErrStaleGeneration", err)
	}

	// With the new generation, a may only commit partitions it still owns.
	a, _ = c.heartbeat("g", a.MemberID)
	notMine := b.Partitions[0]
	if err := c.commit(store, "g", a.MemberID, a.Generation, notMine, 300); !errors.Is(err, ErrNotAssigned) {
		t.Fatalf("commit to another member's partition = %v, want ErrNotAssigned", err)
	}
	if err := c.commit(store, "g", a.MemberID, a.Generation, a.Partitions[0], 300); err != nil {
		t.Fatalf("valid commit after rebalance: %v", err)
	}

	// An unknown (expired / never joined) member is rejected.
	if err := c.commit(store, "g", "member-zombie", a.Generation, 0, 1); !errors.Is(err, ErrUnknownMember) {
		t.Fatalf("zombie commit = %v, want ErrUnknownMember", err)
	}

	// Only the two valid commits landed; none of the fenced ones did.
	got := store.fetch("g", "orders")
	if _, ok := got[notMine]; ok && notMine != 0 {
		t.Fatalf("fenced commit landed on partition %d: %v", notMine, got)
	}
	for p, off := range got {
		if off == 200 || off == 1 {
			t.Fatalf("fenced commit landed: partition %d = %d (%v)", p, off, got)
		}
	}
	if got[a.Partitions[0]] != 300 {
		t.Fatalf("valid commit missing: %v", got)
	}
}

func TestGroupTopicMismatch(t *testing.T) {
	c, _, topic := newTestCoordinator()
	if _, err := c.join("g", topic, ""); err != nil {
		t.Fatal(err)
	}
	other := &Topic{Name: "payments", partitions: make([]*mqlog.Log, 1)}
	if _, err := c.join("g", other, ""); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("join with different topic = %v, want ErrInvalidArgument", err)
	}
}
