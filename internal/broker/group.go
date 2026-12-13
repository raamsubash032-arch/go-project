package broker

import (
	"crypto/rand"
	"encoding/hex"
	"slices"
	"sync"
	"time"
)

// Consumer groups let several consumers share a topic: each partition is
// read by exactly one member of the group, so adding members adds throughput.
//
// Protocol (a simplified version of Kafka's):
//
//  1. JoinGroup  -> member ID, generation, assigned partitions
//  2. Heartbeat  every HeartbeatInterval -> current generation + assignment.
//     If the generation changed, a rebalance happened: stop the partitions
//     you lost, start the ones you gained.
//  3. CommitOffset(generation, partition, offset) after processing records.
//     Rejected if the generation is stale or the partition isn't yours. This
//     "fencing" stops a slow or paused ("zombie") member from overwriting
//     progress made by the partition's new owner.
//  4. LeaveGroup on shutdown. Members that stop heartbeating for
//     SessionTimeout are removed, which triggers a rebalance.
//
// Delivery guarantee: at-least-once. Records processed after the last
// successful commit are processed again by the next owner.

// Assignment is what a member is told to consume.
type Assignment struct {
	MemberID   string
	Generation uint64
	Topic      string
	Partitions []uint32
}

type group struct {
	topic      string
	partitions uint32 // partition count of the topic (fixed)
	generation uint64
	lastSeen   map[string]time.Time // member ID -> last join/heartbeat
	assignment map[string][]uint32  // member ID -> partitions
}

type coordinator struct {
	mu             sync.Mutex
	groups         map[string]*group
	sessionTimeout time.Duration
	now            func() time.Time // injectable clock for tests
}

func newCoordinator(sessionTimeout time.Duration) *coordinator {
	return &coordinator{
		groups:         make(map[string]*group),
		sessionTimeout: sessionTimeout,
		now:            time.Now,
	}
}

// join adds a member (or refreshes an existing one, if memberID is known).
// A new member triggers a rebalance.
func (c *coordinator) join(groupName string, t *Topic, memberID string) (Assignment, error) {
	if groupName == "" {
		return Assignment{}, errorf(ErrInvalidArgument, "group name is required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	g, ok := c.groups[groupName]
	if !ok {
		g = &group{
			topic:      t.Name,
			partitions: t.NumPartitions(),
			lastSeen:   make(map[string]time.Time),
			assignment: make(map[string][]uint32),
		}
		c.groups[groupName] = g
	}
	if g.topic != t.Name {
		return Assignment{}, errorf(ErrInvalidArgument,
			"group %q consumes topic %q, not %q", groupName, g.topic, t.Name)
	}

	if _, known := g.lastSeen[memberID]; memberID != "" && known {
		g.lastSeen[memberID] = c.now() // idempotent rejoin: no rebalance
		return g.assignmentFor(memberID), nil
	}
	memberID = newMemberID()
	g.lastSeen[memberID] = c.now()
	g.rebalance()
	return g.assignmentFor(memberID), nil
}

// heartbeat keeps a member alive and returns its current assignment.
func (c *coordinator) heartbeat(groupName, memberID string) (Assignment, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, err := c.memberGroup(groupName, memberID)
	if err != nil {
		return Assignment{}, err
	}
	g.lastSeen[memberID] = c.now()
	return g.assignmentFor(memberID), nil
}

// leave removes a member and rebalances the rest.
func (c *coordinator) leave(groupName, memberID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, err := c.memberGroup(groupName, memberID)
	if err != nil {
		return err
	}
	delete(g.lastSeen, memberID)
	g.rebalance()
	return nil
}

// expire removes members whose session timed out. Returns how many.
func (c *coordinator) expire() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	removed := 0
	for _, g := range c.groups {
		changed := false
		for id, seen := range g.lastSeen {
			if now.Sub(seen) > c.sessionTimeout {
				delete(g.lastSeen, id)
				changed = true
				removed++
			}
		}
		if changed {
			g.rebalance()
		}
	}
	return removed
}

// commit validates (fences) and stores an offset commit. The coordinator lock
// is held across validation AND the write, so a rebalance can't slip in
// between and let a just-fenced member's commit through.
func (c *coordinator) commit(store *offsetStore, groupName, memberID string, generation uint64, partition uint32, offset uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	topic, err := c.validateLocked(groupName, memberID, generation, partition)
	if err != nil {
		return err
	}
	return store.commit(groupName, topic, partition, offset, 0)
}

// validate checks a commit (fencing) without writing it, returning the
// group's topic. Cluster mode validates on the leader, then replicates the
// write through Raft.
func (c *coordinator) validate(groupName, memberID string, generation uint64, partition uint32) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.validateLocked(groupName, memberID, generation, partition)
}

func (c *coordinator) validateLocked(groupName, memberID string, generation uint64, partition uint32) (string, error) {
	g, err := c.memberGroup(groupName, memberID)
	if err != nil {
		return "", err
	}
	if generation != g.generation {
		return "", errorf(ErrStaleGeneration, "commit for generation %d, group %q is at %d",
			generation, groupName, g.generation)
	}
	if !slices.Contains(g.assignment[memberID], partition) {
		return "", errorf(ErrNotAssigned, "partition %d is not assigned to member %s", partition, memberID)
	}
	return g.topic, nil
}

func (c *coordinator) memberGroup(groupName, memberID string) (*group, error) {
	g, ok := c.groups[groupName]
	if !ok {
		return nil, errorf(ErrUnknownMember, "unknown group %q", groupName)
	}
	if _, ok := g.lastSeen[memberID]; !ok {
		return nil, errorf(ErrUnknownMember, "member %q is not in group %q (expired or left)", memberID, groupName)
	}
	return g, nil
}

// rebalance bumps the generation and recomputes the assignment with the
// "range" strategy: members sorted by ID, partitions split into contiguous
// ranges, the first (partitions % members) members get one extra. Members
// beyond the partition count get nothing (they're idle standbys).
func (g *group) rebalance() {
	g.generation++
	ids := make([]string, 0, len(g.lastSeen))
	for id := range g.lastSeen {
		ids = append(ids, id)
	}
	slices.Sort(ids) // deterministic: same members -> same assignment

	g.assignment = make(map[string][]uint32, len(ids))
	if len(ids) == 0 {
		return
	}
	n, m := g.partitions, uint32(len(ids))
	per, extra := n/m, n%m
	next := uint32(0)
	for i, id := range ids {
		count := per
		if uint32(i) < extra {
			count++
		}
		parts := make([]uint32, 0, count)
		for j := uint32(0); j < count; j++ {
			parts = append(parts, next)
			next++
		}
		g.assignment[id] = parts
	}
}

func (g *group) assignmentFor(memberID string) Assignment {
	return Assignment{
		MemberID:   memberID,
		Generation: g.generation,
		Topic:      g.topic,
		Partitions: slices.Clone(g.assignment[memberID]),
	}
}

func newMemberID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return "member-" + hex.EncodeToString(b)
}
