// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm", 2014):
// leader election (§5.2), log replication (§5.3) and the safety rules that
// tie them together (§5.4).
//
// Using it: create a Node per server, call Propose on the leader, and read
// committed entries, in order, from Apply(). Every node applies exactly the
// same entries in the same order: that's the whole point.
//
// Design: each Node runs a single event-loop goroutine that owns all Raft
// state. Incoming RPCs, timer events and RPC replies are delivered to it over
// channels, so the algorithm itself needs no locks and reads top to bottom
// like the paper's rules.
package raft

import (
	"context"
	"errors"
	"fmt"
)

// Role is a node's current role.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// State is a snapshot of a node's view, safe to read from any goroutine.
type State struct {
	ID           string
	Term         uint64
	Role         Role
	Leader       string // ID of the leader this node knows of, "" if none
	LastLogIndex uint64
	CommitIndex  uint64
}

// EntryType distinguishes client data from Raft's internal entries.
type EntryType uint8

const (
	// EntryNormal carries client data from Propose.
	EntryNormal EntryType = iota
	// EntryNoop is appended by every new leader (paper §8). A leader may only
	// commit entries from its own term by counting replicas (§5.4.2), so the
	// no-op lets it commit, and thereby learn, everything before it. Not
	// delivered on Apply().
	EntryNoop
)

// Entry is one record in the replicated log.
type Entry struct {
	Index uint64
	Term  uint64 // term of the leader that created it
	Type  EntryType
	Data  []byte
}

// ApplyMsg is a committed entry, delivered on Node.Apply() in log order.
type ApplyMsg struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// RequestVoteArgs is sent by candidates to gather votes (paper §5.2).
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64 // election restriction (§5.4.1): only up-to-date
	LastLogTerm  uint64 // candidates can win
}

// RequestVoteReply answers a RequestVote.
type RequestVoteReply struct {
	Term        uint64 // receiver's current term, so the candidate can update itself
	VoteGranted bool
}

// AppendEntriesArgs replicates log entries; with no entries it is a heartbeat
// (paper §5.3).
type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64  // index of the entry just before Entries
	PrevLogTerm  uint64  // its term: the follower must have the same entry there
	Entries      []Entry // empty for a heartbeat
	LeaderCommit uint64  // leader's commit index
}

// AppendEntriesReply answers an AppendEntries.
type AppendEntriesReply struct {
	Term    uint64
	Success bool

	// On a consistency-check failure, hints that let the leader skip back a
	// whole term at a time instead of one entry per round trip (paper §5.3,
	// "the protocol can be optimized..."):
	ConflictTerm  uint64 // term of the follower's entry at PrevLogIndex (0: log too short)
	ConflictIndex uint64 // first index the follower has for ConflictTerm (or its log length + 1)
}

// Transport sends RPCs to other nodes. Implementations: an in-memory fake
// network for tests, gRPC for real clusters (week 7).
//
// Calls may fail, time out, be delayed, duplicated or reordered; Raft is
// designed to tolerate all of that.
type Transport interface {
	RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error)
}

var (
	// ErrStopped is returned by calls on a stopped node.
	ErrStopped = errors.New("raft: node stopped")
	// ErrNotLeader is returned by Propose on a node that isn't the leader.
	// The error is a *NotLeaderError carrying the known leader, if any.
	ErrNotLeader = errors.New("raft: not the leader")
)

// NotLeaderError tells the caller where to retry.
type NotLeaderError struct {
	Leader string // "" if unknown (e.g. an election is in progress)
}

func (e *NotLeaderError) Error() string {
	if e.Leader == "" {
		return "raft: not the leader (leader unknown)"
	}
	return fmt.Sprintf("raft: not the leader (try %s)", e.Leader)
}

func (e *NotLeaderError) Unwrap() error { return ErrNotLeader }
