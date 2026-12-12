// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm", 2014).
//
// Week 5 implements leader election (paper §5.2): terms, RequestVote,
// randomized election timeouts, and heartbeats. Week 6 adds log replication
// (§5.3) on the same structure.
//
// Design: each Node runs a single event-loop goroutine that owns all Raft
// state. Incoming RPCs, timer events and RPC replies are delivered to it over
// channels, so the algorithm itself needs no locks and reads top to bottom
// like the paper's rules.
package raft

import (
	"context"
	"errors"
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
	ID     string
	Term   uint64
	Role   Role
	Leader string // ID of the leader this node knows of, "" if none
}

// RequestVoteArgs is sent by candidates to gather votes (paper §5.2).
type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64 // index of candidate's last log entry (§5.4; week 6)
	LastLogTerm  uint64 // term of candidate's last log entry (§5.4; week 6)
}

// RequestVoteReply answers a RequestVote.
type RequestVoteReply struct {
	Term        uint64 // receiver's current term, so the candidate can update itself
	VoteGranted bool
}

// AppendEntriesArgs is sent by the leader to replicate entries; with no
// entries it is a heartbeat that asserts leadership (paper §5.2, §5.3).
type AppendEntriesArgs struct {
	Term     uint64
	LeaderID string
	// Week 6 adds: PrevLogIndex, PrevLogTerm, Entries, LeaderCommit.
}

// AppendEntriesReply answers an AppendEntries.
type AppendEntriesReply struct {
	Term    uint64
	Success bool
}

// Transport sends RPCs to other nodes. Implementations: an in-memory fake
// network for tests, gRPC for real clusters (week 7).
//
// Calls may fail, time out or be delayed; Raft is designed to tolerate that.
type Transport interface {
	RequestVote(ctx context.Context, peer string, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer string, args AppendEntriesArgs) (AppendEntriesReply, error)
}

// ErrStopped is returned by RPC handlers on a stopped node.
var ErrStopped = errors.New("raft: node stopped")
