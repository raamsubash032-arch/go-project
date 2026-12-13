// Package cluster replicates a broker across several servers with Raft.
//
// Every write (create topic, produce, commit offset) becomes a command in
// the Raft log. Once a command is committed, every broker applies it to its
// own copy of the data, in log order, so all copies stay identical: same
// topics, same records at the same partitions and offsets.
//
// Decisions that would differ between servers (which partition a keyless
// record goes to, its timestamp) are made by the leader BEFORE proposing and
// travel inside the command; applying a command is fully deterministic.
//
// The Raft log is the write-ahead log: a write is acknowledged once a
// majority has it on disk, so the brokers' own partition logs don't need
// fsync. After a crash, Raft replays its log from the start; each stored
// record remembers the Raft index that wrote it, so entries already applied
// are skipped and replay never duplicates anything.
package cluster

import (
	"encoding/json"
	"fmt"
)

type op string

const (
	opBarrier     op = "barrier" // no-op: waiting for it means "applied everything committed so far"
	opCreateTopic op = "topic"
	opProduce     op = "produce"
	opCommit      op = "commit"
)

// command is one replicated operation. JSON keeps it simple and debuggable;
// a binary encoding is an easy win if profiling ever points here.
type command struct {
	Op op `json:"op"`

	Topic      string `json:"t,omitempty"`
	Partitions uint32 `json:"n,omitempty"` // create topic

	Partition   uint32 `json:"p,omitempty"` // produce, commit
	Key         []byte `json:"k,omitempty"`
	Value       []byte `json:"v,omitempty"`
	TimestampMs int64  `json:"ts,omitempty"`

	Group  string `json:"g,omitempty"` // commit
	Offset uint64 `json:"o,omitempty"`
}

func (c command) encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err) // can't happen: the struct has only plain fields
	}
	return b
}

func decodeCommand(b []byte) (command, error) {
	var c command
	if err := json.Unmarshal(b, &c); err != nil {
		return c, fmt.Errorf("decode command: %w", err)
	}
	return c, nil
}
