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
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
)

type op string

const (
	opBarrier     op = "barrier" // no-op: waiting for it means "applied everything committed so far"
	opCreateTopic op = "topic"
	opProduce     op = "produce"
	opCommit      op = "commit"
	opBatch       op = "batch" // many produced records in one entry (group commit)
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

	Batch []batchRecord `json:"-"` // opBatch: binary encoded, see encodeBatch
}

// batchRecord is one produced record inside an opBatch command.
type batchRecord struct {
	Topic       string
	Partition   uint32
	TimestampMs int64
	Producer    uint64 // idempotent producer ID, 0 if none
	Seq         uint64
	Key, Value  []byte
}

// batchMagic starts a binary batch entry; JSON commands start with '{'.
const batchMagic = 0x01

// encodeBatch: | 0x01 | uvarint count | records... |, each record:
// | uvarint len, topic | uvarint partition | varint ts | uvarint producer |
// | uvarint seq | uvarint len, key | uvarint len, value |
// Binary because this is the hot path: JSON would base64 every value.
func encodeBatch(recs []batchRecord) []byte {
	size := 1 + binary.MaxVarintLen64
	for _, r := range recs {
		size += 7*binary.MaxVarintLen64 + len(r.Topic) + len(r.Key) + len(r.Value)
	}
	b := make([]byte, 0, size)
	b = append(b, batchMagic)
	b = binary.AppendUvarint(b, uint64(len(recs)))
	for _, r := range recs {
		b = binary.AppendUvarint(b, uint64(len(r.Topic)))
		b = append(b, r.Topic...)
		b = binary.AppendUvarint(b, uint64(r.Partition))
		b = binary.AppendVarint(b, r.TimestampMs)
		b = binary.AppendUvarint(b, r.Producer)
		b = binary.AppendUvarint(b, r.Seq)
		b = binary.AppendUvarint(b, uint64(len(r.Key)))
		b = append(b, r.Key...)
		b = binary.AppendUvarint(b, uint64(len(r.Value)))
		b = append(b, r.Value...)
	}
	return b
}

var errBadBatch = errors.New("decode batch: truncated or corrupt")

// decodeBatch parses encodeBatch's output. Keys and values alias b.
func decodeBatch(b []byte) ([]batchRecord, error) {
	b = b[1:] // magic
	uv := func() uint64 {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			b = nil
			return 0
		}
		b = b[n:]
		return v
	}
	bytes := func() []byte {
		n := uv()
		if b == nil || n > uint64(len(b)) {
			b = nil
			return nil
		}
		out := b[:n:n]
		b = b[n:]
		return out
	}
	count := uv()
	if b == nil || count > uint64(len(b)) {
		return nil, errBadBatch
	}
	recs := make([]batchRecord, count)
	for i := range recs {
		r := &recs[i]
		r.Topic = string(bytes())
		r.Partition = uint32(uv())
		ts, n := binary.Varint(b)
		if n <= 0 {
			return nil, errBadBatch
		}
		b = b[n:]
		r.TimestampMs = ts
		r.Producer = uv()
		r.Seq = uv()
		r.Key = bytes()
		r.Value = bytes()
		if b == nil {
			return nil, errBadBatch
		}
	}
	return recs, nil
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
	if len(b) > 0 && b[0] == batchMagic {
		recs, err := decodeBatch(b)
		return command{Op: opBatch, Batch: recs}, err
	}
	if err := json.Unmarshal(b, &c); err != nil {
		return c, fmt.Errorf("decode command: %w", err)
	}
	return c, nil
}
