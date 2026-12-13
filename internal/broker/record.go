package broker

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// Record is one message in a partition.
type Record struct {
	Key       []byte
	Value     []byte
	Timestamp time.Time // set when the record is produced (millisecond precision)

	// RaftIndex is the Raft log index of the entry that wrote this record, in
	// cluster mode (0 for a standalone broker). It makes replaying the Raft
	// log after a restart idempotent: entries already applied are skipped.
	RaftIndex uint64
}

// ErrBadRecord means stored bytes couldn't be decoded as a Record.
var ErrBadRecord = errors.New("bad record encoding")

// Record format versions. The first byte of every stored record says which
// one follows, so old data stays readable as the format evolves.
const (
	recordV1 byte = 1 // | 1 | ts | keylen | key | value |
	recordV2 byte = 2 // | 2 | ts | raft index | keylen | key | value |
)

// encodeRecord serializes a record for the partition log (format v2):
//
//	| 1 byte version | 8 bytes timestamp (unix ms) | 8 bytes raft index |
//	| uvarint key length | key | value |
//
// The value needs no length: it runs to the end (the log already frames records).
func encodeRecord(key, value []byte, ts time.Time, raftIndex uint64) []byte {
	buf := make([]byte, 0, 1+8+8+binary.MaxVarintLen64+len(key)+len(value))
	buf = append(buf, recordV2)
	buf = binary.BigEndian.AppendUint64(buf, uint64(ts.UnixMilli()))
	buf = binary.BigEndian.AppendUint64(buf, raftIndex)
	buf = binary.AppendUvarint(buf, uint64(len(key)))
	buf = append(buf, key...)
	return append(buf, value...)
}

func decodeRecord(b []byte) (Record, error) {
	if len(b) < 1 {
		return Record{}, fmt.Errorf("%w: empty", ErrBadRecord)
	}
	var r Record
	var rest []byte
	switch b[0] {
	case recordV1:
		if len(b) < 9 {
			return Record{}, fmt.Errorf("%w: %d bytes is too short", ErrBadRecord, len(b))
		}
		r.Timestamp = time.UnixMilli(int64(binary.BigEndian.Uint64(b[1:9])))
		rest = b[9:]
	case recordV2:
		if len(b) < 17 {
			return Record{}, fmt.Errorf("%w: %d bytes is too short", ErrBadRecord, len(b))
		}
		r.Timestamp = time.UnixMilli(int64(binary.BigEndian.Uint64(b[1:9])))
		r.RaftIndex = binary.BigEndian.Uint64(b[9:17])
		rest = b[17:]
	default:
		return Record{}, fmt.Errorf("%w: unknown version %d", ErrBadRecord, b[0])
	}
	keyLen, n := binary.Uvarint(rest)
	if n <= 0 || keyLen > uint64(len(rest)-n) {
		return Record{}, fmt.Errorf("%w: bad key length", ErrBadRecord)
	}
	rest = rest[n:]
	if keyLen > 0 {
		r.Key = rest[:keyLen]
	}
	r.Value = rest[keyLen:]
	return r, nil
}
