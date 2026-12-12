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
	Timestamp time.Time // set by the broker on append (millisecond precision)
}

// ErrBadRecord means stored bytes couldn't be decoded as a Record.
var ErrBadRecord = errors.New("bad record encoding")

// recordVersion is the first byte of every stored record, so the format can
// evolve later (e.g. headers, compression) without breaking old data.
const recordVersion byte = 1

// encodeRecord serializes a record for the partition log:
//
//	| 1 byte version | 8 bytes timestamp (unix ms) | uvarint key length | key | value |
//
// The value needs no length: it runs to the end (the log already frames records).
func encodeRecord(key, value []byte, ts time.Time) []byte {
	buf := make([]byte, 0, 1+8+binary.MaxVarintLen64+len(key)+len(value))
	buf = append(buf, recordVersion)
	buf = binary.BigEndian.AppendUint64(buf, uint64(ts.UnixMilli()))
	buf = binary.AppendUvarint(buf, uint64(len(key)))
	buf = append(buf, key...)
	return append(buf, value...)
}

func decodeRecord(b []byte) (Record, error) {
	if len(b) < 9 {
		return Record{}, fmt.Errorf("%w: %d bytes is too short", ErrBadRecord, len(b))
	}
	if b[0] != recordVersion {
		return Record{}, fmt.Errorf("%w: unknown version %d", ErrBadRecord, b[0])
	}
	ts := int64(binary.BigEndian.Uint64(b[1:9]))
	keyLen, n := binary.Uvarint(b[9:])
	if n <= 0 || keyLen > uint64(len(b)-9-n) {
		return Record{}, fmt.Errorf("%w: bad key length", ErrBadRecord)
	}
	rest := b[9+n:]
	r := Record{Timestamp: time.UnixMilli(ts)}
	if keyLen > 0 {
		r.Key = rest[:keyLen]
	}
	r.Value = rest[keyLen:]
	return r, nil
}
