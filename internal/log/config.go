// Package log implements the storage engine: an append-only, segmented commit log.
//
// Layout on disk (one partition):
//
//	00000000000000000000.store   <- records: [8-byte length][4-byte CRC32-C][data]...
//	00000000000000000000.index   <- offset -> position entries (memory-mapped)
//	00000000000000001000.store   <- next segment starts at offset 1000
//	00000000000000001000.index
//
// Log strings segments together: it appends to the newest ("active") segment,
// rolls to a new one when it fills up, and deletes old ones for retention.
package log

import (
	"encoding/binary"
	"time"
)

// enc is the byte order for everything we write to disk.
// Big-endian is the conventional "network byte order"; pick one and never change it.
var enc = binary.BigEndian

// Defaults used by NewLog when a limit is left at zero.
const (
	DefaultMaxStoreBytes = 64 << 20 // 64 MiB per segment
	DefaultMaxIndexBytes = 4 << 20  // 4 MiB = ~350k records per segment
)

// Config controls segment limits, retention and durability.
type Config struct {
	Segment struct {
		// MaxStoreBytes: a segment is "full" once its store file reaches this size.
		MaxStoreBytes uint64
		// MaxIndexBytes: size the index file is pre-allocated (and mmapped) to.
		// It caps how many records fit in one segment: MaxIndexBytes / entWidth.
		MaxIndexBytes uint64
		// InitialOffset: offset of the very first record in a brand-new log.
		InitialOffset uint64
	}

	// Retention: ApplyRetention deletes the oldest segments while either limit
	// is exceeded. Zero disables a limit. The active segment is never deleted.
	Retention struct {
		MaxBytes uint64        // total store bytes across all segments
		MaxAge   time.Duration // age of a segment's newest record
	}

	// SyncEvery: fsync after every N appends.
	//   0 = never fsync explicitly: fastest, but a crash can lose whatever the
	//       OS hasn't written yet (and anything still in our write buffer).
	//   1 = fsync every append: an acknowledged record is never lost; slowest.
	//   N = fsync every N appends: lose at most N-1 acknowledged records.
	// Call Log.Sync to force durability at any time.
	SyncEvery int
}
