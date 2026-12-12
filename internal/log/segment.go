package log

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// ErrOffsetOutOfRange is returned when reading an offset that isn't stored.
var ErrOffsetOutOfRange = errors.New("offset out of range")

// segment ties a store and an index together and translates between
// absolute offsets (what clients see) and relative offsets (what the index stores).
type segment struct {
	store      *store
	index      *index
	baseOffset uint64 // absolute offset of the first record in this segment
	nextOffset uint64 // absolute offset the next Append will get
	config     Config
}

// newSegment opens (or creates) the segment whose first offset is baseOffset,
// repairing it if the previous run crashed.
// File names are the zero-padded base offset so `ls` sorts them in log order.
func newSegment(dir string, baseOffset uint64, c Config) (*segment, error) {
	s := &segment{baseOffset: baseOffset, config: c}

	storeFile, err := os.OpenFile(
		filepath.Join(dir, fmt.Sprintf("%020d.store", baseOffset)),
		os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644,
	)
	if err != nil {
		return nil, err
	}
	if s.store, err = newStore(storeFile); err != nil {
		storeFile.Close()
		return nil, err
	}

	indexFile, err := os.OpenFile(
		filepath.Join(dir, fmt.Sprintf("%020d.index", baseOffset)),
		os.O_RDWR|os.O_CREATE, 0o644,
	)
	if err != nil {
		s.store.Close()
		return nil, err
	}
	if s.index, err = newIndex(indexFile, c); err != nil {
		s.store.Close()
		indexFile.Close()
		return nil, err
	}

	if err := s.recover(); err != nil {
		s.Close()
		return nil, fmt.Errorf("recover segment %d: %w", baseOffset, err)
	}
	s.nextOffset = baseOffset + s.index.entries()
	return s, nil
}

// isTorn reports whether err means "this record is incomplete or damaged"
// (expected after a crash) rather than a real I/O failure.
func isTorn(err error) bool {
	return errors.Is(err, ErrCorruptRecord) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.EOF)
}

// recover makes the index and store agree after an unclean shutdown.
// The store is the source of truth; the index is a cache we can rebuild.
//
// Crash states it handles:
//   - index entries pointing past the end of the store (store buffer was lost)
//   - records in the store with no index entry (index pages were lost)
//   - a half-written record at the end of the store (torn write)
//
// On a clean shutdown both steps find nothing to do.
func (s *segment) recover() error {
	// Step 1: drop index entries whose record isn't fully, correctly in the store.
	// Checking only the last entry is enough: positions are increasing, so if
	// the last record is intact, everything before it was written earlier.
	var scanFrom uint64
	for s.index.entries() > 0 {
		last := s.index.entries() - 1
		_, pos, err := s.index.Read(int64(last))
		if err != nil {
			return err
		}
		data, err := s.store.Read(pos)
		if err == nil {
			scanFrom = pos + recordWidth(len(data))
			break
		}
		if !isTorn(err) {
			return err
		}
		s.index.truncateEntries(last)
	}

	// Step 2: walk the store past the last indexed record. Re-index every intact
	// record; the first bad one marks the torn tail, so cut the file there.
	for pos := scanFrom; pos < s.store.Size(); {
		data, err := s.store.Read(pos)
		if err != nil {
			if !isTorn(err) {
				return err
			}
			return s.store.Truncate(pos)
		}
		if err := s.index.Write(uint32(s.index.entries()), pos); err != nil {
			// Index full (only if MaxIndexBytes shrank between runs). Records
			// past this point can't be addressed, so drop them for consistency.
			return s.store.Truncate(pos)
		}
		pos += recordWidth(len(data))
	}
	return nil
}

// Append writes a record and returns its absolute offset.
// The record is durable only after Sync.
func (s *segment) Append(record []byte) (offset uint64, err error) {
	if s.index.isFull() {
		return 0, io.EOF
	}
	offset = s.nextOffset
	_, pos, err := s.store.Append(record)
	if err != nil {
		return 0, err
	}
	// The store write happens first: if indexing fails, the record is
	// unreachable garbage in the store, which is safe (never a dangling index).
	if err := s.index.Write(uint32(offset-s.baseOffset), pos); err != nil {
		return 0, err
	}
	s.nextOffset++
	return offset, nil
}

// Read returns the record at absolute offset off.
func (s *segment) Read(off uint64) ([]byte, error) {
	if off < s.baseOffset || off >= s.nextOffset {
		return nil, fmt.Errorf("%w: %d not in [%d, %d)", ErrOffsetOutOfRange, off, s.baseOffset, s.nextOffset)
	}
	_, pos, err := s.index.Read(int64(off - s.baseOffset))
	if err != nil {
		return nil, err
	}
	return s.store.Read(pos)
}

// Sync makes every record appended so far durable.
func (s *segment) Sync() error { return s.store.Sync() }

// Size returns the store file's size in bytes.
func (s *segment) Size() uint64 { return s.store.Size() }

// modTime is when the segment was last written; retention uses it for age.
func (s *segment) modTime() (time.Time, error) {
	fi, err := os.Stat(s.store.file.Name())
	if err != nil {
		return time.Time{}, err
	}
	return fi.ModTime(), nil
}

// IsMaxed reports whether the segment is full (store or index), meaning the
// log should roll over to a new segment.
func (s *segment) IsMaxed() bool {
	return s.store.Size() >= s.config.Segment.MaxStoreBytes || s.index.isFull()
}

// Close closes the index and store.
func (s *segment) Close() error {
	if err := s.index.Close(); err != nil {
		return err
	}
	return s.store.Close()
}

// Remove closes the segment and deletes its files (used by retention).
func (s *segment) Remove() error {
	if err := s.Close(); err != nil {
		return err
	}
	if err := os.Remove(s.index.Name()); err != nil {
		return err
	}
	return os.Remove(s.store.file.Name())
}
