package log

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrClosed is returned by operations on a closed Log.
var ErrClosed = errors.New("log closed")

// Log is an ordered list of segments that together hold one partition.
//
//	segments: [ 0..999 ] [ 1000..1999 ] [ 2000..(active) ]
//	           oldest                     newest: all appends go here
//
// Appends go to the active segment; when it is full the log "rolls" to a new
// segment whose base offset is the next offset. Reads binary-search the
// segment list by base offset.
type Log struct {
	mu sync.RWMutex

	Dir    string
	Config Config

	segments []*segment // sorted by baseOffset
	active   *segment   // == segments[len(segments)-1]
	unsynced int        // appends since the last fsync
	closed   bool

	// notify is closed (waking every WaitFor caller) on the next Append, then
	// set back to nil. It only exists while someone is waiting, so appends pay
	// nothing when there are no streaming consumers.
	notify chan struct{}
}

// NewLog opens the log in dir, creating it if needed. Existing segments are
// reopened (and repaired if the last run crashed).
func NewLog(dir string, c Config) (*Log, error) {
	if c.Segment.MaxStoreBytes == 0 {
		c.Segment.MaxStoreBytes = DefaultMaxStoreBytes
	}
	if c.Segment.MaxIndexBytes == 0 {
		c.Segment.MaxIndexBytes = DefaultMaxIndexBytes
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	l := &Log{Dir: dir, Config: c}
	if err := l.setup(); err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}

func (l *Log) setup() error {
	files, err := os.ReadDir(l.Dir)
	if err != nil {
		return err
	}
	var bases []uint64
	for _, f := range files {
		name := f.Name()
		if filepath.Ext(name) != ".store" {
			continue
		}
		base, err := strconv.ParseUint(strings.TrimSuffix(name, ".store"), 10, 64)
		if err != nil {
			continue // not one of ours
		}
		bases = append(bases, base)
	}
	slices.Sort(bases)
	for _, base := range bases {
		if err := l.addSegment(base); err != nil {
			return err
		}
	}
	if len(l.segments) == 0 {
		return l.addSegment(l.Config.Segment.InitialOffset)
	}
	return nil
}

// addSegment opens a segment at base and makes it the active one.
func (l *Log) addSegment(base uint64) error {
	s, err := newSegment(l.Dir, base, l.Config)
	if err != nil {
		return err
	}
	l.segments = append(l.segments, s)
	l.active = s
	return nil
}

// Append writes a record and returns its offset. Whether it is durable when
// Append returns depends on Config.SyncEvery.
func (l *Log) Append(record []byte) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}

	if l.active.IsMaxed() {
		// Make the old segment fully durable before moving on, so only the
		// active segment can ever have a torn tail after a crash.
		if err := l.active.Sync(); err != nil {
			return 0, err
		}
		l.unsynced = 0
		if err := l.addSegment(l.active.nextOffset); err != nil {
			return 0, err
		}
	}

	off, err := l.active.Append(record)
	if err != nil {
		return 0, err
	}
	if l.Config.SyncEvery > 0 {
		l.unsynced++
		if l.unsynced >= l.Config.SyncEvery {
			if err := l.active.Sync(); err != nil {
				return 0, err
			}
			l.unsynced = 0
		}
	}
	l.wakeWaiters()
	return off, nil
}

// wakeWaiters wakes every WaitFor caller. Must hold l.mu (write).
func (l *Log) wakeWaiters() {
	if l.notify != nil {
		close(l.notify)
		l.notify = nil
	}
}

// WaitFor blocks until offset off exists in the log, ctx is done, or the log
// is closed. Streaming consumers use it to wait at the end of the log without
// polling.
func (l *Log) WaitFor(ctx context.Context, off uint64) error {
	for {
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			return ErrClosed
		}
		if off < l.active.nextOffset {
			l.mu.Unlock()
			return nil
		}
		if l.notify == nil {
			l.notify = make(chan struct{})
		}
		ch := l.notify
		l.mu.Unlock()

		select {
		case <-ch: // something was appended (or the log closed): re-check
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Read returns the record at offset off.
func (l *Log) Read(off uint64) ([]byte, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, ErrClosed
	}

	// First segment whose base is > off; the one before it may hold off.
	i := sort.Search(len(l.segments), func(i int) bool {
		return l.segments[i].baseOffset > off
	}) - 1
	if i < 0 {
		return nil, fmt.Errorf("%w: %d is below lowest offset %d",
			ErrOffsetOutOfRange, off, l.segments[0].baseOffset)
	}
	return l.segments[i].Read(off)
}

// Sync makes every appended record durable.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	l.unsynced = 0
	return l.active.Sync()
}

// LowestOffset is the oldest offset still stored (0 once closed).
func (l *Log) LowestOffset() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return 0
	}
	return l.segments[0].baseOffset
}

// NextOffset is the offset the next Append will get. (Highest stored offset
// is NextOffset()-1 when the log is non-empty.) Returns 0 once closed.
func (l *Log) NextOffset() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return 0
	}
	return l.active.nextOffset
}

// Size is the total store bytes across all segments.
func (l *Log) Size() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.sizeLocked()
}

func (l *Log) sizeLocked() uint64 {
	var total uint64
	for _, s := range l.segments {
		total += s.Size()
	}
	return total
}

// ApplyRetention deletes the oldest segments while the log is over
// Config.Retention.MaxBytes or the oldest segment is older than MaxAge.
// `now` is a parameter so tests can control time. Returns segments removed.
//
// Call it periodically (week 4 adds a background goroutine per partition).
func (l *Log) ApplyRetention(now time.Time) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}

	r := l.Config.Retention
	removed := 0
	for len(l.segments) > 1 { // never delete the active segment
		oldest := l.segments[0]

		tooOld := false
		if r.MaxAge > 0 {
			mt, err := oldest.modTime()
			if err != nil {
				return removed, err
			}
			tooOld = now.Sub(mt) > r.MaxAge
		}
		tooBig := r.MaxBytes > 0 && l.sizeLocked() > r.MaxBytes
		if !tooOld && !tooBig {
			break
		}

		if err := oldest.Remove(); err != nil {
			return removed, err
		}
		l.segments = l.segments[1:]
		removed++
	}
	return removed, nil
}

// Close flushes and closes every segment.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var firstErr error
	for _, s := range l.segments {
		if err := s.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	l.segments, l.active = nil, nil
	l.closed = true
	l.wakeWaiters() // blocked WaitFor calls return ErrClosed
	return firstErr
}

// Remove closes the log and deletes all its files.
func (l *Log) Remove() error {
	if err := l.Close(); err != nil {
		return err
	}
	return os.RemoveAll(l.Dir)
}
