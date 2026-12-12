package log

import (
	"io"
	"os"
	"syscall"
)

// Each index entry is fixed-width, which makes lookup O(1): entry i lives at
// byte i*entWidth. No search needed.
//
//	| 4-byte relative offset | 8-byte store position |
const (
	offWidth uint64 = 4 // offset relative to the segment's base offset (uint32 saves 4 bytes/entry)
	posWidth uint64 = 8 // byte position of the record in the store file
	entWidth        = offWidth + posWidth
)

// index maps record offsets to byte positions in the store file.
//
// The file is memory-mapped: reads and writes are plain slice operations and
// the OS pages data to disk. mmap needs a fixed size, so the file is grown to
// MaxIndexBytes on open and shrunk back to its real size on Close.
//
// The index is a derived lookup table: the store is the source of truth. After
// a crash the segment checks the index against the store and repairs it.
//
// NOTE: uses syscall.Mmap, so this builds on macOS and Linux (not Windows).
type index struct {
	file *os.File
	mmap []byte
	size uint64 // bytes of real entries (not the pre-allocated length)
}

func newIndex(f *os.File, c Config) (*index, error) {
	fi, err := os.Stat(f.Name())
	if err != nil {
		return nil, err
	}
	fileSize := uint64(fi.Size())

	if err := f.Truncate(int64(c.Segment.MaxIndexBytes)); err != nil {
		return nil, err
	}
	mmap, err := syscall.Mmap(
		int(f.Fd()), 0, int(c.Segment.MaxIndexBytes),
		syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED,
	)
	if err != nil {
		return nil, err
	}
	idx := &index{file: f, mmap: mmap}

	// We can't trust the file length: after a crash (no Close) the file stays at
	// MaxIndexBytes, padded with zeros. So scan for the real entries instead.
	idx.size = idx.scan(min(fileSize, c.Segment.MaxIndexBytes))
	return idx, nil
}

// scan returns the byte length of the leading run of plausible entries.
// Entry e is plausible if its relative offset is exactly e (entries are written
// in order) and its position is past the previous entry's. Zero padding fails
// that check at entry 1, so the scan stops where real data ends.
func (i *index) scan(limit uint64) uint64 {
	n := limit / entWidth
	var prevPos uint64
	for e := uint64(0); e < n; e++ {
		start := e * entWidth
		off := enc.Uint32(i.mmap[start : start+offWidth])
		pos := enc.Uint64(i.mmap[start+offWidth : start+entWidth])
		if uint64(off) != e || (e > 0 && pos <= prevPos) {
			return start
		}
		prevPos = pos
	}
	return n * entWidth
}

// Read returns the relative offset and store position of entry `in`.
// Pass in = -1 to read the last entry.
// Returns io.EOF if the entry does not exist.
func (i *index) Read(in int64) (out uint32, pos uint64, err error) {
	if i.size == 0 {
		return 0, 0, io.EOF
	}
	var entry uint64
	if in == -1 {
		entry = i.size/entWidth - 1
	} else {
		if in < 0 {
			return 0, 0, io.EOF
		}
		entry = uint64(in)
	}
	start := entry * entWidth
	if start+entWidth > i.size {
		return 0, 0, io.EOF
	}
	out = enc.Uint32(i.mmap[start : start+offWidth])
	pos = enc.Uint64(i.mmap[start+offWidth : start+entWidth])
	return out, pos, nil
}

// Write appends an entry. Returns io.EOF when the index is full, which is the
// signal for the segment to report IsMaxed.
func (i *index) Write(off uint32, pos uint64) error {
	if i.isFull() {
		return io.EOF
	}
	enc.PutUint32(i.mmap[i.size:i.size+offWidth], off)
	enc.PutUint64(i.mmap[i.size+offWidth:i.size+entWidth], pos)
	i.size += entWidth
	return nil
}

// entries returns how many entries the index holds.
func (i *index) entries() uint64 { return i.size / entWidth }

// truncateEntries keeps only the first n entries. The dropped bytes are
// zeroed: stale entries left in the mmap could pass scan() after a later
// crash and point at the wrong records.
func (i *index) truncateEntries(n uint64) {
	newSize := n * entWidth
	if newSize >= i.size {
		return
	}
	clear(i.mmap[newSize:i.size])
	i.size = newSize
}

func (i *index) isFull() bool {
	return uint64(len(i.mmap)) < i.size+entWidth
}

// Name returns the index file's path.
func (i *index) Name() string { return i.file.Name() }

// Close unmaps, syncs, and truncates the file back to its real size.
func (i *index) Close() error {
	// Munmap writes dirty pages back to the file (MAP_SHARED); Sync then
	// forces them from the OS page cache to stable storage.
	if err := syscall.Munmap(i.mmap); err != nil {
		return err
	}
	if err := i.file.Sync(); err != nil {
		return err
	}
	if err := i.file.Truncate(int64(i.size)); err != nil {
		return err
	}
	return i.file.Close()
}
