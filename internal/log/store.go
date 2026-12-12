package log

import (
	"bufio"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

const (
	lenWidth    = 8                   // bytes for each record's length prefix
	crcWidth    = 4                   // bytes for each record's CRC32-C checksum
	headerWidth = lenWidth + crcWidth // total header bytes before the data
)

// crcTable uses the Castagnoli polynomial (CRC32-C): better error detection
// than IEEE and hardware-accelerated on modern CPUs. Kafka uses it too.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorruptRecord means a record failed validation: bad checksum, or a length
// that points past the end of the file (a torn or garbage write).
var ErrCorruptRecord = errors.New("corrupt record")

// recordWidth is the on-disk size of a record holding dataLen bytes.
func recordWidth(dataLen int) uint64 { return headerWidth + uint64(dataLen) }

// store is an append-only file of checksummed, length-prefixed records:
//
//	| 8-byte length | 4-byte CRC32-C of data | data ... | next record ...
//
// Writes go through a bufio.Writer so many small appends become a few large
// write syscalls. Buffered bytes are NOT durable until Sync: a crash loses
// them. The Log decides how often to Sync (Config.SyncEvery).
type store struct {
	mu   sync.Mutex
	file *os.File
	buf  *bufio.Writer
	size uint64 // logical size, including bytes still in buf
}

func newStore(f *os.File) (*store, error) {
	fi, err := os.Stat(f.Name())
	if err != nil {
		return nil, err
	}
	return &store{
		file: f,
		buf:  bufio.NewWriter(f),
		size: uint64(fi.Size()),
	}, nil
}

// Append writes p as one record.
// It returns n, the total bytes written (header + data), and pos, the byte
// position where the record starts; the index stores pos so reads can seek.
func (s *store) Append(p []byte) (n uint64, pos uint64, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	pos = s.size
	var hdr [headerWidth]byte
	enc.PutUint64(hdr[:lenWidth], uint64(len(p)))
	enc.PutUint32(hdr[lenWidth:], crc32.Checksum(p, crcTable))
	if _, err := s.buf.Write(hdr[:]); err != nil {
		return 0, 0, err
	}
	if _, err := s.buf.Write(p); err != nil {
		return 0, 0, err
	}
	n = recordWidth(len(p))
	s.size += n
	return n, pos, nil
}

// Read returns the record starting at byte position pos, after verifying it.
// Errors: io.ErrUnexpectedEOF if not even a header fits, ErrCorruptRecord if
// the length or checksum is wrong.
func (s *store) Read(pos uint64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// The record may still be sitting in the write buffer.
	if err := s.buf.Flush(); err != nil {
		return nil, err
	}
	if pos+headerWidth > s.size {
		return nil, io.ErrUnexpectedEOF
	}
	var hdr [headerWidth]byte
	if _, err := s.file.ReadAt(hdr[:], int64(pos)); err != nil {
		return nil, err
	}
	length := enc.Uint64(hdr[:lenWidth])
	// Guard BEFORE allocating: a garbage length could be ~2^64 and would
	// crash the process with an out-of-memory panic.
	if length > s.size-pos-headerWidth {
		return nil, fmt.Errorf("%w: length %d at pos %d exceeds file size %d",
			ErrCorruptRecord, length, pos, s.size)
	}
	data := make([]byte, length)
	if _, err := s.file.ReadAt(data, int64(pos+headerWidth)); err != nil {
		return nil, err
	}
	if got, want := crc32.Checksum(data, crcTable), enc.Uint32(hdr[lenWidth:]); got != want {
		return nil, fmt.Errorf("%w: checksum mismatch at pos %d (got %08x, want %08x)",
			ErrCorruptRecord, pos, got, want)
	}
	return data, nil
}

// ReadAt implements io.ReaderAt over the raw file (used later for snapshots
// and for streaming whole segments to followers / consumers).
func (s *store) ReadAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.buf.Flush(); err != nil {
		return 0, err
	}
	return s.file.ReadAt(p, off)
}

// Sync flushes the buffer and fsyncs, making every appended record durable.
// This is the expensive call: it waits for the disk.
func (s *store) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.buf.Flush(); err != nil {
		return err
	}
	return s.file.Sync()
}

// Truncate cuts the file to size bytes. Used by crash recovery to drop a torn tail.
func (s *store) Truncate(size uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.buf.Flush(); err != nil {
		return err
	}
	if err := s.file.Truncate(int64(size)); err != nil {
		return err
	}
	s.size = size
	return nil
}

// Size returns the store's logical size in bytes.
func (s *store) Size() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}

// Close flushes buffered writes and closes the file.
func (s *store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.buf.Flush(); err != nil {
		return err
	}
	return s.file.Close()
}
