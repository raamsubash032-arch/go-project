package raft

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

// HardState is the state Raft must persist BEFORE answering any RPC
// (paper Figure 2, "Persistent state on all servers"), together with the log.
//
// Why: if a node votes for A in term 5, crashes, restarts and forgets, it could
// vote for B in term 5 too, and two leaders could be elected in one term.
type HardState struct {
	Term     uint64 `json:"term"`
	VotedFor string `json:"voted_for"`
}

// Storage persists HardState and the log durably.
type Storage interface {
	LoadState() (HardState, error)
	SaveState(HardState) error

	// LoadEntries returns the whole log, entries with Index 1, 2, 3, ...
	LoadEntries() ([]Entry, error)
	// StoreEntries durably removes every entry with Index >= from, then
	// appends entries (the first of which has Index == from).
	StoreEntries(from uint64, entries []Entry) error
}

// MemoryStorage keeps everything in memory. Tests reuse one instance across a
// node "restart" to simulate a disk that survives the crash.
type MemoryStorage struct {
	mu      sync.Mutex
	state   HardState
	entries []Entry
}

func (m *MemoryStorage) LoadState() (HardState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state, nil
}

func (m *MemoryStorage) SaveState(s HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = s
	return nil
}

func (m *MemoryStorage) LoadEntries() ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.entries), nil
}

func (m *MemoryStorage) StoreEntries(from uint64, entries []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if from == 0 || from > uint64(len(m.entries))+1 {
		return fmt.Errorf("raft storage: store from %d leaves a gap after %d", from, len(m.entries))
	}
	// Plain append: amortized O(1). (A full slice expression here would copy
	// the whole log on every call; no one else holds m.entries' backing array,
	// since LoadEntries returns a copy.)
	m.entries = append(m.entries[:from-1], entries...)
	return nil
}

// FileStorage keeps state in <dir>/state.json and the log in <dir>/raft.log.
//
// state.json is replaced atomically (temp file + fsync + rename + dir fsync).
// raft.log is an append-only file of checksummed records, the same technique
// as the week 2 storage engine:
//
//	| 8-byte length | 4-byte CRC32-C | 8-byte index | 8-byte term | 1-byte type | data |
//
// A torn record at the end (crash mid-write) is detected by its checksum and
// cut off on load. Truncating a suffix (when a follower's log conflicts with
// the leader's) is a file truncate at the remembered byte offset.
type FileStorage struct {
	dir string

	mu      sync.Mutex
	log     *os.File
	offsets []int64 // offsets[i] = byte position of the entry with Index i+1
	size    int64
}

const entryHeader = 8 + 4 + 8 + 8 + 1

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// NewFileStorage opens (or creates) storage in dir.
func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "raft.log"), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &FileStorage{dir: dir, log: f}, nil
}

// Close closes the log file.
func (f *FileStorage) Close() error { return f.log.Close() }

func (f *FileStorage) LoadState() (HardState, error) {
	var s HardState
	b, err := os.ReadFile(filepath.Join(f.dir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return s, nil // brand-new node
	}
	if err != nil {
		return s, err
	}
	return s, json.Unmarshal(b, &s)
}

func (f *FileStorage) SaveState(s HardState) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(f.dir, "state.json"), b)
}

// LoadEntries reads the whole log, verifying every record, and truncates a
// torn tail. Must be called once, before StoreEntries.
func (f *FileStorage) LoadEntries() ([]Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if _, err := f.log.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	r := bufio.NewReader(f.log)
	var entries []Entry
	f.offsets, f.size = nil, 0
	for {
		e, n, err := readEntry(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			// Torn or corrupt record: everything from here on is lost from
			// the crash. Cut the file back to the last good record.
			if err := f.log.Truncate(f.size); err != nil {
				return nil, err
			}
			break
		}
		if e.Index != uint64(len(entries))+1 {
			return nil, fmt.Errorf("raft log: entry %d found at position %d", e.Index, len(entries)+1)
		}
		entries = append(entries, e)
		f.offsets = append(f.offsets, f.size)
		f.size += n
	}
	return entries, nil
}

func readEntry(r io.Reader) (Entry, int64, error) {
	var hdr [entryHeader]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return Entry{}, 0, errTorn
		}
		return Entry{}, 0, err // io.EOF: clean end of file
	}
	dataLen := binary.BigEndian.Uint64(hdr[0:8])
	if dataLen > 1<<30 {
		return Entry{}, 0, errTorn
	}
	data := make([]byte, dataLen)
	if _, err := io.ReadFull(r, data); err != nil {
		return Entry{}, 0, errTorn
	}
	h := crc32.New(crcTable)
	h.Write(hdr[12:])
	h.Write(data)
	if h.Sum32() != binary.BigEndian.Uint32(hdr[8:12]) {
		return Entry{}, 0, errTorn
	}
	e := Entry{
		Index: binary.BigEndian.Uint64(hdr[12:20]),
		Term:  binary.BigEndian.Uint64(hdr[20:28]),
		Type:  EntryType(hdr[28]),
	}
	if dataLen > 0 {
		e.Data = data
	}
	return e, entryHeader + int64(dataLen), nil
}

var errTorn = errors.New("torn or corrupt raft log record")

func encodeEntry(e Entry) []byte {
	buf := make([]byte, entryHeader, entryHeader+len(e.Data))
	binary.BigEndian.PutUint64(buf[0:8], uint64(len(e.Data)))
	binary.BigEndian.PutUint64(buf[12:20], e.Index)
	binary.BigEndian.PutUint64(buf[20:28], e.Term)
	buf[28] = byte(e.Type)
	buf = append(buf, e.Data...)
	binary.BigEndian.PutUint32(buf[8:12], crc32.Checksum(buf[12:], crcTable))
	return buf
}

func (f *FileStorage) StoreEntries(from uint64, entries []Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if from == 0 || from > uint64(len(f.offsets))+1 {
		return fmt.Errorf("raft storage: store from %d leaves a gap after %d", from, len(f.offsets))
	}
	if from <= uint64(len(f.offsets)) { // drop the conflicting suffix
		cut := f.offsets[from-1]
		if err := f.log.Truncate(cut); err != nil {
			return err
		}
		f.offsets, f.size = f.offsets[:from-1], cut
	}
	if len(entries) > 0 {
		var buf []byte
		for _, e := range entries {
			f.offsets = append(f.offsets, f.size+int64(len(buf)))
			buf = append(buf, encodeEntry(e)...)
		}
		if _, err := f.log.Write(buf); err != nil {
			return err
		}
		f.size += int64(len(buf))
	}
	return f.log.Sync() // durable before we acknowledge anything
}

// writeFileAtomic replaces path so readers see the old file or the complete
// new one, never a partial write.
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
