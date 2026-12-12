package raft

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// HardState is the state Raft must persist BEFORE answering any RPC
// (paper Figure 2, "Persistent state on all servers").
//
// Why: if a node votes for A in term 5, crashes, restarts and forgets, it could
// vote for B in term 5 too, and two leaders could be elected in one term.
type HardState struct {
	Term     uint64 `json:"term"`
	VotedFor string `json:"voted_for"`
	// Week 6 adds the log itself.
}

// Storage persists HardState durably.
type Storage interface {
	LoadState() (HardState, error)
	SaveState(HardState) error
}

// MemoryStorage keeps state in memory. Tests reuse one instance across a
// node "restart" to simulate a disk that survives the crash.
type MemoryStorage struct {
	mu    sync.Mutex
	state HardState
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

// FileStorage stores HardState in a JSON file, replaced atomically on every
// save (temp file + fsync + rename + directory fsync), so a crash leaves
// either the old state or the new one, never a torn file.
type FileStorage struct {
	path string
}

// NewFileStorage stores state at path (the directory must exist).
func NewFileStorage(path string) *FileStorage { return &FileStorage{path: path} }

func (f *FileStorage) LoadState() (HardState, error) {
	var s HardState
	b, err := os.ReadFile(f.path)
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
	tmp := f.path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(b); err != nil {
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
	if err := os.Rename(tmp, f.path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(f.path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
