package log

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

var testRecord = []byte("hello world")

// width of one stored record: header (length + CRC) + data
var testWidth = recordWidth(len(testRecord))

func openStoreFile(t *testing.T, path string) *os.File {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestStoreAppendRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.store")
	s, err := newStore(openStoreFile(t, path))
	if err != nil {
		t.Fatal(err)
	}

	for i := uint64(1); i <= 3; i++ {
		n, pos, err := s.Append(testRecord)
		if err != nil {
			t.Fatal(err)
		}
		if pos+n != testWidth*i {
			t.Fatalf("record %d: pos+n = %d, want %d", i, pos+n, testWidth*i)
		}
	}

	for i, pos := uint64(1), uint64(0); i <= 3; i++ {
		got, err := s.Read(pos)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, testRecord) {
			t.Fatalf("record %d: got %q, want %q", i, got, testRecord)
		}
		pos += testWidth
	}

	// ReadAt sees the raw format: length prefix, then data.
	b := make([]byte, lenWidth)
	if _, err := s.ReadAt(b, 0); err != nil {
		t.Fatal(err)
	}
	if got := enc.Uint64(b); got != uint64(len(testRecord)) {
		t.Fatalf("length prefix = %d, want %d", got, len(testRecord))
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStorePersistsAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.store")
	s, err := newStore(openStoreFile(t, path))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Append(testRecord); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil { // Close must flush the buffer
		t.Fatal(err)
	}

	s, err = newStore(openStoreFile(t, path))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Size() != testWidth {
		t.Fatalf("size after reopen = %d, want %d", s.Size(), testWidth)
	}
	got, err := s.Read(0)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, testRecord) {
		t.Fatalf("got %q, want %q", got, testRecord)
	}
}

func TestStoreDetectsCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.store")
	s, err := newStore(openStoreFile(t, path))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Append(testRecord); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Flip one bit in the data (a "bit rot" simulation). WriteAt needs a file
	// opened without O_APPEND.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 1)
	f.ReadAt(b, headerWidth)
	b[0] ^= 0x01
	if _, err := f.WriteAt(b, headerWidth); err != nil {
		t.Fatal(err)
	}
	f.Close()

	s, err = newStore(openStoreFile(t, path))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Read(0); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("Read of corrupted record err = %v, want ErrCorruptRecord", err)
	}
}

func TestStoreRejectsHugeLength(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.store")
	// A header claiming a ~2^63-byte record: must error, not try to allocate it.
	hdr := make([]byte, headerWidth)
	enc.PutUint64(hdr, 1<<63)
	if err := os.WriteFile(path, hdr, 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := newStore(openStoreFile(t, path))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Read(0); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("err = %v, want ErrCorruptRecord", err)
	}
}
