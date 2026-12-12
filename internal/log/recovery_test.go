package log

import (
	"bytes"
	"errors"
	"os"
	"syscall"
	"testing"
)

func recoveryConfig() Config {
	var c Config
	c.Segment.MaxStoreBytes = 1024
	c.Segment.MaxIndexBytes = 1024
	return c
}

// abandon simulates a process crash: the segment is dropped without Close.
// Its write buffer is discarded and the index file is left at MaxIndexBytes.
func abandon(t *testing.T, s *segment) {
	t.Helper()
	if err := syscall.Munmap(s.index.mmap); err != nil {
		t.Fatal(err)
	}
	s.index.file.Close()
	s.store.file.Close() // closes the fd only; bufio buffer is NOT flushed
}

func TestSegmentRecoversAfterCrash(t *testing.T) {
	dir := t.TempDir()
	c := recoveryConfig()

	s, err := newSegment(dir, 0, c)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := s.Append(testRecord); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Sync(); err != nil { // records 0-4 are durable
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ { // records 5-6 sit in the write buffer only
		if _, err := s.Append(testRecord); err != nil {
			t.Fatal(err)
		}
	}
	indexPath := s.index.Name()
	abandon(t, s)

	// This is the week 1 bug: the index file is still padded to MaxIndexBytes,
	// and it holds entries 5-6 pointing at data that never reached the store.
	if fi, _ := os.Stat(indexPath); uint64(fi.Size()) != c.Segment.MaxIndexBytes {
		t.Fatalf("index size after crash = %d, want %d", fi.Size(), c.Segment.MaxIndexBytes)
	}

	s, err = newSegment(dir, 0, c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.nextOffset != 5 {
		t.Fatalf("nextOffset after recovery = %d, want 5 (only synced records survive)", s.nextOffset)
	}
	for off := uint64(0); off < 5; off++ {
		got, err := s.Read(off)
		if err != nil || !bytes.Equal(got, testRecord) {
			t.Fatalf("Read(%d) = %q, %v", off, got, err)
		}
	}
	if _, err := s.Read(5); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("Read(5) err = %v, want ErrOffsetOutOfRange", err)
	}
	// And the log keeps working: the next record reuses offset 5.
	if off, err := s.Append(testRecord); err != nil || off != 5 {
		t.Fatalf("Append after recovery = %d, %v; want 5", off, err)
	}
}

func TestSegmentTruncatesTornTail(t *testing.T) {
	dir := t.TempDir()
	c := recoveryConfig()

	s, err := newSegment(dir, 0, c)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := s.Append(testRecord); err != nil {
			t.Fatal(err)
		}
	}
	storePath := s.store.file.Name()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Stat(storePath)
	goodSize := fi.Size()

	// Simulate a write cut off mid-record: a header promising 100 bytes, then 3.
	f, err := os.OpenFile(storePath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	torn := make([]byte, headerWidth)
	enc.PutUint64(torn, 100)
	f.Write(append(torn, "abc"...))
	f.Close()

	s, err = newSegment(dir, 0, c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.nextOffset != 3 {
		t.Fatalf("nextOffset = %d, want 3", s.nextOffset)
	}
	if fi, _ := os.Stat(storePath); fi.Size() != goodSize {
		t.Fatalf("store size = %d, want %d (torn tail removed)", fi.Size(), goodSize)
	}
	off, err := s.Append([]byte("after"))
	if err != nil || off != 3 {
		t.Fatalf("Append = %d, %v; want 3", off, err)
	}
	if got, err := s.Read(3); err != nil || string(got) != "after" {
		t.Fatalf("Read(3) = %q, %v", got, err)
	}
}

func TestSegmentRebuildsMissingIndex(t *testing.T) {
	dir := t.TempDir()
	c := recoveryConfig()

	s, err := newSegment(dir, 0, c)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err := s.Append(testRecord); err != nil {
			t.Fatal(err)
		}
	}
	indexPath := s.index.Name()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// The index is only a cache: delete it and it gets rebuilt from the store.
	if err := os.Remove(indexPath); err != nil {
		t.Fatal(err)
	}
	s, err = newSegment(dir, 0, c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.nextOffset != 4 {
		t.Fatalf("nextOffset = %d, want 4", s.nextOffset)
	}
	for off := uint64(0); off < 4; off++ {
		if got, err := s.Read(off); err != nil || !bytes.Equal(got, testRecord) {
			t.Fatalf("Read(%d) = %q, %v", off, got, err)
		}
	}
}
