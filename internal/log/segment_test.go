package log

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"
)

func TestSegmentAppendRead(t *testing.T) {
	dir := t.TempDir()
	var c Config
	c.Segment.MaxStoreBytes = 1024
	c.Segment.MaxIndexBytes = entWidth * 3 // index fills after 3 records

	s, err := newSegment(dir, 16, c)
	if err != nil {
		t.Fatal(err)
	}
	if s.nextOffset != 16 || s.IsMaxed() {
		t.Fatalf("new segment: nextOffset=%d maxed=%v", s.nextOffset, s.IsMaxed())
	}

	for i := uint64(0); i < 3; i++ {
		off, err := s.Append(testRecord)
		if err != nil {
			t.Fatal(err)
		}
		if off != 16+i {
			t.Fatalf("offset = %d, want %d", off, 16+i)
		}
		got, err := s.Read(off)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, testRecord) {
			t.Fatalf("got %q, want %q", got, testRecord)
		}
	}

	// Index is full now.
	if _, err := s.Append(testRecord); err != io.EOF {
		t.Fatalf("append to full segment err = %v, want io.EOF", err)
	}
	if !s.IsMaxed() {
		t.Fatal("segment should be maxed (index full)")
	}

	// Out-of-range reads on both sides.
	for _, off := range []uint64{15, 19} {
		if _, err := s.Read(off); !errors.Is(err, ErrOffsetOutOfRange) {
			t.Fatalf("Read(%d) err = %v, want ErrOffsetOutOfRange", off, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen with a tiny store limit: state is recovered from disk, and the
	// segment is maxed by store size this time.
	c.Segment.MaxStoreBytes = uint64(len(testRecord) * 3)
	c.Segment.MaxIndexBytes = 1024
	s, err = newSegment(dir, 16, c)
	if err != nil {
		t.Fatal(err)
	}
	if s.nextOffset != 19 {
		t.Fatalf("nextOffset after reopen = %d, want 19", s.nextOffset)
	}
	if !s.IsMaxed() {
		t.Fatal("segment should be maxed (store full)")
	}

	// Remove deletes files; a fresh segment at the same base starts empty.
	if err := s.Remove(); err != nil {
		t.Fatal(err)
	}
	s, err = newSegment(dir, 16, c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.nextOffset != 16 || s.IsMaxed() {
		t.Fatalf("after Remove: nextOffset=%d maxed=%v", s.nextOffset, s.IsMaxed())
	}
}

// Week 1 "done" criterion: write 1M records, read any back by offset.
// Skipped with -short so the normal test loop stays fast.
func TestSegmentMillionRecords(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 1M-record test in -short mode")
	}
	const n = 1_000_000
	var c Config
	c.Segment.MaxStoreBytes = 1 << 30
	c.Segment.MaxIndexBytes = entWidth * n

	s, err := newSegment(t.TempDir(), 0, c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	for i := 0; i < n; i++ {
		if _, err := s.Append([]byte(fmt.Sprintf("record-%d", i))); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	for _, off := range []uint64{0, 1, 123_456, 999_999} {
		got, err := s.Read(off)
		if err != nil {
			t.Fatal(err)
		}
		if want := fmt.Sprintf("record-%d", off); string(got) != want {
			t.Fatalf("Read(%d) = %q, want %q", off, got, want)
		}
	}
}

// Baseline write throughput. Record your number in the README; week 2's
// batched fsync and week 9's optimizations get measured against it.
func BenchmarkSegmentAppend(b *testing.B) {
	var c Config
	c.Segment.MaxStoreBytes = 1 << 40
	c.Segment.MaxIndexBytes = entWidth * uint64(b.N+1)
	s, err := newSegment(b.TempDir(), 0, c)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()

	record := bytes.Repeat([]byte("x"), 256) // 256-byte messages
	b.SetBytes(int64(len(record)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.Append(record); err != nil {
			b.Fatal(err)
		}
	}
}
