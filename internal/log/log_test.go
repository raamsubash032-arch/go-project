package log

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

// Small segments so a test with ~100 records rolls through several of them.
func smallLogConfig() Config {
	var c Config
	c.Segment.MaxStoreBytes = 256
	c.Segment.MaxIndexBytes = 1024
	return c
}

func rec(i uint64) []byte { return []byte(fmt.Sprintf("record-%d", i)) }

func appendN(t *testing.T, l *Log, n uint64) {
	t.Helper()
	start := l.NextOffset()
	for i := start; i < start+n; i++ {
		off, err := l.Append(rec(i))
		if err != nil {
			t.Fatal(err)
		}
		if off != i {
			t.Fatalf("Append offset = %d, want %d", off, i)
		}
	}
}

func checkReadable(t *testing.T, l *Log, from, to uint64) {
	t.Helper()
	for i := from; i < to; i++ {
		got, err := l.Read(i)
		if err != nil {
			t.Fatalf("Read(%d): %v", i, err)
		}
		if !bytes.Equal(got, rec(i)) {
			t.Fatalf("Read(%d) = %q, want %q", i, got, rec(i))
		}
	}
}

func TestLogAppendReadAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLog(dir, smallLogConfig())
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, l, 100)

	if len(l.segments) < 2 {
		t.Fatalf("expected the log to roll into several segments, got %d", len(l.segments))
	}
	checkReadable(t, l, 0, 100)
	if _, err := l.Read(100); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("Read(100) err = %v, want ErrOffsetOutOfRange", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: segments are discovered from file names and state is restored.
	l, err = NewLog(dir, smallLogConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if l.LowestOffset() != 0 || l.NextOffset() != 100 {
		t.Fatalf("after reopen: lowest=%d next=%d, want 0 and 100", l.LowestOffset(), l.NextOffset())
	}
	checkReadable(t, l, 0, 100)
	appendN(t, l, 10)
	checkReadable(t, l, 0, 110)
}

func TestLogInitialOffset(t *testing.T) {
	c := smallLogConfig()
	c.Segment.InitialOffset = 50
	l, err := NewLog(t.TempDir(), c)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if off, err := l.Append(rec(50)); err != nil || off != 50 {
		t.Fatalf("first Append = %d, %v; want 50", off, err)
	}
	if _, err := l.Read(49); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("Read(49) err = %v, want ErrOffsetOutOfRange", err)
	}
}

func TestLogRetentionBySize(t *testing.T) {
	dir := t.TempDir()
	c := smallLogConfig()
	c.Retention.MaxBytes = 600
	l, err := NewLog(dir, c)
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, l, 100)
	before := len(l.segments)

	removed, err := l.ApplyRetention(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if removed == 0 || len(l.segments) != before-removed {
		t.Fatalf("removed=%d, segments %d -> %d", removed, before, len(l.segments))
	}
	if l.Size() > c.Retention.MaxBytes {
		t.Fatalf("size after retention = %d, want <= %d", l.Size(), c.Retention.MaxBytes)
	}
	low := l.LowestOffset()
	if low == 0 {
		t.Fatal("lowest offset should have advanced")
	}
	if _, err := l.Read(low - 1); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("Read(deleted) err = %v, want ErrOffsetOutOfRange", err)
	}
	checkReadable(t, l, low, 100)

	// Deleted files stay deleted across restarts.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l, err = NewLog(dir, c)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if l.LowestOffset() != low {
		t.Fatalf("lowest after reopen = %d, want %d", l.LowestOffset(), low)
	}
}

func TestLogRetentionByAge(t *testing.T) {
	c := smallLogConfig()
	c.Retention.MaxAge = time.Hour
	l, err := NewLog(t.TempDir(), c)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	appendN(t, l, 100)

	// Nothing is old yet.
	if removed, err := l.ApplyRetention(time.Now()); err != nil || removed != 0 {
		t.Fatalf("fresh log: removed=%d err=%v, want 0", removed, err)
	}

	// Backdate every segment except the active one by two hours.
	old := time.Now().Add(-2 * time.Hour)
	for _, s := range l.segments[:len(l.segments)-1] {
		if err := os.Chtimes(s.store.file.Name(), old, old); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.ApplyRetention(time.Now()); err != nil {
		t.Fatal(err)
	}
	if len(l.segments) != 1 {
		t.Fatalf("segments after age retention = %d, want 1 (only active)", len(l.segments))
	}
	checkReadable(t, l, l.LowestOffset(), l.NextOffset())
}

// Throughput under each durability setting: the core trade-off of week 2.
// Note: on macOS, Go's File.Sync uses F_FULLFSYNC (a true flush to the disk),
// so sync=1 is much slower than on Linux.
func BenchmarkLogAppend(b *testing.B) {
	record := bytes.Repeat([]byte("x"), 256)
	for _, every := range []int{0, 100, 1} {
		b.Run(fmt.Sprintf("SyncEvery=%d", every), func(b *testing.B) {
			var c Config
			c.SyncEvery = every
			l, err := NewLog(b.TempDir(), c)
			if err != nil {
				b.Fatal(err)
			}
			defer l.Close()
			b.SetBytes(int64(len(record)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := l.Append(record); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestLogWaitFor(t *testing.T) {
	l, err := NewLog(t.TempDir(), smallLogConfig())
	if err != nil {
		t.Fatal(err)
	}
	appendN(t, l, 1)

	// Already present: returns immediately.
	if err := l.WaitFor(context.Background(), 0); err != nil {
		t.Fatalf("WaitFor(existing) = %v", err)
	}

	// Not present yet: blocks until another goroutine appends it.
	done := make(chan error, 1)
	go func() { done <- l.WaitFor(context.Background(), 1) }()
	select {
	case err := <-done:
		t.Fatalf("WaitFor returned early: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	appendN(t, l, 1)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("WaitFor after append = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitFor did not wake up after append")
	}

	// Context deadline is respected.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := l.WaitFor(ctx, 100); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitFor with deadline = %v, want DeadlineExceeded", err)
	}

	// Closing the log wakes waiters with ErrClosed.
	go func() { done <- l.WaitFor(context.Background(), 100) }()
	time.Sleep(20 * time.Millisecond)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("WaitFor on close = %v, want ErrClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitFor did not wake up on Close")
	}
	if _, err := l.Append(rec(0)); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after Close = %v, want ErrClosed", err)
	}
	if _, err := l.Read(0); !errors.Is(err, ErrClosed) {
		t.Fatalf("Read after Close = %v, want ErrClosed", err)
	}
}
