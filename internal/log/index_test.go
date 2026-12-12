package log

import (
	"io"
	"os"
	"path/filepath"
	"testing"
)

func openIndex(t *testing.T, path string, c Config) *index {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := newIndex(f, c)
	if err != nil {
		t.Fatal(err)
	}
	return idx
}

func TestIndexWriteRead(t *testing.T) {
	var c Config
	c.Segment.MaxIndexBytes = 1024
	path := filepath.Join(t.TempDir(), "test.index")
	idx := openIndex(t, path, c)

	if _, _, err := idx.Read(-1); err != io.EOF {
		t.Fatalf("empty index Read(-1) err = %v, want io.EOF", err)
	}

	entries := []struct {
		off uint32
		pos uint64
	}{{0, 0}, {1, 10}, {2, 25}}

	for _, want := range entries {
		if err := idx.Write(want.off, want.pos); err != nil {
			t.Fatal(err)
		}
		_, pos, err := idx.Read(int64(want.off))
		if err != nil {
			t.Fatal(err)
		}
		if pos != want.pos {
			t.Fatalf("entry %d: pos = %d, want %d", want.off, pos, want.pos)
		}
	}

	// Reading past the end is an error, not garbage zeros.
	if _, _, err := idx.Read(int64(len(entries))); err != io.EOF {
		t.Fatalf("Read past end err = %v, want io.EOF", err)
	}

	// Close truncates to real size; reopening must recover the last entry.
	if err := idx.Close(); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(len(entries)) * int64(entWidth); fi.Size() != want {
		t.Fatalf("file size after Close = %d, want %d", fi.Size(), want)
	}

	idx = openIndex(t, path, c)
	defer idx.Close()
	off, pos, err := idx.Read(-1)
	if err != nil {
		t.Fatal(err)
	}
	last := entries[len(entries)-1]
	if off != last.off || pos != last.pos {
		t.Fatalf("last entry = (%d,%d), want (%d,%d)", off, pos, last.off, last.pos)
	}
}

func TestIndexFull(t *testing.T) {
	var c Config
	c.Segment.MaxIndexBytes = entWidth * 2 // room for exactly 2 entries
	idx := openIndex(t, filepath.Join(t.TempDir(), "full.index"), c)
	defer idx.Close()

	for i := uint32(0); i < 2; i++ {
		if err := idx.Write(i, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.Write(2, 2); err != io.EOF {
		t.Fatalf("write to full index err = %v, want io.EOF", err)
	}
}
