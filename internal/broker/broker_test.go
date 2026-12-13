package broker

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	mqlog "github.com/raamsubash032-arch/go-project/internal/log"
)

func openTestBroker(t *testing.T, dir string, configure func(*Config)) *Broker {
	t.Helper()
	cfg := Config{Dir: dir}
	cfg.Log.Segment.MaxStoreBytes = 1024
	if configure != nil {
		configure(&cfg)
	}
	b, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

func TestRecordCodec(t *testing.T) {
	ts := time.UnixMilli(1_765_000_000_123)
	for _, tc := range []struct{ key, value []byte }{
		{[]byte("user-1"), []byte("hello")},
		{nil, []byte("no key")},
		{[]byte("k"), nil},
		{bytes.Repeat([]byte("k"), 300), bytes.Repeat([]byte("v"), 1000)}, // multi-byte varint
	} {
		r, err := decodeRecord(encodeRecord(tc.key, tc.value, ts, RaftPos{}))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(r.Key, tc.key) || !bytes.Equal(r.Value, tc.value) || !r.Timestamp.Equal(ts) {
			t.Fatalf("round trip: got (%q, %q, %v)", r.Key, r.Value, r.Timestamp)
		}
	}
	for _, bad := range [][]byte{nil, {1, 2, 3}, append([]byte{9}, make([]byte, 9)...)} {
		if _, err := decodeRecord(bad); !errors.Is(err, ErrBadRecord) {
			t.Fatalf("decode(%v) err = %v, want ErrBadRecord", bad, err)
		}
	}
}

func TestPartitioner(t *testing.T) {
	topic := &Topic{Name: "t", partitions: make([]*mqlog.Log, 4)}

	// Same key -> same partition, every time.
	p := topic.partitionFor([]byte("user-42"))
	for i := 0; i < 100; i++ {
		if got := topic.partitionFor([]byte("user-42")); got != p {
			t.Fatalf("key moved from partition %d to %d", p, got)
		}
	}

	// Many keys spread over all partitions.
	seen := map[uint32]int{}
	for i := 0; i < 1000; i++ {
		seen[topic.partitionFor([]byte(fmt.Sprintf("user-%d", i)))]++
	}
	for p := uint32(0); p < 4; p++ {
		if seen[p] < 150 { // perfectly even would be 250
			t.Fatalf("partition %d got only %d of 1000 keys: %v", p, seen[p], seen)
		}
	}

	// No key -> round-robin.
	for i := 0; i < 8; i++ {
		if got := topic.partitionFor(nil); got != uint32(i%4) {
			t.Fatalf("round-robin step %d = %d, want %d", i, got, i%4)
		}
	}
}

func TestCreateTopicValidationAndPersistence(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir, nil)

	for _, bad := range []string{"", "has space", "__internal", "..", "a/b"} {
		if _, err := b.CreateTopic(bad, 1); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("CreateTopic(%q) err = %v, want ErrInvalidArgument", bad, err)
		}
	}
	if _, err := b.CreateTopic("orders", 0); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("0 partitions err = %v", err)
	}
	if _, err := b.CreateTopic("orders", 3); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateTopic("orders", 3); !errors.Is(err, ErrTopicExists) {
		t.Fatalf("duplicate err = %v, want ErrTopicExists", err)
	}
	if _, _, err := b.Produce("orders", []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.Produce("missing", nil, []byte("v")); !errors.Is(err, ErrUnknownTopic) {
		t.Fatalf("produce to unknown topic err = %v, want ErrUnknownTopic", err)
	}
	b.Close()

	// A directory without topic.json (crashed creation) is ignored on load.
	os.MkdirAll(filepath.Join(dir, "half-created", "0"), 0o755)

	b = openTestBroker(t, dir, nil)
	topics := b.Topics()
	if len(topics) != 1 || topics[0].Name != "orders" || len(topics[0].Partitions) != 3 {
		t.Fatalf("topics after reopen = %+v", topics)
	}
	total := uint64(0)
	for _, p := range topics[0].Partitions {
		total += p.NextOffset
	}
	if total != 1 {
		t.Fatalf("records after reopen = %d, want 1", total)
	}
}

func TestProduceReadAndKeyOrdering(t *testing.T) {
	b := openTestBroker(t, t.TempDir(), nil)
	if _, err := b.CreateTopic("events", 4); err != nil {
		t.Fatal(err)
	}

	// All events for one key land in one partition, in order.
	var part uint32
	for i := 0; i < 20; i++ {
		p, off, err := b.Produce("events", []byte("user-7"), []byte(fmt.Sprintf("event-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			part = p
		}
		if p != part || off != uint64(i) {
			t.Fatalf("event %d stored at p%d/%d, want p%d/%d", i, p, off, part, i)
		}
	}
	for i := 0; i < 20; i++ {
		r, err := b.Read("events", part, uint64(i))
		if err != nil {
			t.Fatal(err)
		}
		if string(r.Key) != "user-7" || string(r.Value) != fmt.Sprintf("event-%d", i) {
			t.Fatalf("read %d = (%q, %q)", i, r.Key, r.Value)
		}
		if time.Since(r.Timestamp) > time.Minute {
			t.Fatalf("timestamp %v not set on append", r.Timestamp)
		}
	}
	if _, err := b.Read("events", 9, 0); !errors.Is(err, ErrUnknownPartition) {
		t.Fatalf("bad partition err = %v, want ErrUnknownPartition", err)
	}
}

func TestAutoCreateTopics(t *testing.T) {
	b := openTestBroker(t, t.TempDir(), func(c *Config) {
		c.AutoCreateTopics = true
		c.DefaultPartitions = 3
	})
	if _, _, err := b.Produce("auto", nil, []byte("v")); err != nil {
		t.Fatal(err)
	}
	topic, err := b.Topic("auto")
	if err != nil {
		t.Fatal(err)
	}
	if topic.NumPartitions() != 3 {
		t.Fatalf("auto-created partitions = %d, want 3", topic.NumPartitions())
	}
}

func TestBackgroundRetention(t *testing.T) {
	b := openTestBroker(t, t.TempDir(), func(c *Config) {
		c.Log.Segment.MaxStoreBytes = 128
		c.Log.Retention.MaxBytes = 256
		c.RetentionInterval = 10 * time.Millisecond
	})
	if _, err := b.CreateTopic("logs", 1); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if _, _, err := b.Produce("logs", nil, []byte(fmt.Sprintf("line-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for b.Topics()[0].Partitions[0].LowestOffset == 0 {
		if time.Now().After(deadline) {
			t.Fatal("background retention never deleted old segments")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestOffsetsSurviveRestart(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir, nil)
	if _, err := b.CreateTopic("orders", 2); err != nil {
		t.Fatal(err)
	}
	a, err := b.JoinGroup("billing", "orders", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.CommitOffset("billing", a.MemberID, a.Generation, 0, 10); err != nil {
		t.Fatal(err)
	}
	if err := b.CommitOffset("billing", a.MemberID, a.Generation, 1, 5); err != nil {
		t.Fatal(err)
	}
	if err := b.CommitOffset("billing", a.MemberID, a.Generation, 0, 12); err != nil { // latest wins
		t.Fatal(err)
	}
	b.Close()

	b = openTestBroker(t, dir, nil)
	got := b.FetchOffsets("billing", "orders")
	if got[0] != 12 || got[1] != 5 || len(got) != 2 {
		t.Fatalf("offsets after restart = %v, want map[0:12 1:5]", got)
	}
	if other := b.FetchOffsets("other-group", "orders"); len(other) != 0 {
		t.Fatalf("unrelated group has offsets: %v", other)
	}
}

// Cluster mode: AppendRecord skips Raft entries already applied, including
// after a restart (the index is recovered from the last stored record).
func TestAppendRecordIdempotent(t *testing.T) {
	dir := t.TempDir()
	b := openTestBroker(t, dir, nil)
	if _, err := b.CreateTopic("t", 2); err != nil {
		t.Fatal(err)
	}
	ts := time.UnixMilli(1_700_000_000_000)
	positions := []RaftPos{{5, 0}, {6, 0}, {6, 1}, {9, 0}} // entry 6 is a batch of two
	for i, pos := range positions {
		off, err := b.AppendRecord("t", 1, []byte("k"), []byte{byte(i)}, ts, pos)
		if err != nil || off != uint64(i) {
			t.Fatalf("append %v: off %d, %v", pos, off, err)
		}
	}
	if _, err := b.AppendRecord("t", 1, nil, nil, ts, RaftPos{9, 0}); !errors.Is(err, ErrAlreadyApplied) {
		t.Fatalf("re-apply: got %v, want ErrAlreadyApplied", err)
	}
	if err := b.ApplyCommitOffset("g", "t", 1, 3, 10); err != nil {
		t.Fatal(err)
	}
	b.Close()

	b = openTestBroker(t, dir, nil)
	defer b.Close()
	// A replay after reopening: every entry is recognized, with its offset.
	if _, err := b.AppendRecord("t", 1, nil, nil, ts, RaftPos{1, 0}); err != ErrAlreadyAppliedGone {
		t.Fatalf("entry never stored here: got %v, want ErrAlreadyAppliedGone", err)
	}
	for i, pos := range positions {
		off, err := b.AppendRecord("t", 1, nil, nil, ts, pos)
		if err != ErrAlreadyApplied || off != uint64(i) {
			t.Fatalf("after reopen, %v: off %d, %v; want %d, ErrAlreadyApplied", pos, off, err, i)
		}
	}
	if err := b.ApplyCommitOffset("g", "t", 1, 99, 10); !errors.Is(err, ErrAlreadyApplied) {
		t.Fatalf("commit replay: got %v", err)
	}
	if got := b.FetchOffsets("g", "t")[1]; got != 3 {
		t.Fatalf("committed offset = %d, want 3", got)
	}
	// Partition 0 is empty: any index applies there.
	if off, err := b.AppendRecord("t", 0, nil, []byte("x"), ts, RaftPos{11, 0}); err != nil || off != 0 {
		t.Fatalf("append to empty partition: %d, %v", off, err)
	}
	r, err := b.Read("t", 1, 2)
	if err != nil || r.RaftIndex != 6 || r.RaftSub != 1 || !r.Timestamp.Equal(ts) || string(r.Key) != "k" {
		t.Fatalf("read back: %+v, %v", r, err)
	}
}

// Records written before format v2 (no Raft index) still decode.
func TestDecodeRecordV1(t *testing.T) {
	v1 := []byte{1}
	v1 = binary.BigEndian.AppendUint64(v1, 1_700_000_000_000)
	v1 = binary.AppendUvarint(v1, 3)
	v1 = append(v1, "keyvalue"...)
	r, err := decodeRecord(v1)
	if err != nil || string(r.Key) != "key" || string(r.Value) != "value" || r.RaftIndex != 0 ||
		r.Timestamp.UnixMilli() != 1_700_000_000_000 {
		t.Fatalf("decode v1: %+v, %v", r, err)
	}
}
