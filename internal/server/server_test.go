package server_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/raamsubash032-arch/go-project/client"
	"github.com/raamsubash032-arch/go-project/internal/broker"
	"github.com/raamsubash032-arch/go-project/internal/server"
)

// setup starts a real gRPC server on a random localhost port and returns a
// connected client plus the broker. Everything is cleaned up after the test.
func setup(t testing.TB, configure func(*broker.Config)) (*client.Client, *broker.Broker) {
	t.Helper()
	cfg := broker.Config{Dir: t.TempDir(), SessionTimeout: 600 * time.Millisecond}
	cfg.Log.Segment.MaxStoreBytes = 4096 // small segments: tests cross segment boundaries
	if configure != nil {
		configure(&cfg)
	}
	b, err := broker.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0") // port 0 = OS picks a free port
	if err != nil {
		t.Fatal(err)
	}
	gs := server.NewGRPCServer(server.Standalone(b))
	go gs.Serve(lis)

	cl, err := client.New(lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cl.Close()
		gs.Stop()
		b.Close()
	})
	return cl, b
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func msg(i int) []byte { return []byte(fmt.Sprintf("message-%d", i)) }

func TestTopics(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)

	info, err := cl.CreateTopic(ctx, "orders", 3)
	if err != nil {
		t.Fatal(err)
	}
	if info.Name != "orders" || len(info.Partitions) != 3 {
		t.Fatalf("created %+v", info)
	}
	if _, err := cl.CreateTopic(ctx, "orders", 3); !errors.Is(err, client.ErrAlreadyExists) {
		t.Fatalf("duplicate create = %v, want ErrAlreadyExists", err)
	}
	if _, err := cl.CreateTopic(ctx, "bad name", 1); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid name code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := cl.Produce(ctx, "missing", nil, []byte("x")); !errors.Is(err, client.ErrNotFound) {
		t.Fatalf("produce to unknown topic = %v, want ErrNotFound", err)
	}
	list, err := cl.ListTopics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Name != "orders" {
		t.Fatalf("ListTopics = %+v", list)
	}
}

func TestProduceConsumeWithKeys(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)
	if _, err := cl.CreateTopic(ctx, "events", 4); err != nil {
		t.Fatal(err)
	}

	// Same key -> same partition, offsets in order.
	var first client.Position
	for i := 0; i < 10; i++ {
		pos, err := cl.Produce(ctx, "events", []byte("user-1"), msg(i))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = pos
		}
		if pos.Partition != first.Partition || pos.Offset != uint64(i) {
			t.Fatalf("record %d at %+v, want partition %d offset %d", i, pos, first.Partition, i)
		}
	}
	for i := 0; i < 10; i++ {
		r, err := cl.Consume(ctx, "events", first.Partition, uint64(i))
		if err != nil {
			t.Fatal(err)
		}
		if string(r.Key) != "user-1" || string(r.Value) != string(msg(i)) || r.Topic != "events" {
			t.Fatalf("Consume(%d) = %+v", i, r)
		}
	}
	if _, err := cl.Consume(ctx, "events", first.Partition, 10); !errors.Is(err, client.ErrOffsetOutOfRange) {
		t.Fatalf("past end = %v, want ErrOffsetOutOfRange", err)
	}
	if _, err := cl.Consume(ctx, "events", 99, 0); !errors.Is(err, client.ErrNotFound) {
		t.Fatalf("bad partition = %v, want ErrNotFound", err)
	}
}

func TestProduceBatchSpreadsAcrossPartitions(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)
	if _, err := cl.CreateTopic(ctx, "logs", 4); err != nil {
		t.Fatal(err)
	}
	msgs := make([]client.Message, 1000)
	for i := range msgs {
		msgs[i] = client.Message{Value: msg(i)} // no key: round-robin
	}
	pos, err := cl.ProduceBatch(ctx, "logs", msgs)
	if err != nil {
		t.Fatal(err)
	}
	perPartition := map[uint32]int{}
	for _, p := range pos {
		perPartition[p.Partition]++
	}
	for p := uint32(0); p < 4; p++ {
		if perPartition[p] != 250 {
			t.Fatalf("round-robin: partition counts %v, want 250 each", perPartition)
		}
	}
}

func TestSubscribeWaitsForNewRecords(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)
	if _, err := cl.CreateTopic(ctx, "live", 1); err != nil {
		t.Fatal(err)
	}
	cl.Produce(ctx, "live", nil, msg(0))

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	got := make(chan string, 10)
	subErr := make(chan error, 1)
	go func() {
		subErr <- cl.Subscribe(subCtx, "live", 0, 0, func(r client.Record) error {
			got <- string(r.Value)
			return nil
		})
	}()
	for i := 0; i < 3; i++ {
		if i > 0 {
			cl.Produce(ctx, "live", nil, msg(i)) // arrives while the stream waits
		}
		select {
		case v := <-got:
			if v != string(msg(i)) {
				t.Fatalf("got %q, want %q", v, msg(i))
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for record %d", i)
		}
	}
	cancel()
	if err := <-subErr; err != nil {
		t.Fatalf("Subscribe after cancel = %v, want nil", err)
	}
}

// collector records every (partition, offset) a group delivers, safely.
type collector struct {
	mu   sync.Mutex
	seen map[string]int // "p/offset" -> times delivered
}

func newCollector() *collector { return &collector{seen: map[string]int{}} }

func (c *collector) handler(_ context.Context, r client.Record) error {
	c.mu.Lock()
	c.seen[fmt.Sprintf("%d/%d", r.Partition, r.Offset)]++
	c.mu.Unlock()
	return nil
}

func (c *collector) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.seen)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestConsumerGroupSplitsPartitionsAndRebalances(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)
	if _, err := cl.CreateTopic(ctx, "orders", 4); err != nil {
		t.Fatal(err)
	}

	col := newCollector()
	var mu sync.Mutex
	latest := map[string][]uint32{} // member -> partitions in its latest assignment

	startMember := func() (stop func()) {
		g := cl.NewGroupConsumer("billing", "orders", col.handler)
		g.CommitInterval = 50 * time.Millisecond
		g.OnAssign = func(a client.Assignment) {
			mu.Lock()
			latest[a.MemberID] = a.Partitions
			mu.Unlock()
		}
		mctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- g.Run(mctx) }()
		return func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("member Run: %v", err)
			}
		}
	}
	ownedBy := func(n int) bool { // exactly n members, together owning all 4 partitions once
		mu.Lock()
		defer mu.Unlock()
		total, nonEmpty := 0, 0
		for _, ps := range latest {
			total += len(ps)
			if len(ps) > 0 {
				nonEmpty++
			}
		}
		return total == 4 && nonEmpty == n
	}

	stopA := startMember()
	stopB := startMember()
	waitFor(t, "two members to split 4 partitions", func() bool { return ownedBy(2) })

	// 200 records across all partitions; together the members see all of them.
	msgs := make([]client.Message, 200)
	for i := range msgs {
		msgs[i] = client.Message{Value: msg(i)}
	}
	if _, err := cl.ProduceBatch(ctx, "orders", msgs); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "all 200 records to be consumed", func() bool { return col.count() == 200 })

	// One member leaves: the other takes over all partitions and keeps going.
	stopB()
	mu.Lock()
	for id := range latest {
		delete(latest, id)
	}
	mu.Unlock()
	waitFor(t, "the survivor to own all 4 partitions", func() bool { return ownedBy(1) })
	if _, err := cl.ProduceBatch(ctx, "orders", msgs); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the next 200 records to be consumed", func() bool { return col.count() == 400 })
	stopA()
}

func TestConsumerGroupResumesFromCommittedOffsets(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)
	if _, err := cl.CreateTopic(ctx, "jobs", 2); err != nil {
		t.Fatal(err)
	}
	msgs := make([]client.Message, 100)
	for i := range msgs {
		msgs[i] = client.Message{Value: msg(i)}
	}
	cl.ProduceBatch(ctx, "jobs", msgs)

	run := func(col *collector, until func() bool) {
		g := cl.NewGroupConsumer("workers", "jobs", col.handler)
		g.CommitInterval = 20 * time.Millisecond
		mctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- g.Run(mctx) }()
		waitFor(t, "records", until)
		cancel() // Run commits final positions before returning
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}

	first := newCollector()
	run(first, func() bool { return first.count() == 100 })

	cl.ProduceBatch(ctx, "jobs", msgs[:10]) // 10 new records

	// A fresh consumer in the same group resumes where the first stopped:
	// it sees only the 10 new records, nothing from the first 100.
	second := newCollector()
	run(second, func() bool { return second.count() >= 10 })
	time.Sleep(100 * time.Millisecond) // give any wrong re-delivery time to show up
	if n := second.count(); n != 10 {
		t.Fatalf("second consumer got %d records, want exactly the 10 new ones", n)
	}
}

func TestConsumerGroupHandlerErrorStopsRun(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)
	cl.CreateTopic(ctx, "t", 1)
	cl.Produce(ctx, "t", nil, msg(0))

	boom := errors.New("boom")
	g := cl.NewGroupConsumer("g", "t", func(context.Context, client.Record) error { return boom })
	if err := g.Run(ctx); !errors.Is(err, boom) {
		t.Fatalf("Run = %v, want handler error", err)
	}
}

// Network round-trip cost: one RPC per message vs. one stream for the batch.
func BenchmarkProduce(b *testing.B) {
	value := make([]byte, 256)

	b.Run("Unary", func(b *testing.B) {
		cl, br := setup(b, func(c *broker.Config) { c.Log.Segment.MaxStoreBytes = 0 })
		br.CreateTopic("bench", 1)
		ctx := context.Background()
		b.SetBytes(int64(len(value)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cl.Produce(ctx, "bench", nil, value); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Batch1000", func(b *testing.B) {
		cl, br := setup(b, func(c *broker.Config) { c.Log.Segment.MaxStoreBytes = 0 })
		br.CreateTopic("bench", 1)
		ctx := context.Background()
		batch := make([]client.Message, 1000)
		for i := range batch {
			batch[i] = client.Message{Value: value}
		}
		b.SetBytes(int64(len(value)))
		b.ResetTimer()
		for sent := 0; sent < b.N; sent += len(batch) {
			n := min(len(batch), b.N-sent)
			if _, err := cl.ProduceBatch(ctx, "bench", batch[:n]); err != nil {
				b.Fatal(err)
			}
		}
	})
}
