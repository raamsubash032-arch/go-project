package cluster_test

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	mqv1 "github.com/raamsubash032-arch/go-project/api/v1"
	"github.com/raamsubash032-arch/go-project/client"
	"github.com/raamsubash032-arch/go-project/internal/broker"
	"github.com/raamsubash032-arch/go-project/internal/cluster"
	"github.com/raamsubash032-arch/go-project/internal/server"
)

// testCluster runs n brokers in-process, talking real gRPC over localhost.
// Each node keeps its address and data directory across restarts.
type testCluster struct {
	t     testing.TB
	ids   []string
	peers map[string]string // id -> addr
	dirs  map[string]string

	mu    sync.Mutex
	nodes map[string]*cluster.Node
	srvs  map[string]*grpc.Server
}

func newCluster(t testing.TB, n int) *testCluster {
	t.Helper()
	c := &testCluster{
		t: t, peers: map[string]string{}, dirs: map[string]string{},
		nodes: map[string]*cluster.Node{}, srvs: map[string]*grpc.Server{},
	}
	root := t.TempDir()
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("n%d", i)
		// Reserve a free port, then release it for the node to bind.
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.peers[id] = l.Addr().String()
		l.Close()
		c.ids = append(c.ids, id)
		c.dirs[id] = filepath.Join(root, id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func (c *testCluster) start(id string) {
	c.t.Helper()
	n, err := cluster.Open(cluster.Config{
		ID: id, Peers: c.peers, Dir: c.dirs[id],
		Broker: broker.Config{AutoCreateTopics: true, DefaultPartitions: 3, SessionTimeout: 2 * time.Second},
		// Fast elections keep the tests quick; localhost is fast enough.
		ElectionTimeoutMin: 150 * time.Millisecond,
		HeartbeatInterval:  30 * time.Millisecond,
		Logger:             slog.New(slog.DiscardHandler),
	})
	if err != nil {
		c.t.Fatalf("open %s: %v", id, err)
	}
	var lis net.Listener
	for range 50 { // the old listener's port may take a moment to free up
		if lis, err = net.Listen("tcp", c.peers[id]); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		c.t.Fatalf("listen %s: %v", id, err)
	}
	gs := server.NewGRPCServer(n, cluster.ServerOptions()...)
	n.Register(gs)
	go gs.Serve(lis)
	c.mu.Lock()
	c.nodes[id], c.srvs[id] = n, gs
	c.mu.Unlock()
}

// stop kills a node abruptly (no graceful drain), like a crash of the process.
func (c *testCluster) stop(id string) {
	c.mu.Lock()
	n, gs := c.nodes[id], c.srvs[id]
	delete(c.nodes, id)
	delete(c.srvs, id)
	c.mu.Unlock()
	if n == nil {
		return
	}
	gs.Stop()
	n.Close()
}

func (c *testCluster) node(id string) *cluster.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *testCluster) running() []*cluster.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*cluster.Node
	for _, id := range c.ids {
		if n := c.nodes[id]; n != nil {
			out = append(out, n)
		}
	}
	return out
}

// leader waits until exactly one running node is leader and returns it.
func (c *testCluster) leader() *cluster.Node {
	c.t.Helper()
	var leader *cluster.Node
	eventually(c.t, 5*time.Second, "a leader to be elected", func() bool {
		leader = nil
		for _, n := range c.running() {
			if n.IsLeader() {
				if leader != nil {
					return false // two leaders (different terms) for a moment
				}
				leader = n
			}
		}
		return leader != nil
	})
	return leader
}

func (c *testCluster) addrs() string {
	var out []string
	for _, id := range c.ids {
		out = append(out, c.peers[id])
	}
	return strings.Join(out, ",")
}

func (c *testCluster) client() *client.Client {
	c.t.Helper()
	cl, err := client.New(c.addrs())
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { cl.Close() })
	return cl
}

func eventually(t testing.TB, timeout time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// partitionRecords returns all records of every partition of topic on n.
func partitionRecords(t testing.TB, n *cluster.Node, topic string) [][]broker.Record {
	t.Helper()
	tp, err := n.Broker().Topic(topic)
	if err != nil {
		return nil
	}
	out := make([][]broker.Record, tp.NumPartitions())
	for p := range out {
		l, _ := tp.Partition(uint32(p))
		for off := l.LowestOffset(); off < l.NextOffset(); off++ {
			r, err := n.Broker().Read(topic, uint32(p), off)
			if err != nil {
				t.Fatalf("%s: read %s/%d@%d: %v", n.ID(), topic, p, off, err)
			}
			out[p] = append(out[p], r)
		}
	}
	return out
}

// identical waits until every running node holds exactly the same records
// for topic (same partitions, offsets, keys, values, timestamps).
func (c *testCluster) identical(topic string, wantTotal int) {
	c.t.Helper()
	eventually(c.t, 10*time.Second, "replicas to converge", func() bool {
		nodes := c.running()
		ref := partitionRecords(c.t, nodes[0], topic)
		total := 0
		for _, p := range ref {
			total += len(p)
		}
		if total < wantTotal {
			return false
		}
		for _, n := range nodes[1:] {
			if !sameRecords(ref, partitionRecords(c.t, n, topic)) {
				return false
			}
		}
		return true
	})
}

func sameRecords(a, b [][]broker.Record) bool {
	if len(a) != len(b) {
		return false
	}
	for p := range a {
		if len(a[p]) != len(b[p]) {
			return false
		}
		for i := range a[p] {
			x, y := a[p][i], b[p][i]
			if string(x.Key) != string(y.Key) || string(x.Value) != string(y.Value) ||
				!x.Timestamp.Equal(y.Timestamp) || x.RaftIndex != y.RaftIndex {
				return false
			}
		}
	}
	return true
}

func countRecords(parts [][]broker.Record) int {
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	return n
}

// ---------------------------------------------------------------------------

func TestReplication(t *testing.T) {
	c := newCluster(t, 3)
	c.leader()
	cl := c.client()
	ctx := context.Background()

	if _, err := cl.CreateTopic(ctx, "orders", 3); err != nil {
		t.Fatal(err)
	}
	for i := range 60 {
		var key []byte // a mix of keyed and round-robin records
		if i%2 == 0 {
			key = fmt.Appendf(nil, "user-%d", i%7)
		}
		if _, err := cl.Produce(ctx, "orders", key, fmt.Appendf(nil, "msg-%d", i)); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}
	msgs := make([]client.Message, 100)
	for i := range msgs {
		msgs[i] = client.Message{Value: fmt.Appendf(nil, "batch-%d", i)}
	}
	if _, err := cl.ProduceBatch(ctx, "orders", msgs); err != nil {
		t.Fatal(err)
	}
	c.identical("orders", 160)

	// Every node serves reads, and they agree.
	for _, id := range c.ids {
		one, err := client.New(c.peers[id])
		if err != nil {
			t.Fatal(err)
		}
		r, err := one.Consume(ctx, "orders", 0, 0)
		one.Close()
		if err != nil {
			t.Fatalf("consume from %s: %v", id, err)
		}
		if r.Offset != 0 || len(r.Value) == 0 {
			t.Fatalf("%s: bad record %+v", id, r)
		}
	}
}

func TestFollowerRedirect(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()
	var follower string
	for _, id := range c.ids {
		if id != leader.ID() {
			follower = id
			break
		}
	}
	ctx := context.Background()

	// A raw write to a follower: Unavailable, with the leader's address.
	conn, err := grpc.NewClient(c.peers[follower], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var trailer metadata.MD
	_, err = mqv1.NewBrokerClient(conn).Produce(ctx, &mqv1.ProduceRequest{Topic: "t", Value: []byte("x")}, grpc.Trailer(&trailer))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("produce on follower: got %v, want Unavailable", err)
	}
	if got := trailer.Get(server.LeaderAddrKey); len(got) != 1 || got[0] != c.peers[leader.ID()] {
		t.Fatalf("leader hint = %v, want %s", got, c.peers[leader.ID()])
	}

	// A client that only knows the follower follows the hint.
	cl, err := client.New(c.peers[follower])
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	pos, err := cl.Produce(ctx, "t", []byte("k"), []byte("v"))
	if err != nil {
		t.Fatalf("produce via follower: %v", err)
	}
	c.identical("t", 1)
	r, err := c.node(follower).Read("t", pos.Partition, pos.Offset)
	if err != nil || string(r.Value) != "v" {
		t.Fatalf("follower read: %+v, %v", r, err)
	}
}

// TestLeaderFailover kills the leader in the middle of a stream of produces.
// Every write that was acknowledged must survive, at exactly the partition
// and offset it was acknowledged with, on every replica; the killed node
// must catch up when it comes back.
func TestLeaderFailover(t *testing.T) {
	c := newCluster(t, 3)
	c.leader()
	cl := c.client()
	ctx := context.Background()
	if _, err := cl.CreateTopic(ctx, "events", 3); err != nil {
		t.Fatal(err)
	}

	type ack struct {
		pos   client.Position
		value string
	}
	var (
		mu    sync.Mutex
		acked []ack
	)
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			v := fmt.Sprintf("e-%d", i)
			pos, err := cl.Produce(ctx, "events", fmt.Appendf(nil, "k%d", i%5), []byte(v))
			if err != nil {
				done <- fmt.Errorf("produce %s: %w", v, err)
				return
			}
			mu.Lock()
			acked = append(acked, ack{pos, v})
			mu.Unlock()
		}
	}()
	numAcked := func() int { mu.Lock(); defer mu.Unlock(); return len(acked) }

	eventually(t, 10*time.Second, "50 writes", func() bool { return numAcked() >= 50 })
	old := c.leader()
	c.stop(old.ID())
	t.Logf("killed leader %s after %d writes", old.ID(), numAcked())

	before := numAcked()
	eventually(t, 10*time.Second, "writes to resume on a new leader", func() bool { return numAcked() >= before+50 })
	t.Logf("new leader %s; %d writes", c.leader().ID(), numAcked())

	c.start(old.ID())
	eventually(t, 10*time.Second, "more writes after restart", func() bool { return numAcked() >= before+100 })
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	c.identical("events", len(acked))
	for _, n := range c.running() {
		parts := partitionRecords(t, n, "events")
		for _, a := range acked {
			recs := parts[a.pos.Partition]
			if a.pos.Offset >= uint64(len(recs)) || string(recs[a.pos.Offset].Value) != a.value {
				t.Fatalf("%s: acknowledged %s at %d@%d is missing", n.ID(), a.value, a.pos.Partition, a.pos.Offset)
			}
		}
	}
	// Retries can duplicate a write (at-least-once), never lose one.
	t.Logf("%d acknowledged, %d stored", len(acked), countRecords(partitionRecords(t, c.running()[0], "events")))
}

// TestRestartAll restarts every node: Raft replays its whole log, and the
// brokers must skip what they already applied (no duplicates).
func TestRestartAll(t *testing.T) {
	c := newCluster(t, 3)
	c.leader()
	cl := c.client()
	ctx := context.Background()
	for i := range 30 {
		if _, err := cl.Produce(ctx, "replay", nil, fmt.Appendf(nil, "r%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	c.identical("replay", 30)
	before := partitionRecords(t, c.running()[0], "replay")

	for _, id := range c.ids {
		c.stop(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	c.leader()
	// One more write: once it is applied everywhere, replay is finished.
	if _, err := cl.Produce(ctx, "replay", nil, []byte("after")); err != nil {
		t.Fatal(err)
	}
	c.identical("replay", 31)
	after := partitionRecords(t, c.running()[0], "replay")
	if got := countRecords(after); got != 31 {
		t.Fatalf("after restart: %d records, want 31 (replay duplicated entries)", got)
	}
	for p := range before {
		if !sameRecords([][]broker.Record{before[p]}, [][]broker.Record{after[p][:len(before[p])]}) {
			t.Fatalf("partition %d changed across restart", p)
		}
	}
}

// TestGroupFailover: a consumer group keeps going when the leader (its
// coordinator) dies, and committed offsets survive on the new leader.
func TestGroupFailover(t *testing.T) {
	c := newCluster(t, 3)
	c.leader()
	cl := c.client()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := cl.CreateTopic(ctx, "jobs", 3); err != nil {
		t.Fatal(err)
	}
	produce := func(from, to int) {
		msgs := make([]client.Message, 0, to-from)
		for i := from; i < to; i++ {
			msgs = append(msgs, client.Message{Key: fmt.Appendf(nil, "%d", i), Value: fmt.Appendf(nil, "j%d", i)})
		}
		if _, err := cl.ProduceBatch(ctx, "jobs", msgs); err != nil {
			t.Fatal(err)
		}
	}

	var mu sync.Mutex
	seen := map[string]bool{}
	g := cl.NewGroupConsumer("workers", "jobs", func(_ context.Context, r client.Record) error {
		mu.Lock()
		seen[string(r.Value)] = true
		mu.Unlock()
		return nil
	})
	runCtx, stopGroup := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- g.Run(runCtx) }()
	numSeen := func() int {
		select {
		case err := <-runDone:
			t.Fatalf("group consumer stopped early: %v", err)
		default:
		}
		mu.Lock()
		defer mu.Unlock()
		return len(seen)
	}

	produce(0, 50)
	eventually(t, 10*time.Second, "first 50 consumed", func() bool { return numSeen() == 50 })

	c.stop(c.leader().ID())
	produce(50, 100)
	eventually(t, 15*time.Second, "all 100 consumed after failover", func() bool { return numSeen() == 100 })

	stopGroup()
	if err := <-runDone; err != nil {
		t.Fatalf("group consumer: %v", err)
	}
}

// BenchmarkClusterProduce: replicated, durable writes (majority fsynced to
// the Raft log) from 1 and 16 concurrent producers.
func BenchmarkClusterProduce(b *testing.B) {
	for _, producers := range []int{1, 16} {
		b.Run(fmt.Sprintf("producers=%d", producers), func(b *testing.B) {
			c := newCluster(b, 3)
			c.leader()
			cl := c.client()
			ctx := context.Background()
			if _, err := cl.CreateTopic(ctx, "bench", 3); err != nil {
				b.Fatal(err)
			}
			value := make([]byte, 100)
			b.SetBytes(int64(len(value)))
			var next atomic.Int64
			var wg sync.WaitGroup
			b.ResetTimer()
			for range producers {
				wg.Go(func() {
					for next.Add(1) <= int64(b.N) {
						if _, err := cl.Produce(ctx, "bench", nil, value); err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
		})
	}
}
