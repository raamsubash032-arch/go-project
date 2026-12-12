package raft

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// BenchmarkCommit measures end-to-end commit throughput of a 3-node cluster on
// the in-memory network: propose b.N entries as fast as the leader accepts
// them, then wait until the leader has committed the last one.
//
// "File" uses real FileStorage, so every append is fsynced on every node:
// the cost of durability, and the motivation for batching (group commit).
func BenchmarkCommit(b *testing.B) {
	for _, kind := range []string{"Memory", "File"} {
		b.Run(kind, func(b *testing.B) {
			nw := newNetwork()
			ids := []string{"n0", "n1", "n2"}
			nodes := map[string]*Node{}
			for _, id := range ids {
				var st Storage = &MemoryStorage{}
				if kind == "File" {
					fs, err := NewFileStorage(b.TempDir())
					if err != nil {
						b.Fatal(err)
					}
					defer fs.Close()
					st = fs
				}
				n, err := New(Config{
					ID: id, Peers: without(ids, id), Transport: &transport{nw: nw, from: id}, Storage: st,
					ElectionTimeoutMin: testElectionMin, ElectionTimeoutMax: testElectionMax,
					HeartbeatInterval: testHeartbeat,
				})
				if err != nil {
					b.Fatal(err)
				}
				nodes[id] = n
				nw.register(id, n)
				go func() { // drain applies so the applier never blocks
					for range n.Apply() {
					}
				}()
				n.Start()
				defer n.Stop()
			}

			var leader *Node
			for leader == nil {
				time.Sleep(10 * time.Millisecond)
				for _, n := range nodes {
					if n.State().Role == Leader {
						leader = n
					}
				}
			}

			data := make([]byte, 256)
			ctx := context.Background()
			b.SetBytes(int64(len(data)))
			b.ResetTimer()
			var last uint64
			for i := 0; i < b.N; i++ {
				idx, _, err := leader.Propose(ctx, data)
				if err != nil {
					b.Fatal(fmt.Errorf("propose %d: %w", i, err))
				}
				last = idx
			}
			for leader.State().CommitIndex < last {
				time.Sleep(100 * time.Microsecond)
			}
		})
	}
}
