# go-project (mq) — a distributed commit log in Go

[![CI](https://github.com/raamsubash032-arch/go-project/actions/workflows/ci.yml/badge.svg)](https://github.com/raamsubash032-arch/go-project/actions/workflows/ci.yml)

A Kafka-style distributed message queue built from scratch: segmented
append-only storage, partitioned topics, consumer groups, Raft replication,
and chaos-tested durability.

> Status: **Week 7a — 3-broker replicated cluster** ✅ (kill the leader mid-stream: no acknowledged write is lost)

## Quick start

```bash
make build                                              # -> bin/mq
./bin/mq serve --dir ./data                             # terminal 1: broker on :9092

./bin/mq topics create orders --partitions 4
./bin/mq produce --topic orders --key user-1 o1 o2 o3   # same key -> same partition, in order

./bin/mq consume --topic orders --group billing         # terminal 2 } run several: the
./bin/mq consume --topic orders --group billing         # terminal 3 } partitions are split
```

```
$ ./bin/mq consume --topic orders --group billing
mq: member-0b09… generation 1: partitions [0 1 2 3]
mq: member-0b09… generation 2: partitions [0 1]        <- a second member joined
mq: member-0b09… generation 3: partitions [0 1 2 3]    <- it crashed; session expired
p1/0	user-1	o1
```

### A 3-broker cluster

```bash
P=n1=localhost:9101,n2=localhost:9102,n3=localhost:9103
./bin/mq serve --id n1 --addr :9101 --dir ./data/n1 --peers $P   # terminal 1
./bin/mq serve --id n2 --addr :9102 --dir ./data/n2 --peers $P   # terminal 2
./bin/mq serve --id n3 --addr :9103 --dir ./data/n3 --peers $P   # terminal 3

A=localhost:9101,localhost:9102,localhost:9103                   # clients get every broker
./bin/mq produce --addr $A --topic orders --key a first second third
# kill -9 the leader (its log says "raft: new leader ... leader=nX"), then:
./bin/mq produce --addr $A --topic orders --key a fourth fifth   # a new leader takes over in < 1 s
./bin/mq consume --addr localhost:9102 --topic orders --partition 1   # any broker serves reads
```

What that looks like (recorded run; n3 was the leader):

```
partition 1 offset 0 … offset 2          <- first second third, via leader n3
--- kill -9 n3
partition 1 offset 3, offset 4           <- fourth fifth: the client found the new leader
n1: raft: new leader leader=n1 term=2
p1/0 a first … p1/4 a fifth              <- all five on the survivors; n3 catches up on restart
```

Flags go before the messages (`produce --topic t --key k msg1 msg2`): Go's flag
parser stops at the first non-flag argument.

Development:

```bash
make test     # all tests (1M-record, kill -9 crash, consumer-group and end-to-end gRPC tests)
make race     # tests under the race detector — run daily
make bench    # storage and network benchmarks
make proto    # regenerate gRPC code after editing api/v1/broker.proto
make stress   # run the Raft suite 160 times in parallel (8 × 20)
make stress-cluster   # run the 3-broker cluster suite 80 times (race detector)
```

## Architecture (so far)

```
 producers ──Produce(topic, key, value)──┐        ┌── consumer group "billing"
                                         ▼        │   member A: p0 p1
                         ┌───────────────────────┐│   member B: p2 p3
                         │ gRPC server           │◀┘  (heartbeats, fenced commits)
                         └──────────┬────────────┘
                         ┌──────────▼────────────┐
                         │ broker                │  topics · partitioner (FNV-1a)
                         │                       │  group coordinator · offsets
                         └──────────┬────────────┘
             topic "orders": [p0 log] [p1 log] [p2 log] [p3 log]   + __consumer_offsets log
```

API: [`api/v1/broker.proto`](api/v1/broker.proto).

- **Partitioning:** `hash(key) % partitions`; no key = round-robin. Same key →
  same partition → strict order for that key.
- **Consumer groups:** the broker assigns each partition to exactly one member
  (range strategy). Members heartbeat; a silent member is removed after the
  session timeout and its partitions move. Every rebalance bumps a
  *generation*, and commits from an old generation are rejected (fencing).
- **Delivery:** at-least-once. Committed offsets live in an internal log and
  survive restarts; records processed after the last commit may be redelivered.
- **Streaming:** consumers that catch up wait on `Log.WaitFor` (a channel
  broadcast on append; no polling).

### Cluster: the broker as a Raft state machine

```
            Produce ──▶ any broker ──"not the leader: try n1"──▶ client retries on n1
                                                                     │
  n1 (leader)  picks partition + timestamp, Propose(command) ◀───────┘
     │ raft log [.. 41 42 43]  ──AppendEntries (gRPC)──▶  n2, n3 raft logs
     │ committed once on a majority (fsynced) ──▶ every node applies, in order:
     ▼
  n1 broker   n2 broker   n3 broker      identical partitions, offsets, records
     ▲            ▲            ▲
     └── consumers read from any broker (followers may lag by a few ms)
```

- **One Raft group for the whole broker.** Every write (create topic, produce,
  commit offset) is a command in the Raft log; every broker applies committed
  commands to its own copy. Applying is deterministic: the leader decides the
  partition (round-robin state lives only on the leader) and the timestamp
  before proposing.
- **The Raft log is the write-ahead log.** A produce is acknowledged once a
  majority has fsynced it, so partition logs don't fsync. On restart Raft
  replays from index 1; each stored record carries the Raft index that wrote
  it, so entries already applied are skipped (replay is idempotent).
- **Routing.** Writes and group calls on a follower fail with `Unavailable`
  plus the leader's address in a gRPC trailer; the client follows it, or
  tries the next broker with backoff during an election. Produce retries make
  delivery **at-least-once** in a cluster (a crash between commit and reply
  means the retry writes again; see the roadmap for idempotent producers).
- **Consumer groups** are coordinated by the leader, in memory. After a
  failover members get "unknown member" from the new leader and rejoin;
  committed offsets are replicated, so they resume where they left off.
- `mq serve` without `--peers` is still a single, unreplicated broker.

Tests (`internal/cluster`) run 3 brokers in-process over real gRPC and kill
them abruptly: replication, follower redirects, leader killed during a produce
loop (every acknowledged write must be at its exact partition and offset on
every replica), all brokers restarted (no duplicates from replay), and a
consumer group surviving the loss of its coordinator. The suite passed 80
consecutive runs under the race detector.

### Raft (election + log replication)

```
         timeout, no heartbeat                 majority of votes
 Follower ─────────────────────▶ Candidate ─────────────────────▶ Leader
    ▲  ▲                            │  │                            │
    │  └─── sees higher term ───────┘  └─ timeout: new term, retry  │
    └───────────── sees higher term / loses quorum (CheckQuorum) ───┘
```

```
 client ── Propose(data) ──▶ leader log  [1 2 3 4 5]──AppendEntries──▶ follower logs
                                          committed ▲ once on a majority
 every node ◀── Apply() channel: 1, 2, 3 ... same entries, same order
```

One goroutine per node owns all Raft state (an event loop): RPCs, timers and
replies arrive over channels, so the algorithm reads like the paper with no
locks. Term, vote and log entries are fsynced before any reply. Followers
reject entries that don't match the leader's log and truncate real conflicts;
the leader backs up a whole term at a time using conflict hints. Entries are
committed only by counting replicas of current-term entries (§5.4.2), with a
no-op appended by every new leader.

Tests run clusters of 1–7 nodes on a fake network that drops, delays and
partitions messages, plus a chaos test (random crashes, restarts, partitions
and loss while clients propose). Two checkers run on every test:
**Election Safety** (at most one leader per term) and **State Machine Safety**
(no two nodes ever apply different data at the same index). The 24-test suite
passed 160 consecutive runs under parallel CPU load.

### Storage engine

```
           Append(record)                    Read(offset)
                │                                 │
                ▼                                 ▼
        ┌───────────────┐   offset - base   ┌───────────┐
        │    segment    │ ────────────────▶ │   index   │  mmapped, fixed 12-byte entries
        │ base..next    │                   │ off → pos │  O(1) lookup: entry i at i*12
        └───────┬───────┘                   └─────┬─────┘
                │ append                          │ pos
                ▼                                 ▼
        ┌──────────────────────────────────────────────┐
        │ store: [len][crc][data][len][crc][data]...   │
        └──────────────────────────────────────────────┘
```

A partition is a `Log`: a list of segments. Appends go to the newest
(active) segment; when it fills, the log rolls to a new one. Reads
binary-search segments by base offset. Retention deletes the oldest.

```
 [ 0..999 ] [ 1000..1999 ] [ 2000..(active) ]   ← Append
   oldest ── deleted first by ApplyRetention
```

**Crash recovery.** The store is the source of truth; the index is a
cache. On open, each segment drops index entries that point at missing or
corrupt data, re-indexes records the index missed, and truncates a torn
tail. Tested with a real `SIGKILL` mid-write (`crash_test.go`).

| File | What it does |
|---|---|
| `api/v1/broker.proto` | gRPC API definition (generated Go code alongside) |
| `internal/broker/broker.go` | Topics on disk, produce/read, auto-create, background retention |
| `internal/broker/topic.go` | Partitions and the key partitioner |
| `internal/broker/group.go` | Consumer-group coordinator: join, heartbeat, expiry, range assignment, fencing |
| `internal/broker/offsets.go` | Committed offsets, stored in an internal commit log |
| `internal/broker/record.go` | Record encoding: version, timestamp, key, value |
| `internal/server/server.go` | gRPC service over a `Backend`; errors → gRPC status codes, leader redirects |
| `internal/server/backend.go` | `Backend` interface: a standalone broker or a cluster node |
| `internal/cluster/node.go` | Cluster node: proposes writes through Raft, applies committed commands to the broker |
| `internal/cluster/command.go` | Replicated commands: create topic, produce, commit offset |
| `internal/cluster/transport.go` | Raft RPCs over gRPC (`raftpb/raft.proto`) |
| `internal/cluster/cluster_test.go` | 3 in-process brokers: failover, redirects, replay, consumer groups |
| `client/client.go` | Go client: topics, `Produce`, `ProduceBatch`, `Consume`, `Subscribe` |
| `client/cluster.go` | Leader tracking, redirects, retries and read failover across brokers |
| `client/group.go` | `GroupConsumer`: heartbeats, rebalances, periodic commits |
| `cmd/mq/main.go` | `mq serve / topics / produce / consume`; health checks, graceful shutdown |
| `internal/raft/node.go` | Raft node: event loop, elections, log replication, commit, CheckQuorum |
| `internal/raft/types.go` | Entries, RPC messages, `Propose` / `Apply` API |
| `internal/raft/storage.go` | Durable term, vote and log (checksummed log file, torn-tail repair) |
| `internal/raft/network_test.go` | Fake network + Election Safety and State Machine Safety checkers |
| `internal/raft/replication_test.go` | Replication tests, including a chaos test |
| `internal/log/store.go` | Append-only file of checksummed (CRC32-C) records, buffered writes |
| `internal/log/index.go` | Memory-mapped offset → position index |
| `internal/log/segment.go` | Store + index; offsets; crash recovery |
| `internal/log/log.go` | Multi-segment log: rolling, lookup, retention, fsync policy |
| `internal/log/config.go` | Segment limits, retention, `SyncEvery` |

## Benchmarks

Record real numbers from `make bench` here (machine, Go version, message size).

| Date | Change | Throughput | ns/op |
|---|---|---|---|
| 2026-12-12 | Week 1 baseline, segment only (no fsync) | ~5.1M appends/s (1.31 GB/s) | 195 |
| 2026-12-12 | Week 2, `Log` + CRC, `SyncEvery=0` | ~3.9M appends/s (990 MB/s) | 259 |
| 2026-12-12 | Week 2, `Log` + CRC, `SyncEvery=100` | ~26k appends/s | 38,114 |
| 2026-12-12 | Week 2, `Log` + CRC, `SyncEvery=1` | ~270 appends/s | 3,682,582 |

| 2026-12-12 | Week 3, gRPC unary `Produce` over localhost | ~29k msgs/s | 34,582 |
| 2026-12-12 | Week 3, gRPC `ProduceStream`, batches of 1000 | ~750k msgs/s (193 MB/s) | 1,327 |
| 2026-12-12 | Week 4, unary via broker (topic + key encoding) | ~28k msgs/s | 35,508 |
| 2026-12-12 | Week 4, batches of 1000 via broker | ~650k msgs/s (167 MB/s) | 1,532 |
| 2026-12-12 | Week 6, Raft 3-node commit, in-memory storage | ~390k commits/s | 2,545 |
| 2026-12-12 | Week 6, Raft 3-node commit, fsynced log files | ~157 commits/s | 6,382,721 |
| 2026-12-13 | Week 7a, 3-broker cluster over gRPC, 1 producer (100 B) | ~95 msgs/s | 10,497,007 |
| 2026-12-13 | Week 7a, 3-broker cluster over gRPC, 16 producers | ~141 msgs/s | 7,095,385 |

All: 256 B messages, Apple M5, Go 1.27.5, macOS (`fsync` = `F_FULLFSYNC`).
Takeaway: durability costs ~14,000× per record when every write is synced.
Group commit (week 7b) is how we get that back; the Raft and cluster numbers
show the same story: every proposal waits for its own fsync on the leader, so
16 concurrent producers barely beat one. Over the network, streaming
a batch is ~26× faster than one RPC per message: the round trip dominates.

## Roadmap

- [x] **Week 1** — store, index, segment, tests, baseline benchmark
- [x] **Week 2** — `Log` type (segment rolling, retention), CRC checksums, crash recovery, batched fsync, kill -9 test
- [x] **Week 3** — gRPC API, client library, CLI, streaming consume, end-to-end tests
- [x] **Week 4** — topics, partitions, keys, consumer groups, committed offsets, background retention
- [x] **Week 5** — Raft leader election, persistence, CheckQuorum, fault-injection tests
- [x] **Week 6** — Raft log replication, durable log, fast backup, chaos test
- [x] **Week 7a** — Raft over gRPC, broker as a replicated state machine, leader redirects, client failover
- [ ] **Week 7b** — group commit, acks modes, Docker Compose cluster, idempotent producer
- [ ] **Week 8** — chaos testing harness
- [ ] **Week 9** — profiling, metrics, Kafka comparison
- [ ] **Week 10** — Docker/Kubernetes, demo video, write-up

## Week 7b next steps

1. Group commit: batch concurrent proposals (and `ProduceStream` messages) into
   one Raft entry, so one fsync covers many records. Target: 100× the ~141 msgs/s.
2. `acks` modes: `acks=1` (leader's write) vs `acks=all` (majority commit, today).
3. Idempotent producer: producer ID + sequence numbers, deduplicated in apply,
   turning cluster produce from at-least-once into exactly-once.
4. Docker Compose with 3 brokers (`--advertise-addr` so leader hints work
   across the container network) and a scripted kill-the-leader demo.
5. Raft snapshots, so the Raft log doesn't grow forever.

## Platform

The index uses `syscall.Mmap`, so this builds on macOS and Linux only.
