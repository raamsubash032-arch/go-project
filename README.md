# go-project (mq) — a distributed commit log in Go

[![CI](https://github.com/raamsubash032-arch/go-project/actions/workflows/ci.yml/badge.svg)](https://github.com/raamsubash032-arch/go-project/actions/workflows/ci.yml)

A Kafka-style distributed message queue built from scratch: segmented
append-only storage, partitioned topics, consumer groups, Raft replication,
and chaos-tested durability.

> Status: **Week 3 — gRPC server, client library and CLI** ✅

## Quick start

```bash
make build                                   # -> bin/mq
./bin/mq serve --dir ./data                  # terminal 1: start the server on :9092
./bin/mq consume --from 0 --follow           # terminal 2: stream records live
./bin/mq produce hello world                 # terminal 3: send records
```

```
$ ./bin/mq produce hello world        $ ./bin/mq consume --from 0 --follow
offset 0                              0	hello
offset 1                              1	world
```

Development:

```bash
make test     # all tests (includes 1M-record, kill -9 crash and end-to-end gRPC tests)
make race     # tests under the race detector — run daily
make bench    # storage and network benchmarks
make proto    # regenerate gRPC code after editing api/v1/log.proto
```

## Architecture (so far)

```
 mq produce / client.Produce ─┐                       ┌─ mq consume --follow
                              ▼        gRPC           │  client.Subscribe
                     ┌─────────────────────────────────┴──┐
                     │ server: Produce · Consume ·        │
                     │ ProduceStream · ConsumeStream      │
                     └─────────────────┬──────────────────┘
                                       ▼
                         log.Log (segments, recovery)
```

API: [`api/v1/log.proto`](api/v1/log.proto). Streaming consumers that catch up
wait on `Log.WaitFor` (a channel broadcast on append; no polling).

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
| `api/v1/log.proto` | gRPC API definition (generated Go code alongside) |
| `internal/server/server.go` | gRPC service over `log.Log`; storage errors → gRPC status codes |
| `client/client.go` | Go client: `Produce`, `ProduceBatch`, `Consume`, `Subscribe` |
| `cmd/mq/main.go` | `mq serve`, `mq produce`, `mq consume`; health checks, reflection, graceful shutdown |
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

All: 256 B messages, Apple M5, Go 1.27.5, macOS (`fsync` = `F_FULLFSYNC`).
Takeaway: durability costs ~14,000× per record when every write is synced.
Group commit (week 7) is how we get that back. Over the network, streaming
a batch is ~26× faster than one RPC per message: the round trip dominates.

## Roadmap

- [x] **Week 1** — store, index, segment, tests, baseline benchmark
- [x] **Week 2** — `Log` type (segment rolling, retention), CRC checksums, crash recovery, batched fsync, kill -9 test
- [x] **Week 3** — gRPC API, client library, CLI, streaming consume, end-to-end tests
- [ ] **Week 4** — topics, partitions, consumer groups
- [ ] **Week 5** — Raft leader election
- [ ] **Week 6** — Raft log replication
- [ ] **Week 7** — multi-node cluster, acks, idempotent producer
- [ ] **Week 8** — chaos testing harness
- [ ] **Week 9** — profiling, metrics, Kafka comparison
- [ ] **Week 10** — Docker/Kubernetes, demo video, write-up

## Week 4 starting points

1. Topics: a `Topic` holds N partitions, each its own `log.Log` in `data/<topic>/<partition>/`.
2. Partitioner: hash(key) % N (FNV-1a or murmur2), round-robin when there's no key.
   Add `bytes key` and `string topic` / `uint32 partition` fields to the proto (new field numbers!).
3. Consumer groups: members join a group, partitions are split among them,
   and a member leaving triggers a rebalance.
4. Committed offsets: store each group's position per partition (itself a small log).
5. Background retention goroutine per partition.

## Platform

The index uses `syscall.Mmap`, so this builds on macOS and Linux only.
