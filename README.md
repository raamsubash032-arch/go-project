# go-project (mq) — a distributed commit log in Go

[![CI](https://github.com/raamsubash032-arch/go-project/actions/workflows/ci.yml/badge.svg)](https://github.com/raamsubash032-arch/go-project/actions/workflows/ci.yml)

A Kafka-style distributed message queue built from scratch: segmented
append-only storage, partitioned topics, consumer groups, Raft replication,
and chaos-tested durability.

> Status: **Week 2 — durable multi-segment log** ✅

## Quick start

```bash
make test     # all tests (includes 1M-record and kill -9 crash tests)
make race     # tests under the race detector — run daily
make bench    # write-throughput benchmark
```

## Architecture (so far)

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

All: 256 B messages, Apple M5, Go 1.27.5, macOS (`fsync` = `F_FULLFSYNC`).
Takeaway: durability costs ~14,000× per record when every write is synced.
Group commit (week 7) is how we get that back.

## Roadmap

- [x] **Week 1** — store, index, segment, tests, baseline benchmark
- [x] **Week 2** — `Log` type (segment rolling, retention), CRC checksums, crash recovery, batched fsync, kill -9 test
- [ ] **Week 3** — gRPC API, client library, CLI
- [ ] **Week 4** — topics, partitions, consumer groups
- [ ] **Week 5** — Raft leader election
- [ ] **Week 6** — Raft log replication
- [ ] **Week 7** — multi-node cluster, acks, idempotent producer
- [ ] **Week 8** — chaos testing harness
- [ ] **Week 9** — profiling, metrics, Kafka comparison
- [ ] **Week 10** — Docker/Kubernetes, demo video, write-up

## Week 3 starting points

1. Define the API in `api/v1/log.proto`: `Produce`, `Consume`, `ConsumeStream`.
2. Generate Go code with `protoc` + `protoc-gen-go` + `protoc-gen-go-grpc`.
3. `internal/server`: a gRPC server wrapping `log.Log`; map `ErrOffsetOutOfRange`
   to the gRPC `OutOfRange` status code.
4. `ConsumeStream`: when the consumer catches up, wait for new records instead of erroring.
5. `cmd/mq`: a CLI (`mq produce`, `mq consume`) and a tiny client library.

## Platform

The index uses `syscall.Mmap`, so this builds on macOS and Linux only.
