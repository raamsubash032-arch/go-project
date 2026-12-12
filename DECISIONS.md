# Design decisions

Write down *why* for every non-obvious choice. This file is your interview prep.

## Week 1

### Length-prefixed records in the store
Records are `[8-byte length][data]`. Alternatives: delimiters (need escaping),
fixed-size records (waste space). Length prefix = simple, binary-safe, O(1) skip.

### Separate index file instead of scanning the store
Without an index, `Read(offset)` would scan from the start: O(n). Fixed-width
12-byte entries give O(1) lookup: entry i lives at byte i*12.

### Relative offsets (uint32) in the index
Storing `offset - baseOffset` as 4 bytes instead of 8 saves 25% of index space.
Cost: a segment can hold at most 2^32 records — far beyond any sane segment size.

### Memory-mapped index
Reads/writes become slice operations; the OS handles paging. Cost: mmap needs a
fixed size, so the file is pre-allocated and truncated on Close — which creates
the crash-recovery problem solved in week 2.

### Buffered store writes
`bufio.Writer` batches small appends into fewer syscalls. Cost: unflushed data
is lost on crash. Week 2 makes durability configurable (batched fsync).

### Write the store before the index
If we crash between the two writes, the store has an unreferenced record
(harmless garbage) rather than the index pointing at missing data.

### Big-endian on disk
Conventional network byte order. Must never change once data exists.

## Week 2

### CRC32-C checksum on every record
Detects torn writes and bit rot. Castagnoli polynomial: stronger than IEEE CRC32
and hardware-accelerated (same choice as Kafka). Cost: 4 bytes/record. Week 2 as a
whole (CRC + Log layer) went from 195 to 259 ns/op; profile in week 9 to split it.

### Check the length before allocating
A garbage length field could ask for 2^63 bytes and crash the process with an
out-of-memory panic. A record can't be longer than what's left of the file.

### The store is the source of truth; the index is a cache
Recovery trusts only intact, checksummed store records. The index can be
repaired or rebuilt from scratch (`TestSegmentRebuildsMissingIndex`). That's
why `Sync` only fsyncs the store: syncing the index too would cost a second
disk flush per write for data we can rebuild.

### Recovery scans the index instead of trusting the file length
After a crash the index file is still padded to MaxIndexBytes. Entry e is
"plausible" if its relative offset is e and positions increase; zero padding
fails that test immediately. Dropped entries are zeroed so stale ones can't
come back after a second crash.

### Torn tail is truncated, not skipped
The first bad record in the active segment marks where the crash happened.
Everything after it is cut off. Trade-off: a corrupt record *in the middle*
(real disk damage) would also cut off what follows on recovery — Kafka does
the same on unclean recovery. Reads of a corrupt record return ErrCorruptRecord.

### Sync the old segment when rolling
Guarantees only the active segment can ever have a torn tail, so recovery
work after a crash stays small and bounded.

### SyncEvery: configurable durability
Measured on Apple M5: no fsync ≈ 3.9M appends/s, every 100 ≈ 26k/s, every
record ≈ 270/s (macOS F_FULLFSYNC ≈ 3.7 ms). The fix for "safe but slow" is
**group commit**: many concurrent producers share one fsync. That comes with
the network layer and replication (weeks 3–7).

### Retention by segment, never the active one
Deleting whole files is O(1) and needs no compaction. Age is the segment's
modification time = the time of its newest record, so a segment expires only
when *all* its records are older than MaxAge. `now` is a parameter so tests
can control time.

## Week 3

### gRPC + Protobuf instead of a hand-rolled TCP protocol
Gets streaming, deadlines, cancellation, status codes, HTTP/2 multiplexing and
generated clients for free. Cost: ~35 µs per unary call on localhost and some
allocation overhead. Kafka uses a custom binary protocol for the last bit of
speed; a custom protocol is a possible week 9 experiment, not a starting point.

### Streaming consume waits instead of polling
`Log.WaitFor` blocks on a channel that the next Append closes (a broadcast).
The channel is created only when someone is waiting, so appends cost nothing
extra when there are no streaming consumers. Polling would either add latency
(long interval) or burn CPU (short interval).

### Storage errors become gRPC status codes
OutOfRange = "not written yet or deleted by retention", DataLoss = corrupt
record, Unavailable = shutting down. Clients branch on codes, never on error
strings. The client library wraps the status (errors.Join) so callers can use
both `errors.Is(err, client.ErrOffsetOutOfRange)` and `status.Code(err)`.

### ProduceStream for throughput
One RPC per message spends most of its time on the network round trip
(~29k msgs/s). A bidirectional stream pipelines requests: ~750k msgs/s, 26×
faster, responses still in order. The client sends and receives in separate
goroutines so large batches can't deadlock on full network buffers.

### Graceful shutdown with a deadline
GracefulStop waits for in-flight RPCs, but a streaming consumer never ends on
its own, so after 5 s the server force-stops. Then Log.Close flushes buffered
writes. Closing the log also wakes blocked WaitFor calls (ErrClosed).

### Health checks and reflection from day one
The standard gRPC health service is what Kubernetes probes use (week 10);
reflection lets `grpcurl` explore the API without the .proto file.

### Value-only records for now
Keys, topics and partitions arrive in week 4 as *new* proto fields. Protobuf
lets us add fields without breaking old clients, as long as field numbers
are never reused.
