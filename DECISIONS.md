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
