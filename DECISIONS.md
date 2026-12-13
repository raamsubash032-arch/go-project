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

## Week 4

### Partition by FNV-1a hash of the key
Same key → same partition → per-key ordering, which is what applications
actually need (all events of one order, user, device). No key → round-robin
for even load. Consequence: the partition count can't change without
remapping keys, so (like Kafka) adding partitions isn't supported.

### Record format with a version byte
`[version][timestamp ms][uvarint key length][key][value]`. The version byte
lets the format evolve (headers, compression) without breaking old data.
The value needs no length: the log already frames each record.

### Topic metadata written last, atomically
Partition logs are created first, then `topic.json` is written via temp file
+ fsync + rename + directory fsync. A crash mid-creation leaves a directory
without metadata, which startup ignores. Readers never see half a file.

### Consumer groups: server-side range assignment
Members sorted by ID, partitions split into contiguous ranges. Deterministic
and simple to reason about. Kafka moved to client-side, "sticky" and
cooperative assignment to reduce partition movement; that's a later upgrade.

### Generations + fencing for safe rebalances
Every membership change bumps the generation. A commit must carry the current
generation and name a partition the member owns, checked under the same lock
as the write. This stops a paused or partitioned "zombie" member from
overwriting the new owner's progress, the classic split-brain bug in
consumer groups.

### Heartbeats and session timeout instead of connection tracking
A member is alive if it heartbeats within the session timeout (default 10 s,
heartbeat every timeout/3). This catches crashed, hung and network-partitioned
members alike; a TCP connection can look alive while the process is stuck.

### At-least-once delivery, documented and demonstrated
Positions are committed every second (and on clean shutdown/rebalance for
partitions the member keeps). Records processed after the last commit are
redelivered to the next owner; the live demo shows exactly that. Exactly-once
would need transactional commits tied to the output, out of scope for now.
Handlers should be idempotent.

### Committed offsets stored in our own commit log
`__consumer_offsets` is a normal `log.Log` with `SyncEvery=1`, replayed on
startup (latest commit per key wins). Dogfoods the storage engine, like Kafka.
Limitation: it only grows; log compaction (keep the latest record per key) is
the fix and a good future exercise.

### Auto-reset to earliest when an offset was deleted
If retention deleted a group's committed position, the consumer restarts at
the lowest stored offset (Kafka's `auto.offset.reset=earliest`) instead of
failing forever.

## Week 5

### Raft written from scratch, as a standalone package
`internal/raft` knows nothing about the broker: it talks through a `Transport`
and a `Storage` interface. That makes it testable in isolation with a fake
network, and week 7 plugs in gRPC without touching the algorithm.

### Event loop instead of a big mutex
One goroutine per node owns all Raft state; RPCs, timer ticks and RPC replies
arrive over channels. No locks in the algorithm, no lock-ordering bugs, and
the code reads in the same order as the paper's rules. Outgoing RPCs run in
their own goroutines and report back over channels, so a slow peer can never
block the node. Trade-off: every RPC pays a channel hand-off (~µs), negligible
next to network latency.

### Persist term and vote before replying
If a node votes for A in term 5, crashes and forgets, it could vote for B in
term 5 and two leaders could be elected in the same term. `FileStorage` writes
atomically (temp file + fsync + rename + dir fsync). A vote that can't be
persisted is not granted.

### Randomized election timeouts (100–200 ms in tests, 150–300 ms default)
Randomness makes split votes rare: usually one node times out first and wins
before the others start. Heartbeats run at ~1/3 of the minimum timeout.

### CheckQuorum (found by the partition test)
Plain Raft lets a leader in a minority partition believe it leads forever. A
leader now steps down if it hasn't heard from a majority within an election
timeout. Same fix as etcd. See BUGS.md.

### Not done yet: PreVote
After a partition heals, nodes from the minority side come back with inflated
terms and force an unnecessary election. Raft's PreVote extension (ask "would
you vote for me?" without bumping the term) fixes that. Good future work.

### Testing: a fake network and an always-on safety checker
The fake network drops, delays and partitions messages, and loses replies
AFTER the receiver processed the request (the realistic hard case). Every
state change on every node is recorded, and at the end of each test we assert
Election Safety: at most one leader in any term, ever, not just at the end.
`make stress` runs the suite 160 times in parallel to shake out timing bugs.

## Week 6

### Log replication follows Figure 2 literally
Consistency check on `PrevLogIndex/PrevLogTerm`; truncate only at a REAL
conflict (same index, different term). Truncating on a mere duplicate is a
classic bug: a delayed old AppendEntries would delete entries a newer one
added. A dedicated test sends such a duplicate.

### Commit only current-term entries by counting (§5.4.2, Figure 8)
A leader may not mark an old-term entry committed just because it's on a
majority: a later leader could still overwrite it. Old entries are committed
indirectly once a current-term entry after them commits. Every new leader
appends a **no-op** so this happens immediately, without waiting for a client.

### Fast backup with conflict hints
On rejection the follower returns the conflicting term and its first index
for that term; the leader skips a whole term per round trip instead of one
entry. Tested with two nodes holding 50 conflicting entries each.

### Commit index is volatile; Apply replays from index 1 after a restart
As in the paper. The state machine (the broker, week 7) rebuilds from the log.
Snapshots / log compaction would avoid replaying everything; future work.

### Applier goroutine, separate from the event loop
Committed entries go into a queue drained by a dedicated goroutine, so a slow
consumer of `Apply()` can never stall heartbeats or elections. No-op entries
are filtered out there.

### One AppendEntries in flight per follower
Simplifies reasoning about replies; a success immediately triggers the next
batch, so catching up is still fast. Pipelining (several in flight) is a
possible later optimization.

### Durable log reuses week 2's techniques
Each record: length + CRC32-C + index + term + type + data, fsynced before
acknowledging. A torn tail is detected by checksum and truncated on load;
suffix truncation is a file truncate at a remembered byte offset.

### Safety assertions in production code
The node refuses to overwrite a committed entry or to accept a second leader
in its own term, returning a `SAFETY` error instead of silently corrupting
state. Tests watch for these, plus the two global safety checkers.

### Performance: ~390k commits/s in memory, ~157/s with fsync
Every proposal currently waits for its own fsync on the leader, and followers
fsync per batch. Batching proposals (group commit) is the week 7 fix.

## Week 7a

### One Raft group for the whole broker
Every write goes through a single Raft log: simple, and it gives a total order
over all topics, which makes testing easy (every replica must be byte-for-byte
identical). The cost is that all writes share one leader and one log. Kafka
(KRaft) and CockroachDB use one Raft group per partition or range, so leaders
spread across machines; that's the next scaling step, and the `cluster.Node`
apply logic would carry over unchanged.

### The leader decides, replicas apply
The partition of a keyless record (round-robin) and the record timestamp
differ between machines, so the leader picks them before proposing and puts
them in the command. Applying a command is then a pure function of the
command and the current state: the property state machine replication needs.

### The Raft log is the WAL; partition logs don't fsync
A produce is acknowledged once a majority has fsynced the Raft entry. Partition
logs are rebuilt from the Raft log if they lose a tail (Raft replays from index
1 on every start), so fsyncing them too would pay for durability twice.

### Idempotent replay via a Raft index in every record
Record format v2 stores the Raft index that wrote each record (v1 records
still decode). On open, each partition reads its last record to learn the
highest index applied; replayed entries at or below it are skipped. Offset
commits store the index too. The alternative, persisting an "applied index"
file, needs its own fsync and can disagree with the data after a crash; storing
the index *inside* the data can't.

### Followers redirect; the client follows
A write on a follower returns `Unavailable` with the leader's address in the
`mq-leader-addr` gRPC trailer, rather than forwarding the request (one less hop
to reason about during failures, and the client learns the leader). The client
retries for up to 10 s with backoff, which spans an election (< 1 s here).
Retrying makes produce at-least-once: the leader may commit and crash before
replying. The fix is an idempotent producer (week 7b).

### Waiting for commit without races
`Propose` and registering the waiter for the returned index happen under one
mutex, which the apply loop also takes before notifying, so an entry can't be
applied in between. Comparing the term of the applied entry with the proposed
term detects an entry overwritten by a new leader (`ErrLeadershipLost`,
retryable); new leaders' no-op entries aren't delivered, so a waiter whose
index is skipped over is also failed.

### Newly elected leaders may lag their own commit index
A new leader can have committed entries it hasn't applied yet (e.g. a
`CreateTopic`). Before answering "unknown topic", it proposes a barrier
command and waits for it: once that's applied, everything before it is too.

### Reads come from any broker and may be slightly stale
Consumers read their local replica. That spreads read load but a follower can
lag by a few milliseconds (seen in the demo: `NEXT 2` on one broker while the
others showed 3). Anything that must be current (group metadata, committed
offsets) is asked of the leader. Linearizable reads (ReadIndex) are possible
later.

### Consumer groups stay in the leader's memory
Only offset commits are replicated; membership is soft state that rebuilds
itself in one heartbeat after a failover. Replicating heartbeats would put a
Raft write on every heartbeat for no durability benefit.

### Not done yet
- Group commit: one Raft entry and one fsync per record caps throughput at
  ~141 msgs/s even with 16 producers (measured). Week 7b.
- Raft snapshots and log compaction: the Raft log grows forever, and a restart
  replays it all.
- Membership changes: the peer list is fixed at startup.

## Week 7b

### Group commit by "batch whatever queued while the last write ran"
One batcher goroutine takes everything waiting in the produce queue (up to
8,192 records / 1 MiB) and proposes it as one Raft entry. `Propose` blocks
while the leader fsyncs, and that is exactly when the next batch fills, so
there's no timer to tune: an idle system sends single records with no added
latency, and a loaded one sends big batches. Waiting for commit happens off
the batcher goroutine, so replicating one batch overlaps writing the next.
Rejected: a linger timer (Kafka's `linger.ms`), which adds latency even when
idle.

### Pipelined ProduceStream
The server reads stream messages as fast as they arrive, submits each to the
batcher immediately (order preserved: one goroutine submits, one batcher
proposes), and sends results back in order with up to 8,192 in flight. Before
this, a stream waited for each record's commit before reading the next.

### Records carry (Raft index, sub-index)
With batches, many records share a Raft index, so replay dedup compares
(index, sub) pairs. Record format v3 adds the sub-index (v1 and v2 still
decode). During replay the broker also returns the *original offset* of each
already-applied record, found with a forward-only cursor (one pass over the
partition per replay), because the idempotent-producer table needs it.

### Binary encoding for batches
Batch entries are binary (length-prefixed fields); other commands stay JSON.
JSON would base64 every value, 33% more bytes to fsync and replicate on the
hot path.

### Idempotent producer: dedup on the leader, after a barrier
Each client has a random 64-bit producer ID and numbers its messages; retries
reuse the number. Every node records (producer, seq) → position when it
applies a record, keeping the last 4,096 sequences per producer. The leader
checks that table before writing: already written → return the original
position; still in flight → wait for the original. The check is only valid
once the leader has applied everything committed before its term, so a new
leader first commits a barrier entry (once per term).

The dedup decision is made on the leader, not in apply, on purpose. If apply
skipped duplicates, every replica would need an identical table forever
(including after restarts and eviction), or the replicas would diverge. The
leader-side check can never cause divergence: replicas apply whatever was
committed.

Known gaps: a retry that arrives after the original timed out (5 s) but
before it is applied can still duplicate; and a producer whose retry comes
more than 4,096 messages later isn't recognized. Kafka bounds this the same
way (5 in-flight batches per producer).

### No acks modes
Kafka's `acks=1` returns once the leader has the record. Here offsets are
assigned when a committed entry is *applied*, so before commit there is no
offset to return, and a record acknowledged before commit could be lost in a
failover, which is the property this cluster exists to provide. Group commit
recovers the throughput instead. Kafka assigns offsets on the leader before
replication, which is what makes `acks=1` possible there (and is also why it
can lose acknowledged writes).

### Docker Compose and client-facing addresses
Brokers talk to each other as `n1:9092`… on the compose network, but a client
on the host can't resolve those names. `--client-addrs` sets what goes into
leader redirects (the published host ports), and the client ignores a hint
it can't reach and falls back to its own list.

### The demo script runs with or without Docker
`scripts/demo-cluster.sh` has two small backends (docker compose or local
processes) behind the same start/kill/logs functions, so the scenario and the
checks are tested locally on every change.

