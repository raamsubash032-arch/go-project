package cluster

import (
	"context"
	"errors"
	"time"

	"github.com/raamsubash032-arch/go-project/internal/broker"
	"github.com/raamsubash032-arch/go-project/internal/server"
)

// Group commit and idempotent producers.
//
// Group commit: every fsync of the Raft log costs milliseconds, whatever it
// holds. So produce requests don't each become a Raft entry: they queue up,
// and a single batcher goroutine turns everything queued into ONE entry.
// While that entry is being written (the batcher is blocked in Propose),
// the next batch accumulates, so batches grow exactly when load does. With
// one producer a batch is one record; with thousands in flight, thousands.
//
// Idempotent producers: a client tags each message with (producer ID,
// sequence). Every node remembers the position of the recent sequences it
// applied, per producer. Before writing, the leader looks the pair up: a
// retry of something already written gets the original position back, and a
// retry of something still in flight waits for the original. The lookup is
// only trusted once the leader has applied everything committed before its
// term (ensureReady), which covers retries across a failover.

const (
	maxBatchRecords = 8192
	maxBatchBytes   = 1 << 20 // per Raft entry
	maxQueued       = 16384   // produce requests waiting for the batcher
	dedupWindow     = 4096    // sequences remembered per producer
)

type producerSeq struct{ producer, seq uint64 }

// pendingRecord is a produce request on its way through the batcher. done is
// closed when res is set; several callers may wait on it (a retry joins the
// original).
type pendingRecord struct {
	rec  batchRecord
	done chan struct{}
	res  result
}

// producerSeqs remembers the positions of one producer's recent sequences.
type producerSeqs struct {
	pos   map[uint64]result // seq -> partition, offset
	order []uint64          // insertion order, to forget the oldest
}

func (n *Node) ProduceAsync(ctx context.Context, req server.ProduceReq) func() (uint32, uint64, error) {
	fail := func(err error) func() (uint32, uint64, error) {
		return func() (uint32, uint64, error) { return 0, 0, err }
	}
	if err := n.requireLeader(); err != nil {
		return fail(err)
	}
	t, err := n.topic(ctx, req.Topic) // also: ensureReady, which dedup relies on
	if errors.Is(err, broker.ErrUnknownTopic) {
		auto, partitions := n.b.AutoCreate()
		if !auto {
			return fail(err)
		}
		_, err = n.CreateTopic(ctx, req.Topic, partitions)
		if err != nil && !errors.Is(err, broker.ErrTopicExists) { // a concurrent producer won: fine
			return fail(err)
		}
		t, err = n.b.Topic(req.Topic)
	}
	if err != nil {
		return fail(err)
	}

	p := &pendingRecord{
		rec:  batchRecord{Producer: req.ProducerID, Seq: req.Sequence},
		done: make(chan struct{}),
	}
	if req.ProducerID != 0 {
		k := producerSeq{req.ProducerID, req.Sequence}
		n.dedupMu.Lock()
		if st := n.producers[k.producer]; st != nil {
			if res, ok := st.pos[k.seq]; ok {
				n.dedupMu.Unlock()
				return func() (uint32, uint64, error) { return res.partition, res.offset, nil }
			}
		}
		if orig := n.inflight[k]; orig != nil {
			n.dedupMu.Unlock()
			return n.waitRecord(ctx, orig)
		}
		n.inflight[k] = p
		n.dedupMu.Unlock()
	}

	// Decided here, once, by the leader: replicas just follow.
	partition, err := n.b.PickPartition(t.Name, req.Key)
	if err != nil {
		n.finishRecord(p, result{err: err})
		return fail(err)
	}
	p.rec.Topic, p.rec.Partition, p.rec.TimestampMs = t.Name, partition, time.Now().UnixMilli()
	p.rec.Key, p.rec.Value = req.Key, req.Value
	select {
	case n.produceCh <- p:
	case <-ctx.Done():
		n.finishRecord(p, result{err: ctx.Err()})
	case <-n.stop:
		n.finishRecord(p, result{err: broker.ErrClosed})
	}
	return n.waitRecord(ctx, p)
}

func (n *Node) waitRecord(ctx context.Context, p *pendingRecord) func() (uint32, uint64, error) {
	return func() (uint32, uint64, error) {
		select {
		case <-p.done:
			return p.res.partition, p.res.offset, p.res.err
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		}
	}
}

// batcher turns queued produce requests into Raft entries, one at a time:
// Propose returns once the entry is in the leader's log, and meanwhile the
// next batch queues up. Waiting for commit happens in the background, so
// replication of one batch overlaps with writing the next.
func (n *Node) batcher() {
	defer close(n.batcherDone)
	for {
		var first *pendingRecord
		select {
		case first = <-n.produceCh:
		case <-n.stop:
			for {
				select {
				case p := <-n.produceCh:
					n.finishRecord(p, result{err: broker.ErrClosed})
				default:
					return
				}
			}
		}
		batch := []*pendingRecord{first}
		size := len(first.rec.Key) + len(first.rec.Value)
	fill:
		for len(batch) < maxBatchRecords && size < maxBatchBytes {
			select {
			case p := <-n.produceCh:
				batch = append(batch, p)
				size += len(p.rec.Key) + len(p.rec.Value)
			default:
				break fill
			}
		}
		recs := make([]batchRecord, len(batch))
		for i, p := range batch {
			recs[i] = p.rec
		}
		ctx, cancel := context.WithTimeout(context.Background(), n.cfg.CommitTimeout)
		idx, w, err := n.submit(ctx, encodeBatch(recs))
		if err != nil {
			cancel()
			for _, p := range batch {
				n.finishRecord(p, result{err: err})
			}
			continue
		}
		go func() {
			defer cancel()
			res, err := n.wait(ctx, idx, w)
			for i, p := range batch {
				switch {
				case err != nil:
					n.finishRecord(p, result{err: err})
				case i < len(res.batch):
					n.finishRecord(p, res.batch[i])
				default:
					n.finishRecord(p, result{err: errBadBatch})
				}
			}
		}()
	}
}

// finishRecord publishes a record's result and takes it out of the
// in-flight table. A successful write is already in the dedup table by now
// (apply put it there before notifying), so a retry always finds the record
// in one of the two places.
func (n *Node) finishRecord(p *pendingRecord, res result) {
	p.res = res
	if p.rec.Producer != 0 {
		k := producerSeq{p.rec.Producer, p.rec.Seq}
		n.dedupMu.Lock()
		if n.inflight[k] == p {
			delete(n.inflight, k)
		}
		n.dedupMu.Unlock()
	}
	close(p.done)
}

// applyBatch appends a batch's records (apply loop, every node) and records
// idempotent producers' sequences. Records already applied before a restart
// are skipped, but their positions still go into the dedup table.
func (n *Node) applyBatch(index uint64, recs []batchRecord) []result {
	out := make([]result, len(recs))
	for i, r := range recs {
		off, err := n.b.AppendRecord(r.Topic, r.Partition, r.Key, r.Value,
			time.UnixMilli(r.TimestampMs), broker.RaftPos{Index: index, Sub: uint32(i)})
		switch {
		case errors.Is(err, broker.ErrAlreadyApplied):
			err = nil // replay: off is the original offset
		case errors.Is(err, broker.ErrAlreadyAppliedGone):
			continue // replay of a record retention deleted
		case err != nil:
			n.log.Error("applying record failed", "index", index, "sub", i, "err", err)
		}
		out[i] = result{partition: r.Partition, offset: off, err: err}
		if err == nil && r.Producer != 0 {
			n.rememberSeq(r.Producer, r.Seq, out[i])
		}
	}
	return out
}

func (n *Node) rememberSeq(producer, seq uint64, res result) {
	n.dedupMu.Lock()
	defer n.dedupMu.Unlock()
	st := n.producers[producer]
	if st == nil {
		st = &producerSeqs{pos: make(map[uint64]result)}
		n.producers[producer] = st
	}
	if _, ok := st.pos[seq]; ok {
		return
	}
	st.pos[seq] = result{partition: res.partition, offset: res.offset}
	st.order = append(st.order, seq)
	if len(st.order) > dedupWindow {
		delete(st.pos, st.order[0])
		st.order = st.order[1:]
	}
}
