package client

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	mqv1 "github.com/raamsubash032-arch/go-project/api/v1"
)

// Handler processes one record. Returning an error stops the GroupConsumer.
// ctx is cancelled when the partition is taken away (rebalance or shutdown).
type Handler func(ctx context.Context, r Record) error

// Assignment is the set of partitions this member owns in one generation.
type Assignment struct {
	MemberID   string
	Generation uint64
	Partitions []uint32
}

// GroupConsumer consumes a topic as one member of a consumer group: the
// broker splits the topic's partitions among all members, so running more
// processes with the same group name spreads the work.
//
// Delivery is at-least-once: progress is committed every CommitInterval, so
// after a crash or rebalance, records processed since the last commit are
// delivered again (to this or another member). Make handlers idempotent.
type GroupConsumer struct {
	// CommitInterval: how often processed positions are committed. Default 1s.
	CommitInterval time.Duration
	// OnAssign, if set, is called whenever this member gets a new assignment.
	OnAssign func(Assignment)

	c       *Client
	group   string
	topic   string
	handler Handler

	memberID string
}

// NewGroupConsumer creates a consumer for topic in the named group. Call Run.
func (c *Client) NewGroupConsumer(group, topic string, h Handler) *GroupConsumer {
	return &GroupConsumer{CommitInterval: time.Second, c: c, group: group, topic: topic, handler: h}
}

// Run consumes until ctx is cancelled (returns nil) or a handler or stream
// fails (returns that error). On return it commits progress and leaves the
// group, so its partitions move to the remaining members right away.
func (g *GroupConsumer) Run(ctx context.Context) error {
	a, err := g.join(ctx)
	if err != nil {
		return err
	}
	defer g.leave()

	for {
		next, err := g.runGeneration(ctx, a)
		if err != nil || next == nil {
			return err
		}
		a = next
	}
}

// worker consumes one partition. next is the position after the last record
// the handler finished; committed is the last position the broker accepted.
type worker struct {
	partition uint32
	next      atomic.Uint64
	committed uint64 // only touched by the Run goroutine
	done      chan struct{}
}

// runGeneration consumes the partitions of one assignment until something
// changes. Returns (new assignment, nil) after a rebalance, (nil, nil) when
// ctx is done, or (nil, err) on failure.
func (g *GroupConsumer) runGeneration(ctx context.Context, a *mqv1.GroupAssignment) (*mqv1.GroupAssignment, error) {
	if g.OnAssign != nil {
		g.OnAssign(Assignment{MemberID: a.GetMemberId(), Generation: a.GetGeneration(), Partitions: a.GetPartitions()})
	}

	genCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errc := make(chan error, len(a.GetPartitions()))
	workers, err := g.startWorkers(genCtx, a.GetPartitions(), errc)
	if err != nil {
		return nil, err
	}

	// stop cancels all workers, waits for them, then commits the final
	// positions of the partitions in keep, using generation gen.
	stop := func(gen uint64, keep func(uint32) bool) {
		cancel()
		for _, w := range workers {
			<-w.done
		}
		g.commit(workers, gen, keep)
	}
	all := func(uint32) bool { return true }

	interval := time.Duration(a.GetHeartbeatIntervalMs()) * time.Millisecond
	if interval <= 0 {
		interval = time.Second
	}
	heartbeat := time.NewTicker(interval)
	defer heartbeat.Stop()
	commitTick := time.NewTicker(g.CommitInterval)
	defer commitTick.Stop()

	for {
		select {
		case <-ctx.Done():
			stop(a.GetGeneration(), all)
			return nil, nil

		case err := <-errc:
			stop(a.GetGeneration(), all)
			return nil, err

		case <-commitTick.C:
			// A fenced commit means a rebalance we haven't heard about yet;
			// the next heartbeat will pick it up.
			g.commit(workers, a.GetGeneration(), all)

		case <-heartbeat.C:
			req := &mqv1.HeartbeatRequest{Group: g.group, MemberId: g.memberID}
			na, err := leaderCall(ctx, g.c, func(api mqv1.BrokerClient, o ...grpc.CallOption) (*mqv1.GroupAssignment, error) {
				return api.Heartbeat(ctx, req, o...)
			})
			switch {
			case errors.Is(fromStatus(err), ErrNotFound):
				// Our session expired (e.g. this process was paused). We no
				// longer own anything: stop without committing, rejoin fresh.
				stop(0, func(uint32) bool { return false })
				g.memberID = ""
				na, err := g.join(ctx)
				if err != nil {
					return nil, err
				}
				return na, nil
			case err != nil:
				continue // transient (e.g. broker restarting): retry next tick
			case na.GetGeneration() != a.GetGeneration():
				// Rebalance. Commit the partitions we keep under the NEW
				// generation (the broker accepts that); progress on partitions
				// we lose since the last commit will be redone by their new
				// owner: that's the at-least-once trade-off.
				stop(na.GetGeneration(), func(p uint32) bool { return slices.Contains(na.GetPartitions(), p) })
				return na, nil
			}
		}
	}
}

func (g *GroupConsumer) startWorkers(ctx context.Context, partitions []uint32, errc chan<- error) ([]*worker, error) {
	if len(partitions) == 0 {
		return nil, nil // idle member: more members than partitions
	}
	freq := &mqv1.FetchOffsetsRequest{Group: g.group, Topic: g.topic}
	committed, err := leaderCall(ctx, g.c, func(api mqv1.BrokerClient, o ...grpc.CallOption) (*mqv1.FetchOffsetsResponse, error) {
		return api.FetchOffsets(ctx, freq, o...)
	})
	if err != nil {
		return nil, fromStatus(err)
	}
	lowest, err := g.lowestOffsets(ctx)
	if err != nil {
		return nil, err
	}

	workers := make([]*worker, 0, len(partitions))
	for _, p := range partitions {
		from, ok := committed.GetOffsets()[p]
		if !ok || from < lowest[p] {
			from = lowest[p] // nothing committed yet, or it was deleted: start at the earliest record
		}
		w := &worker{partition: p, committed: from, done: make(chan struct{})}
		w.next.Store(from)
		workers = append(workers, w)
		go g.consume(ctx, w, from, errc)
	}
	return workers, nil
}

func (g *GroupConsumer) consume(ctx context.Context, w *worker, from uint64, errc chan<- error) {
	defer close(w.done)
	for {
		err := g.c.Subscribe(ctx, g.topic, w.partition, from, func(r Record) error {
			if err := g.handler(ctx, r); err != nil {
				return err
			}
			w.next.Store(r.Offset + 1)
			return nil
		})
		if ctx.Err() != nil {
			return // partition revoked or shutting down: not an error
		}
		if errors.Is(err, ErrOffsetOutOfRange) {
			// Retention deleted our position while we were behind: skip
			// ahead to the earliest record still stored.
			lowest, lerr := g.lowestOffsets(ctx)
			if lerr == nil && lowest[w.partition] > from {
				from = lowest[w.partition]
				w.next.Store(from)
				continue
			}
		}
		errc <- err
		return
	}
}

// commit sends each worker's position if it moved and keep(partition) is true.
func (g *GroupConsumer) commit(workers []*worker, gen uint64, keep func(uint32) bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, w := range workers {
		next := w.next.Load()
		if next <= w.committed || !keep(w.partition) {
			continue
		}
		req := &mqv1.CommitOffsetRequest{
			Group: g.group, MemberId: g.memberID, Generation: gen,
			Partition: w.partition, Offset: next,
		}
		_, err := leaderCall(ctx, g.c, func(api mqv1.BrokerClient, o ...grpc.CallOption) (*mqv1.CommitOffsetResponse, error) {
			return api.CommitOffset(ctx, req, o...)
		})
		if err == nil {
			w.committed = next
		}
	}
}

// lowestOffsets asks the leader (in a cluster): a follower may not have
// applied the topic's creation yet, and would wrongly say it doesn't exist.
func (g *GroupConsumer) lowestOffsets(ctx context.Context) (map[uint32]uint64, error) {
	resp, err := leaderCall(ctx, g.c, func(api mqv1.BrokerClient, o ...grpc.CallOption) (*mqv1.ListTopicsResponse, error) {
		return api.ListTopics(ctx, &mqv1.ListTopicsRequest{}, o...)
	})
	if err != nil {
		return nil, fromStatus(err)
	}
	for _, t := range resp.GetTopics() {
		if t.GetName() == g.topic {
			out := make(map[uint32]uint64, len(t.GetPartitions()))
			for _, p := range t.GetPartitions() {
				out[p.GetPartition()] = p.GetLowestOffset()
			}
			return out, nil
		}
	}
	return nil, errors.Join(ErrNotFound, errors.New("topic "+g.topic+" not found"))
}

func (g *GroupConsumer) join(ctx context.Context) (*mqv1.GroupAssignment, error) {
	req := &mqv1.JoinGroupRequest{Group: g.group, Topic: g.topic, MemberId: g.memberID}
	a, err := leaderCall(ctx, g.c, func(api mqv1.BrokerClient, o ...grpc.CallOption) (*mqv1.GroupAssignment, error) {
		return api.JoinGroup(ctx, req, o...)
	})
	if err != nil {
		return nil, fromStatus(err)
	}
	g.memberID = a.GetMemberId()
	return a, nil
}

// leave uses its own context: Run's ctx is usually already cancelled here.
func (g *GroupConsumer) leave() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req := &mqv1.LeaveGroupRequest{Group: g.group, MemberId: g.memberID}
	leaderCall(ctx, g.c, func(api mqv1.BrokerClient, o ...grpc.CallOption) (*mqv1.LeaveGroupResponse, error) {
		return api.LeaveGroup(ctx, req, o...)
	})
}
