// Package client is a Go client for the mq broker.
//
//	c, _ := client.New("localhost:9092")  // or "host1:9092,host2:9092,host3:9092" for a cluster
//	c.CreateTopic(ctx, "orders", 3)
//	pos, _ := c.Produce(ctx, "orders", []byte("user-1"), []byte("hello"))
//
//	// Read one partition directly...
//	c.Subscribe(ctx, "orders", 0, 0, func(r client.Record) error { ... })
//
//	// ...or share a topic across processes with a consumer group:
//	g := c.NewGroupConsumer("billing", "orders", handler)
//	g.Run(ctx)
package client

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	mqv1 "github.com/raamsubash032-arch/go-project/api/v1"
)

// Errors callers can check with errors.Is. The original gRPC status stays
// wrapped inside, so status.Code(err) works too.
var (
	ErrOffsetOutOfRange = errors.New("offset out of range") // not written yet, or deleted by retention
	ErrNotFound         = errors.New("not found")           // unknown topic, partition or group member
	ErrAlreadyExists    = errors.New("already exists")
	ErrFenced           = errors.New("fenced by a rebalance") // stale generation / partition not assigned
)

// Record is a consumed record.
type Record struct {
	Topic     string
	Partition uint32
	Offset    uint64
	Key       []byte
	Value     []byte
	Timestamp time.Time
}

// Position is where a produced record was stored.
type Position struct {
	Partition uint32
	Offset    uint64
}

// Message is a record to produce.
type Message struct {
	Key   []byte
	Value []byte
}

// TopicInfo describes a topic and its partitions' offset ranges.
type TopicInfo struct {
	Name       string
	Partitions []PartitionInfo
}

// PartitionInfo: offsets in [LowestOffset, NextOffset) are readable.
type PartitionInfo struct {
	Partition    uint32
	LowestOffset uint64
	NextOffset   uint64
}

// Client talks to one mq broker, or to a cluster (see cluster.go).
type Client struct {
	pool *pool

	// Idempotent producer: a random ID per Client, a sequence per message.
	producerID uint64
	seq        atomic.Uint64
}

// New connects to a broker, or to a cluster given a comma-separated list of
// its brokers' addresses. Connections are established lazily on first use.
// TODO(later): TLS + authentication; plaintext is fine for local development.
func New(addrs string, opts ...grpc.DialOption) (*Client, error) {
	opts = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, opts...)
	p, err := newPool(addrs, opts)
	if err != nil {
		return nil, err
	}
	var id [8]byte
	rand.Read(id[:])
	return &Client{pool: p, producerID: binary.BigEndian.Uint64(id[:]) | 1}, nil // never 0
}

// Close closes the connections.
func (c *Client) Close() error { return c.pool.close() }

// --- topics ---

// CreateTopic creates a topic with the given number of partitions.
func (c *Client) CreateTopic(ctx context.Context, name string, partitions uint32) (TopicInfo, error) {
	req := &mqv1.CreateTopicRequest{Name: name, Partitions: partitions}
	resp, err := leaderCall(ctx, c, func(api mqv1.BrokerClient, o ...grpc.CallOption) (*mqv1.CreateTopicResponse, error) {
		return api.CreateTopic(ctx, req, o...)
	})
	if err != nil {
		return TopicInfo{}, fromStatus(err)
	}
	return topicInfo(resp.GetTopic()), nil
}

// ListTopics lists all topics, sorted by name.
func (c *Client) ListTopics(ctx context.Context) ([]TopicInfo, error) {
	resp, err := readCall(ctx, c, func(api mqv1.BrokerClient) (*mqv1.ListTopicsResponse, error) {
		return api.ListTopics(ctx, &mqv1.ListTopicsRequest{})
	})
	if err != nil {
		return nil, fromStatus(err)
	}
	out := make([]TopicInfo, len(resp.GetTopics()))
	for i, t := range resp.GetTopics() {
		out[i] = topicInfo(t)
	}
	return out, nil
}

func topicInfo(t *mqv1.TopicInfo) TopicInfo {
	out := TopicInfo{Name: t.GetName()}
	for _, p := range t.GetPartitions() {
		out.Partitions = append(out.Partitions, PartitionInfo{
			Partition:    p.GetPartition(),
			LowestOffset: p.GetLowestOffset(),
			NextOffset:   p.GetNextOffset(),
		})
	}
	return out
}

// --- produce ---

// Produce appends a record. Records with the same key always go to the same
// partition (so they stay in order); a nil key spreads records round-robin.
// In a cluster, it returns once a majority of brokers have the record.
func (c *Client) Produce(ctx context.Context, topic string, key, value []byte) (Position, error) {
	req := &mqv1.ProduceRequest{Topic: topic, Key: key, Value: value,
		ProducerId: c.producerID, Sequence: c.seq.Add(1)} // retries reuse the sequence
	resp, err := leaderCall(ctx, c, func(api mqv1.BrokerClient, o ...grpc.CallOption) (*mqv1.ProduceResponse, error) {
		return api.Produce(ctx, req, o...)
	})
	if err != nil {
		return Position{}, fromStatus(err)
	}
	return Position{Partition: resp.GetPartition(), Offset: resp.GetOffset()}, nil
}

// ProduceBatch sends many messages over one stream and returns their
// positions in order. Much faster than Produce in a loop: no round trip per message.
// In a cluster, if the leader changes mid-batch, the unacknowledged rest of
// the batch is resent to the new leader, with the same sequence numbers, so
// records that were written but not acknowledged are not written twice.
func (c *Client) ProduceBatch(ctx context.Context, topic string, msgs []Message) ([]Position, error) {
	reqs := make([]*mqv1.ProduceRequest, len(msgs))
	for i, m := range msgs {
		reqs[i] = &mqv1.ProduceRequest{Topic: topic, Key: m.Key, Value: m.Value,
			ProducerId: c.producerID, Sequence: c.seq.Add(1)}
	}
	out := make([]Position, 0, len(msgs))
	r := c.pool.retrier()
	for {
		addr := c.pool.get(&c.pool.leader)
		done, trailer, err := c.produceStream(ctx, addr, reqs[len(out):])
		out = append(out, done...)
		if err == nil {
			return out, nil
		}
		if len(done) > 0 {
			r.backoff = minBackoff // progress was made: start the retry budget over
			r.deadline = time.Now().Add(retryFor)
		}
		if !r.retry(ctx, addr, err, trailer) {
			return out, fromStatus(err)
		}
	}
}

// produceStream sends msgs to one broker and returns the positions it
// acknowledged before any error, plus the stream's trailer.
func (c *Client) produceStream(ctx context.Context, addr string, msgs []*mqv1.ProduceRequest) ([]Position, metadata.MD, error) {
	api, err := c.pool.api(addr)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // on error, stops the sender goroutine
	stream, err := api.ProduceStream(ctx)
	if err != nil {
		return nil, nil, err
	}

	// Send in a goroutine while receiving here, so neither side blocks on
	// full network buffers when the batch is large.
	sendErr := make(chan error, 1)
	go func() {
		for _, m := range msgs {
			if err := stream.Send(m); err != nil {
				sendErr <- err
				return
			}
		}
		sendErr <- stream.CloseSend()
	}()

	out := make([]Position, 0, len(msgs))
	for range msgs {
		resp, err := stream.Recv()
		if err != nil {
			return out, stream.Trailer(), err
		}
		out = append(out, Position{Partition: resp.GetPartition(), Offset: resp.GetOffset()})
	}
	if err := <-sendErr; err != nil && !errors.Is(err, io.EOF) {
		return out, stream.Trailer(), err
	}
	return out, nil, nil
}

// --- consume one partition ---

// Consume reads the record at (topic, partition, offset).
func (c *Client) Consume(ctx context.Context, topic string, partition uint32, offset uint64) (Record, error) {
	req := &mqv1.ConsumeRequest{Topic: topic, Partition: partition, Offset: offset}
	resp, err := readCall(ctx, c, func(api mqv1.BrokerClient) (*mqv1.ConsumeResponse, error) {
		return api.Consume(ctx, req)
	})
	if err != nil {
		return Record{}, fromStatus(err)
	}
	return record(resp.GetRecord()), nil
}

// Subscribe calls fn for every record in one partition from offset `from`
// onward, waiting for new records at the end. It returns nil when ctx is
// cancelled, fn's error if fn fails, or the stream's error. If the broker
// goes away, it resumes on another one (in a cluster) where it left off.
func (c *Client) Subscribe(ctx context.Context, topic string, partition uint32, from uint64, fn func(Record) error) error {
	r := c.pool.retrier()
	askedLeader := false
	for {
		addr := c.pool.get(&c.pool.reader)
		api, err := c.pool.api(addr)
		if err != nil {
			return err
		}
		next, fnErr, err := c.subscribeOnce(ctx, api, topic, partition, from, fn)
		if fnErr != nil {
			return fnErr
		}
		if ctx.Err() != nil {
			return nil // caller cancelled: a normal way to stop
		}
		if next > from {
			from = next
			r = c.pool.retrier() // made progress: fresh retry budget
		}
		if status.Code(err) == codes.NotFound && len(c.pool.addrs) > 1 && !askedLeader {
			// A follower may not have applied a just-created topic yet.
			// The leader has the final word: read from it from now on.
			askedLeader = true
			c.pool.set(&c.pool.reader, c.pool.get(&c.pool.leader))
			continue
		}
		if status.Code(err) != codes.Unavailable || time.Now().After(r.deadline) {
			return fromStatus(err)
		}
		c.pool.set(&c.pool.reader, c.pool.next(addr))
		select {
		case <-time.After(r.backoff):
		case <-ctx.Done():
			return nil
		}
		r.backoff = min(2*r.backoff, maxBackoff)
	}
}

// subscribeOnce streams from one broker until an error. It returns the next
// offset to read, fn's error (if fn failed) and the stream's error.
func (c *Client) subscribeOnce(ctx context.Context, api mqv1.BrokerClient, topic string, partition uint32, from uint64, fn func(Record) error) (uint64, error, error) {
	stream, err := api.ConsumeStream(ctx, &mqv1.ConsumeRequest{Topic: topic, Partition: partition, Offset: from})
	if err != nil {
		return from, nil, err
	}
	for {
		resp, err := stream.Recv()
		if err != nil {
			return from, nil, err
		}
		rec := record(resp.GetRecord())
		if err := fn(rec); err != nil {
			return from, err, nil
		}
		from = rec.Offset + 1
	}
}

func record(r *mqv1.Record) Record {
	return Record{
		Topic:     r.GetTopic(),
		Partition: r.GetPartition(),
		Offset:    r.GetOffset(),
		Key:       r.GetKey(),
		Value:     r.GetValue(),
		Timestamp: time.UnixMilli(r.GetTimestampMs()),
	}
}

// fromStatus turns gRPC status codes back into errors callers can check.
func fromStatus(err error) error {
	switch status.Code(err) {
	case codes.OutOfRange:
		return errors.Join(ErrOffsetOutOfRange, err)
	case codes.NotFound:
		return errors.Join(ErrNotFound, err)
	case codes.AlreadyExists:
		return errors.Join(ErrAlreadyExists, err)
	case codes.FailedPrecondition:
		return errors.Join(ErrFenced, err)
	}
	return err
}
