// Package client is a Go client for the mq broker.
//
//	c, _ := client.New("localhost:9092")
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
	"errors"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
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

// Client talks to one mq broker.
type Client struct {
	conn *grpc.ClientConn
	api  mqv1.BrokerClient
}

// New connects to addr. The connection is established lazily on first use.
// TODO(later): TLS + authentication; plaintext is fine for local development.
func New(addr string, opts ...grpc.DialOption) (*Client, error) {
	opts = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, opts...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, api: mqv1.NewBrokerClient(conn)}, nil
}

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }

// --- topics ---

// CreateTopic creates a topic with the given number of partitions.
func (c *Client) CreateTopic(ctx context.Context, name string, partitions uint32) (TopicInfo, error) {
	resp, err := c.api.CreateTopic(ctx, &mqv1.CreateTopicRequest{Name: name, Partitions: partitions})
	if err != nil {
		return TopicInfo{}, fromStatus(err)
	}
	return topicInfo(resp.GetTopic()), nil
}

// ListTopics lists all topics, sorted by name.
func (c *Client) ListTopics(ctx context.Context) ([]TopicInfo, error) {
	resp, err := c.api.ListTopics(ctx, &mqv1.ListTopicsRequest{})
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
func (c *Client) Produce(ctx context.Context, topic string, key, value []byte) (Position, error) {
	resp, err := c.api.Produce(ctx, &mqv1.ProduceRequest{Topic: topic, Key: key, Value: value})
	if err != nil {
		return Position{}, fromStatus(err)
	}
	return Position{Partition: resp.GetPartition(), Offset: resp.GetOffset()}, nil
}

// ProduceBatch sends many messages over one stream and returns their
// positions in order. Much faster than Produce in a loop: no round trip per message.
func (c *Client) ProduceBatch(ctx context.Context, topic string, msgs []Message) ([]Position, error) {
	stream, err := c.api.ProduceStream(ctx)
	if err != nil {
		return nil, fromStatus(err)
	}

	// Send in a goroutine while receiving here, so neither side blocks on
	// full network buffers when the batch is large.
	sendErr := make(chan error, 1)
	go func() {
		for _, m := range msgs {
			if err := stream.Send(&mqv1.ProduceRequest{Topic: topic, Key: m.Key, Value: m.Value}); err != nil {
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
			return out, fromStatus(err)
		}
		out = append(out, Position{Partition: resp.GetPartition(), Offset: resp.GetOffset()})
	}
	if err := <-sendErr; err != nil && !errors.Is(err, io.EOF) {
		return out, fromStatus(err)
	}
	return out, nil
}

// --- consume one partition ---

// Consume reads the record at (topic, partition, offset).
func (c *Client) Consume(ctx context.Context, topic string, partition uint32, offset uint64) (Record, error) {
	resp, err := c.api.Consume(ctx, &mqv1.ConsumeRequest{Topic: topic, Partition: partition, Offset: offset})
	if err != nil {
		return Record{}, fromStatus(err)
	}
	return record(resp.GetRecord()), nil
}

// Subscribe calls fn for every record in one partition from offset `from`
// onward, waiting for new records at the end. It returns nil when ctx is
// cancelled, fn's error if fn fails, or the stream's error.
func (c *Client) Subscribe(ctx context.Context, topic string, partition uint32, from uint64, fn func(Record) error) error {
	stream, err := c.api.ConsumeStream(ctx, &mqv1.ConsumeRequest{Topic: topic, Partition: partition, Offset: from})
	if err != nil {
		return fromStatus(err)
	}
	for {
		resp, err := stream.Recv()
		if err != nil {
			if ctx.Err() != nil {
				return nil // caller cancelled: a normal way to stop
			}
			return fromStatus(err)
		}
		if err := fn(record(resp.GetRecord())); err != nil {
			return err
		}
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
