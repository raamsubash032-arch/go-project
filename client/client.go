// Package client is a small Go client for the mq server.
//
//	c, err := client.New("localhost:9092")
//	off, err := c.Produce(ctx, []byte("hello"))
//	err = c.Subscribe(ctx, 0, func(off uint64, value []byte) error { ... })
package client

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	logv1 "github.com/raamsubash032-arch/go-project/api/v1"
)

// ErrOffsetOutOfRange: the offset doesn't exist (not written yet, or deleted by retention).
var ErrOffsetOutOfRange = errors.New("offset out of range")

// Client talks to one mq server.
type Client struct {
	conn *grpc.ClientConn
	api  logv1.LogClient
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
	return &Client{conn: conn, api: logv1.NewLogClient(conn)}, nil
}

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }

// Produce appends value and returns its offset.
func (c *Client) Produce(ctx context.Context, value []byte) (uint64, error) {
	resp, err := c.api.Produce(ctx, &logv1.ProduceRequest{Value: value})
	if err != nil {
		return 0, fromStatus(err)
	}
	return resp.GetOffset(), nil
}

// ProduceBatch sends many values over one stream and returns their offsets in
// order. Much faster than calling Produce in a loop: no round trip per message.
func (c *Client) ProduceBatch(ctx context.Context, values [][]byte) ([]uint64, error) {
	stream, err := c.api.ProduceStream(ctx)
	if err != nil {
		return nil, fromStatus(err)
	}

	// Send in a goroutine while receiving here, so neither side blocks on
	// full network buffers when the batch is large.
	sendErr := make(chan error, 1)
	go func() {
		for _, v := range values {
			if err := stream.Send(&logv1.ProduceRequest{Value: v}); err != nil {
				sendErr <- err
				return
			}
		}
		sendErr <- stream.CloseSend()
	}()

	offsets := make([]uint64, 0, len(values))
	for range values {
		resp, err := stream.Recv()
		if err != nil {
			return offsets, fromStatus(err)
		}
		offsets = append(offsets, resp.GetOffset())
	}
	if err := <-sendErr; err != nil && !errors.Is(err, io.EOF) {
		return offsets, fromStatus(err)
	}
	return offsets, nil
}

// Consume reads the record at offset.
func (c *Client) Consume(ctx context.Context, offset uint64) ([]byte, error) {
	resp, err := c.api.Consume(ctx, &logv1.ConsumeRequest{Offset: offset})
	if err != nil {
		return nil, fromStatus(err)
	}
	return resp.GetRecord().GetValue(), nil
}

// Subscribe calls fn for every record from offset `from` onward, waiting for
// new records at the end of the log. It returns when ctx is cancelled (nil),
// when fn returns an error (that error), or when the stream fails.
func (c *Client) Subscribe(ctx context.Context, from uint64, fn func(offset uint64, value []byte) error) error {
	stream, err := c.api.ConsumeStream(ctx, &logv1.ConsumeRequest{Offset: from})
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
		if err := fn(resp.GetRecord().GetOffset(), resp.GetRecord().GetValue()); err != nil {
			return err
		}
	}
}

// fromStatus turns gRPC status codes back into errors callers can check.
func fromStatus(err error) error {
	if status.Code(err) == codes.OutOfRange {
		return errors.Join(ErrOffsetOutOfRange, err)
	}
	return err
}
