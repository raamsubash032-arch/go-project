// Package server exposes a Backend (a standalone broker or a cluster node)
// over gRPC (see api/v1/broker.proto).
package server

import (
	"context"
	"errors"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	mqv1 "github.com/raamsubash032-arch/go-project/api/v1"
	"github.com/raamsubash032-arch/go-project/internal/broker"
	mqlog "github.com/raamsubash032-arch/go-project/internal/log"
)

// Server implements mqv1.BrokerServer.
type Server struct {
	mqv1.UnimplementedBrokerServer // forward compatibility: new RPCs return Unimplemented
	b                              Backend
}

var _ mqv1.BrokerServer = (*Server)(nil) // compile-time interface check

// New returns a Server backed by b.
func New(b Backend) *Server { return &Server{b: b} }

// NewGRPCServer builds a *grpc.Server with the broker service registered.
func NewGRPCServer(b Backend, opts ...grpc.ServerOption) *grpc.Server {
	gs := grpc.NewServer(opts...)
	mqv1.RegisterBrokerServer(gs, New(b))
	return gs
}

// --- topics ---

func (s *Server) CreateTopic(ctx context.Context, req *mqv1.CreateTopicRequest) (*mqv1.CreateTopicResponse, error) {
	info, err := s.b.CreateTopic(ctx, req.GetName(), req.GetPartitions())
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return &mqv1.CreateTopicResponse{Topic: topicInfo(info)}, nil
}

func (s *Server) ListTopics(context.Context, *mqv1.ListTopicsRequest) (*mqv1.ListTopicsResponse, error) {
	infos := s.b.Topics()
	resp := &mqv1.ListTopicsResponse{Topics: make([]*mqv1.TopicInfo, len(infos))}
	for i, info := range infos {
		resp.Topics[i] = topicInfo(info)
	}
	return resp, nil
}

func topicInfo(info broker.TopicInfo) *mqv1.TopicInfo {
	out := &mqv1.TopicInfo{Name: info.Name}
	for _, p := range info.Partitions {
		out.Partitions = append(out.Partitions, &mqv1.PartitionInfo{
			Partition:    p.Partition,
			LowestOffset: p.LowestOffset,
			NextOffset:   p.NextOffset,
		})
	}
	return out
}

// --- produce ---

func (s *Server) Produce(ctx context.Context, req *mqv1.ProduceRequest) (*mqv1.ProduceResponse, error) {
	p, off, err := s.b.ProduceAsync(ctx, produceReq(req))()
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return &mqv1.ProduceResponse{Partition: p, Offset: off}, nil
}

func produceReq(r *mqv1.ProduceRequest) ProduceReq {
	return ProduceReq{
		Topic: r.GetTopic(), Key: r.GetKey(), Value: r.GetValue(),
		ProducerID: r.GetProducerId(), Sequence: r.GetSequence(),
	}
}

// maxInFlight bounds how many records of one stream await their result.
const maxInFlight = 8192

// ProduceStream is pipelined: a reader goroutine submits each record as it
// arrives, while this goroutine sends results back in order. In a cluster,
// the records submitted while one Raft entry commits form the next entry
// (group commit), so a stream costs a few fsyncs, not one per record.
func (s *Server) ProduceStream(stream grpc.BidiStreamingServer[mqv1.ProduceRequest, mqv1.ProduceResponse]) error {
	ctx := stream.Context()
	pending := make(chan func() (uint32, uint64, error), maxInFlight)
	done := make(chan struct{}) // closed when this goroutine stops sending
	defer close(done)
	var readErr error // written before pending is closed
	go func() {
		defer close(pending)
		for {
			req, err := stream.Recv()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					readErr = err
				}
				return
			}
			select {
			case pending <- s.b.ProduceAsync(ctx, produceReq(req)):
			case <-done:
				return
			}
		}
	}()
	for wait := range pending {
		p, off, err := wait()
		if err != nil {
			return toStatus(ctx, err)
		}
		if err := stream.Send(&mqv1.ProduceResponse{Partition: p, Offset: off}); err != nil {
			return err
		}
	}
	return readErr
}

// --- consume ---

func (s *Server) Consume(ctx context.Context, req *mqv1.ConsumeRequest) (*mqv1.ConsumeResponse, error) {
	r, err := s.b.Read(req.GetTopic(), req.GetPartition(), req.GetOffset())
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return &mqv1.ConsumeResponse{Record: record(req.GetTopic(), req.GetPartition(), req.GetOffset(), r)}, nil
}

// ConsumeStream sends records from req.Offset onward, waiting at the end of
// the partition for new ones. It stops when the client cancels, the server
// shuts down, or a read fails (e.g. the offset was deleted by retention).
func (s *Server) ConsumeStream(req *mqv1.ConsumeRequest, stream grpc.ServerStreamingServer[mqv1.ConsumeResponse]) error {
	ctx := stream.Context()
	topic, part := req.GetTopic(), req.GetPartition()
	for off := req.GetOffset(); ; off++ {
		if err := s.b.WaitFor(ctx, topic, part, off); err != nil {
			return toStatus(ctx, err)
		}
		r, err := s.b.Read(topic, part, off)
		if err != nil {
			return toStatus(ctx, err)
		}
		if err := stream.Send(&mqv1.ConsumeResponse{Record: record(topic, part, off, r)}); err != nil {
			return err // client went away
		}
	}
}

func record(topic string, partition uint32, offset uint64, r broker.Record) *mqv1.Record {
	return &mqv1.Record{
		Topic:       topic,
		Partition:   partition,
		Offset:      offset,
		Key:         r.Key,
		Value:       r.Value,
		TimestampMs: r.Timestamp.UnixMilli(),
	}
}

// --- consumer groups ---

func (s *Server) JoinGroup(ctx context.Context, req *mqv1.JoinGroupRequest) (*mqv1.GroupAssignment, error) {
	a, err := s.b.JoinGroup(ctx, req.GetGroup(), req.GetTopic(), req.GetMemberId())
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return s.assignment(a), nil
}

func (s *Server) Heartbeat(ctx context.Context, req *mqv1.HeartbeatRequest) (*mqv1.GroupAssignment, error) {
	a, err := s.b.Heartbeat(ctx, req.GetGroup(), req.GetMemberId())
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return s.assignment(a), nil
}

func (s *Server) LeaveGroup(ctx context.Context, req *mqv1.LeaveGroupRequest) (*mqv1.LeaveGroupResponse, error) {
	if err := s.b.LeaveGroup(ctx, req.GetGroup(), req.GetMemberId()); err != nil {
		return nil, toStatus(ctx, err)
	}
	return &mqv1.LeaveGroupResponse{}, nil
}

func (s *Server) CommitOffset(ctx context.Context, req *mqv1.CommitOffsetRequest) (*mqv1.CommitOffsetResponse, error) {
	err := s.b.CommitOffset(ctx, req.GetGroup(), req.GetMemberId(), req.GetGeneration(), req.GetPartition(), req.GetOffset())
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return &mqv1.CommitOffsetResponse{}, nil
}

func (s *Server) FetchOffsets(ctx context.Context, req *mqv1.FetchOffsetsRequest) (*mqv1.FetchOffsetsResponse, error) {
	offs, err := s.b.FetchOffsets(ctx, req.GetGroup(), req.GetTopic())
	if err != nil {
		return nil, toStatus(ctx, err)
	}
	return &mqv1.FetchOffsetsResponse{Offsets: offs}, nil
}

func (s *Server) assignment(a broker.Assignment) *mqv1.GroupAssignment {
	return &mqv1.GroupAssignment{
		MemberId:            a.MemberID,
		Generation:          a.Generation,
		Topic:               a.Topic,
		Partitions:          a.Partitions,
		HeartbeatIntervalMs: uint32(s.b.HeartbeatInterval() / time.Millisecond),
	}
}

// toStatus maps broker/storage errors to gRPC status codes, so clients branch
// on codes rather than error strings. A "not the leader" error becomes
// Unavailable, with the leader's address (if known) in the mq-leader-addr
// trailer so the client can retry there directly.
func toStatus(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err // already a status (e.g. from a cancelled stream)
	}
	var redirect LeaderRedirect
	if errors.As(err, &redirect) {
		if addr := redirect.LeaderAddr(); addr != "" {
			// SetTrailer works for unary and streaming handlers alike.
			_ = grpc.SetTrailer(ctx, metadata.Pairs(LeaderAddrKey, addr))
		}
		return status.Error(codes.Unavailable, err.Error())
	}
	code := codes.Internal
	switch {
	case errors.Is(err, mqlog.ErrOffsetOutOfRange):
		code = codes.OutOfRange // not written yet, or deleted by retention
	case errors.Is(err, mqlog.ErrCorruptRecord), errors.Is(err, broker.ErrBadRecord):
		code = codes.DataLoss
	case errors.Is(err, broker.ErrInvalidArgument):
		code = codes.InvalidArgument
	case errors.Is(err, broker.ErrTopicExists):
		code = codes.AlreadyExists
	case errors.Is(err, broker.ErrUnknownTopic), errors.Is(err, broker.ErrUnknownPartition),
		errors.Is(err, broker.ErrUnknownMember): // unknown member: the client must rejoin
		code = codes.NotFound
	case errors.Is(err, broker.ErrStaleGeneration), errors.Is(err, broker.ErrNotAssigned):
		code = codes.FailedPrecondition // a rebalance happened: refresh the assignment
	case errors.Is(err, broker.ErrClosed), errors.Is(err, mqlog.ErrClosed), errors.Is(err, ErrUnavailable):
		code = codes.Unavailable
	case errors.Is(err, context.Canceled):
		code = codes.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	}
	return status.Error(code, err.Error())
}
