// Package server exposes a log.Log over gRPC (see api/v1/log.proto).
package server

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	logv1 "github.com/raamsubash032-arch/go-project/api/v1"
	mqlog "github.com/raamsubash032-arch/go-project/internal/log"
)

// Server implements logv1.LogServer on top of one commit log.
type Server struct {
	logv1.UnimplementedLogServer // forward compatibility: new RPCs return Unimplemented
	log                          *mqlog.Log
}

var _ logv1.LogServer = (*Server)(nil) // compile-time interface check

// New returns a Server backed by l.
func New(l *mqlog.Log) *Server { return &Server{log: l} }

// NewGRPCServer builds a *grpc.Server with the log service registered.
func NewGRPCServer(l *mqlog.Log, opts ...grpc.ServerOption) *grpc.Server {
	gs := grpc.NewServer(opts...)
	logv1.RegisterLogServer(gs, New(l))
	return gs
}

// Produce appends one record.
func (s *Server) Produce(_ context.Context, req *logv1.ProduceRequest) (*logv1.ProduceResponse, error) {
	off, err := s.log.Append(req.GetValue())
	if err != nil {
		return nil, toStatus(err)
	}
	return &logv1.ProduceResponse{Offset: off}, nil
}

// Consume reads one record.
func (s *Server) Consume(_ context.Context, req *logv1.ConsumeRequest) (*logv1.ConsumeResponse, error) {
	value, err := s.log.Read(req.GetOffset())
	if err != nil {
		return nil, toStatus(err)
	}
	return &logv1.ConsumeResponse{
		Record: &logv1.Record{Value: value, Offset: req.GetOffset()},
	}, nil
}

// ConsumeStream sends records from req.Offset onward, forever. At the end of
// the log it waits for new records (no polling: see Log.WaitFor). It stops
// when the client cancels, the server shuts down, or a read fails.
func (s *Server) ConsumeStream(req *logv1.ConsumeRequest, stream grpc.ServerStreamingServer[logv1.ConsumeResponse]) error {
	ctx := stream.Context()
	for off := req.GetOffset(); ; off++ {
		if err := s.log.WaitFor(ctx, off); err != nil {
			return toStatus(err)
		}
		value, err := s.log.Read(off)
		if err != nil {
			// e.g. the consumer asked for an offset retention already deleted
			return toStatus(err)
		}
		if err := stream.Send(&logv1.ConsumeResponse{
			Record: &logv1.Record{Value: value, Offset: off},
		}); err != nil {
			return err // client went away
		}
	}
}

// ProduceStream appends each received record and replies with its offset,
// in order. The client closing its send side ends the stream cleanly.
func (s *Server) ProduceStream(stream grpc.BidiStreamingServer[logv1.ProduceRequest, logv1.ProduceResponse]) error {
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		off, err := s.log.Append(req.GetValue())
		if err != nil {
			return toStatus(err)
		}
		if err := stream.Send(&logv1.ProduceResponse{Offset: off}); err != nil {
			return err
		}
	}
}

// toStatus maps storage errors to gRPC status codes so clients can react
// programmatically (e.g. OutOfRange -> "you're caught up" or "reset offset").
func toStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, mqlog.ErrOffsetOutOfRange):
		return status.Error(codes.OutOfRange, err.Error())
	case errors.Is(err, mqlog.ErrCorruptRecord):
		return status.Error(codes.DataLoss, err.Error())
	case errors.Is(err, mqlog.ErrClosed):
		return status.Error(codes.Unavailable, "server is shutting down")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
