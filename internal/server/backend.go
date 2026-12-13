package server

import (
	"context"
	"errors"
	"time"

	"github.com/raamsubash032-arch/go-project/internal/broker"
)

// Backend is what the gRPC server serves: a standalone broker (Standalone)
// or a node of a Raft-replicated cluster (internal/cluster).
//
// Writes may return an error that implements LeaderRedirect, meaning "not
// the leader, retry over there"; the server passes the address to the
// client in the mq-leader-addr trailer.
type Backend interface {
	CreateTopic(ctx context.Context, name string, partitions uint32) (broker.TopicInfo, error)
	Topics() []broker.TopicInfo
	Produce(ctx context.Context, topic string, key, value []byte) (partition uint32, offset uint64, err error)
	Read(topic string, partition uint32, offset uint64) (broker.Record, error)
	WaitFor(ctx context.Context, topic string, partition uint32, offset uint64) error

	JoinGroup(ctx context.Context, group, topic, memberID string) (broker.Assignment, error)
	Heartbeat(ctx context.Context, group, memberID string) (broker.Assignment, error)
	LeaveGroup(ctx context.Context, group, memberID string) error
	CommitOffset(ctx context.Context, group, memberID string, generation uint64, partition uint32, offset uint64) error
	FetchOffsets(ctx context.Context, group, topic string) (map[uint32]uint64, error)
	HeartbeatInterval() time.Duration
}

// LeaderRedirect is implemented by errors that mean "this node can't do
// that: the leader can". LeaderAddr is "" while no leader is known.
type LeaderRedirect interface {
	error
	LeaderAddr() string
}

// ErrUnavailable marks errors that are temporary: the client should retry
// (wrap it with %w). Mapped to codes.Unavailable.
var ErrUnavailable = errors.New("temporarily unavailable")

// LeaderAddrKey is the trailer that carries the leader's address.
const LeaderAddrKey = "mq-leader-addr"

// Standalone adapts a single broker (no replication) to Backend.
func Standalone(b *broker.Broker) Backend { return standalone{b} }

type standalone struct{ b *broker.Broker }

func (s standalone) CreateTopic(_ context.Context, name string, partitions uint32) (broker.TopicInfo, error) {
	t, err := s.b.CreateTopic(name, partitions)
	if err != nil {
		return broker.TopicInfo{}, err
	}
	return t.Info(), nil
}

func (s standalone) Topics() []broker.TopicInfo { return s.b.Topics() }

func (s standalone) Produce(_ context.Context, topic string, key, value []byte) (uint32, uint64, error) {
	return s.b.Produce(topic, key, value)
}

func (s standalone) Read(topic string, partition uint32, offset uint64) (broker.Record, error) {
	return s.b.Read(topic, partition, offset)
}

func (s standalone) WaitFor(ctx context.Context, topic string, partition uint32, offset uint64) error {
	return s.b.WaitFor(ctx, topic, partition, offset)
}

func (s standalone) JoinGroup(_ context.Context, group, topic, memberID string) (broker.Assignment, error) {
	return s.b.JoinGroup(group, topic, memberID)
}

func (s standalone) Heartbeat(_ context.Context, group, memberID string) (broker.Assignment, error) {
	return s.b.Heartbeat(group, memberID)
}

func (s standalone) LeaveGroup(_ context.Context, group, memberID string) error {
	return s.b.LeaveGroup(group, memberID)
}

func (s standalone) CommitOffset(_ context.Context, group, memberID string, generation uint64, partition uint32, offset uint64) error {
	return s.b.CommitOffset(group, memberID, generation, partition, offset)
}

func (s standalone) FetchOffsets(_ context.Context, group, topic string) (map[uint32]uint64, error) {
	return s.b.FetchOffsets(group, topic), nil
}

func (s standalone) HeartbeatInterval() time.Duration { return s.b.HeartbeatInterval() }
