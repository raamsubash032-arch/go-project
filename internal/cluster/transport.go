package cluster

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/raamsubash032-arch/go-project/internal/cluster/raftpb"
	"github.com/raamsubash032-arch/go-project/internal/raft"
)

// maxRaftMsg bounds one AppendEntries message (a batch of entries).
const maxRaftMsg = 64 << 20

// transport sends Raft RPCs to peers over gRPC. It implements raft.Transport.
//
// Connections are created lazily and reconnect by themselves; the backoff is
// capped at 1s so a restarted peer rejoins quickly.
type transport struct {
	addrs map[string]string // peer ID -> address

	mu      sync.Mutex
	conns   map[string]*grpc.ClientConn
	clients map[string]raftpb.RaftClient
}

func newTransport(addrs map[string]string) *transport {
	return &transport{
		addrs:   addrs,
		conns:   make(map[string]*grpc.ClientConn),
		clients: make(map[string]raftpb.RaftClient),
	}
}

func (t *transport) client(peer string) (raftpb.RaftClient, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.clients[peer]; ok {
		return c, nil
	}
	addr, ok := t.addrs[peer]
	if !ok {
		return nil, fmt.Errorf("unknown peer %q", peer)
	}
	bo := backoff.DefaultConfig
	bo.MaxDelay = time.Second
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: bo, MinConnectTimeout: time.Second}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxRaftMsg), grpc.MaxCallSendMsgSize(maxRaftMsg)),
	)
	if err != nil {
		return nil, err
	}
	c := raftpb.NewRaftClient(conn)
	t.conns[peer], t.clients[peer] = conn, c
	return c, nil
}

func (t *transport) RequestVote(ctx context.Context, peer string, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	c, err := t.client(peer)
	if err != nil {
		return raft.RequestVoteReply{}, err
	}
	r, err := c.RequestVote(ctx, &raftpb.VoteRequest{
		Term: args.Term, CandidateId: args.CandidateID,
		LastLogIndex: args.LastLogIndex, LastLogTerm: args.LastLogTerm,
	})
	if err != nil {
		return raft.RequestVoteReply{}, err
	}
	return raft.RequestVoteReply{Term: r.GetTerm(), VoteGranted: r.GetVoteGranted()}, nil
}

func (t *transport) AppendEntries(ctx context.Context, peer string, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	c, err := t.client(peer)
	if err != nil {
		return raft.AppendEntriesReply{}, err
	}
	req := &raftpb.AppendRequest{
		Term: args.Term, LeaderId: args.LeaderID,
		PrevLogIndex: args.PrevLogIndex, PrevLogTerm: args.PrevLogTerm,
		LeaderCommit: args.LeaderCommit,
		Entries:      make([]*raftpb.Entry, len(args.Entries)),
	}
	for i, e := range args.Entries {
		req.Entries[i] = &raftpb.Entry{Index: e.Index, Term: e.Term, Type: uint32(e.Type), Data: e.Data}
	}
	r, err := c.AppendEntries(ctx, req)
	if err != nil {
		return raft.AppendEntriesReply{}, err
	}
	return raft.AppendEntriesReply{
		Term: r.GetTerm(), Success: r.GetSuccess(),
		ConflictTerm: r.GetConflictTerm(), ConflictIndex: r.GetConflictIndex(),
	}, nil
}

func (t *transport) close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, c := range t.conns {
		c.Close()
	}
	t.conns, t.clients = map[string]*grpc.ClientConn{}, map[string]raftpb.RaftClient{}
}

// raftService receives Raft RPCs from peers and hands them to the local node.
type raftService struct {
	raftpb.UnimplementedRaftServer
	node *raft.Node
}

func (s *raftService) RequestVote(ctx context.Context, r *raftpb.VoteRequest) (*raftpb.VoteResponse, error) {
	reply, err := s.node.HandleRequestVote(ctx, raft.RequestVoteArgs{
		Term: r.GetTerm(), CandidateID: r.GetCandidateId(),
		LastLogIndex: r.GetLastLogIndex(), LastLogTerm: r.GetLastLogTerm(),
	})
	if err != nil {
		return nil, err
	}
	return &raftpb.VoteResponse{Term: reply.Term, VoteGranted: reply.VoteGranted}, nil
}

func (s *raftService) AppendEntries(ctx context.Context, r *raftpb.AppendRequest) (*raftpb.AppendResponse, error) {
	args := raft.AppendEntriesArgs{
		Term: r.GetTerm(), LeaderID: r.GetLeaderId(),
		PrevLogIndex: r.GetPrevLogIndex(), PrevLogTerm: r.GetPrevLogTerm(),
		LeaderCommit: r.GetLeaderCommit(),
		Entries:      make([]raft.Entry, len(r.GetEntries())),
	}
	for i, e := range r.GetEntries() {
		args.Entries[i] = raft.Entry{Index: e.GetIndex(), Term: e.GetTerm(), Type: raft.EntryType(e.GetType()), Data: e.GetData()}
	}
	reply, err := s.node.HandleAppendEntries(ctx, args)
	if err != nil {
		return nil, err
	}
	return &raftpb.AppendResponse{
		Term: reply.Term, Success: reply.Success,
		ConflictTerm: reply.ConflictTerm, ConflictIndex: reply.ConflictIndex,
	}, nil
}
