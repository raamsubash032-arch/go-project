package client

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	mqv1 "github.com/raamsubash032-arch/go-project/api/v1"
)

// Talking to a cluster.
//
// The client is given every broker's address. Writes (produce, create
// topic) and consumer-group calls must reach the Raft leader: the client
// sends them to the leader it last heard of, and when a broker answers
// Unavailable it either follows the leader address that broker sent back
// (the mq-leader-addr trailer) or tries the next broker, with backoff, until
// a new leader is elected. Reads go to any broker and simply move on to the
// next one if theirs goes away.
//
// Retries don't duplicate records in a cluster: every Client is an
// idempotent producer. It tags each message with its random producer ID and
// a sequence number, and a retry reuses them; the leader answers a retry of
// something already written with the original position. (A standalone
// broker ignores the tags: see server.Standalone.)

const (
	leaderAddrKey = "mq-leader-addr" // must match internal/server.LeaderAddrKey
	retryFor      = 10 * time.Second // how long to keep retrying a write (elections take ~1s)
	minBackoff    = 25 * time.Millisecond
	maxBackoff    = 500 * time.Millisecond
)

type pool struct {
	addrs []string
	opts  []grpc.DialOption

	mu     sync.Mutex
	conns  map[string]*grpc.ClientConn
	leader string // where writes go first
	reader string // where reads go
}

func newPool(addrList string, opts []grpc.DialOption) (*pool, error) {
	p := &pool{opts: opts, conns: make(map[string]*grpc.ClientConn)}
	for a := range strings.SplitSeq(addrList, ",") {
		if a = strings.TrimSpace(a); a != "" {
			p.addrs = append(p.addrs, a)
		}
	}
	if len(p.addrs) == 0 {
		return nil, errors.New("client: no broker address given")
	}
	p.leader, p.reader = p.addrs[0], p.addrs[0]
	if _, err := p.api(p.addrs[0]); err != nil { // fail fast on a malformed address
		return nil, err
	}
	return p, nil
}

// api returns a stub for addr, connecting (lazily) on first use. addr may be
// a leader hint that isn't in the configured list.
func (p *pool) api(addr string) (mqv1.BrokerClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	conn, ok := p.conns[addr]
	if !ok {
		var err error
		if conn, err = grpc.NewClient(addr, p.opts...); err != nil {
			return nil, err
		}
		p.conns[addr] = conn
	}
	return mqv1.NewBrokerClient(conn), nil
}

func (p *pool) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var errs []error
	for _, c := range p.conns {
		errs = append(errs, c.Close())
	}
	return errors.Join(errs...)
}

// next returns the configured address after addr (the first one if addr
// isn't in the list, e.g. a stale leader hint).
func (p *pool) next(addr string) string {
	for i, a := range p.addrs {
		if a == addr {
			return p.addrs[(i+1)%len(p.addrs)]
		}
	}
	return p.addrs[0]
}

func (p *pool) get(field *string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return *field
}

func (p *pool) set(field *string, addr string) {
	p.mu.Lock()
	*field = addr
	p.mu.Unlock()
}

// retrier tracks one operation's retries: where to go next and how long to wait.
type retrier struct {
	p        *pool
	deadline time.Time
	backoff  time.Duration
	badHints map[string]bool // leader hints we couldn't reach (e.g. container-internal addresses)
}

func (p *pool) retrier() *retrier {
	return &retrier{p: p, deadline: time.Now().Add(retryFor), backoff: minBackoff, badHints: map[string]bool{}}
}

func (p *pool) configured(addr string) bool {
	for _, a := range p.addrs {
		if a == addr {
			return true
		}
	}
	return false
}

// retry decides whether a failed call to addr should be retried, and if so
// updates the leader to try next and sleeps. err must be Unavailable for a
// retry; trailer is the failed call's trailer (may be nil).
func (r *retrier) retry(ctx context.Context, addr string, err error, trailer metadata.MD) bool {
	if status.Code(err) != codes.Unavailable || ctx.Err() != nil || time.Now().After(r.deadline) {
		return false
	}
	if len(trailer.Get(leaderAddrKey)) == 0 && !r.p.configured(addr) {
		r.badHints[addr] = true // a hint we followed, and couldn't reach
	}
	if hint := trailer.Get(leaderAddrKey); len(hint) > 0 && hint[0] != "" && hint[0] != addr && !r.badHints[hint[0]] {
		r.p.set(&r.p.leader, hint[0])
		if r.backoff == minBackoff {
			r.backoff *= 2
			return true // first redirect: follow it straight away
		}
	} else {
		r.p.set(&r.p.leader, r.p.next(addr)) // dead or leaderless: try another broker
	}
	t := time.NewTimer(r.backoff)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return false
	}
	r.backoff = min(2*r.backoff, maxBackoff)
	return true
}

// leaderCall runs a write/group RPC against the leader, following redirects
// and retrying through elections. Errors are returned as gRPC statuses
// (callers apply fromStatus).
func leaderCall[T any](ctx context.Context, c *Client, call func(api mqv1.BrokerClient, opts ...grpc.CallOption) (T, error)) (T, error) {
	r := c.pool.retrier()
	for {
		addr := c.pool.get(&c.pool.leader)
		api, err := c.pool.api(addr)
		if err != nil {
			var zero T
			return zero, err
		}
		var trailer metadata.MD
		resp, err := call(api, grpc.Trailer(&trailer))
		if err == nil || !r.retry(ctx, addr, err, trailer) {
			return resp, err
		}
	}
}

// readCall runs a read RPC on the current read broker, moving on to the
// next broker (once around the list) if it's unavailable.
func readCall[T any](ctx context.Context, c *Client, call func(api mqv1.BrokerClient) (T, error)) (T, error) {
	var resp T
	var err error
	for range c.pool.addrs {
		addr := c.pool.get(&c.pool.reader)
		var api mqv1.BrokerClient
		if api, err = c.pool.api(addr); err != nil {
			return resp, err
		}
		resp, err = call(api)
		if status.Code(err) != codes.Unavailable || ctx.Err() != nil {
			return resp, err
		}
		c.pool.set(&c.pool.reader, c.pool.next(addr))
	}
	return resp, err
}
