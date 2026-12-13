// Command mq runs the broker and provides a CLI client.
//
//	mq serve   --dir ./data
//	mq topics  create orders --partitions 3
//	mq produce --topic orders --key user-1 hello world
//	mq consume --topic orders --group billing
//
// A 3-broker cluster (Raft-replicated):
//
//	mq serve --id n1 --addr :9101 --dir ./data/n1 --peers n1=localhost:9101,n2=localhost:9102,n3=localhost:9103
//	(same for n2, n3)
//	mq produce --addr localhost:9101,localhost:9102,localhost:9103 --topic orders hello
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/raamsubash032-arch/go-project/client"
	"github.com/raamsubash032-arch/go-project/internal/broker"
	"github.com/raamsubash032-arch/go-project/internal/cluster"
	mqlog "github.com/raamsubash032-arch/go-project/internal/log"
	"github.com/raamsubash032-arch/go-project/internal/server"
)

const usage = `mq: a distributed commit log

Usage:
  mq serve   [--addr :9092] [--dir ./data] [--partitions 3] [--sync-every 0] ...
  mq serve   --id n1 --peers n1=host1:9092,n2=host2:9092,n3=host3:9092 ...   (cluster mode)
  mq topics  list
  mq topics  create NAME [--partitions 3]
  mq produce --topic T [--key K] [message ...]   (no messages: read lines from stdin)
  mq consume --topic T --group G                 (share partitions with other members)
  mq consume --topic T [--partition 0] [--from 0] [--follow]

Every client command takes --addr (default localhost:9092): one broker,
or a comma-separated list of a cluster's brokers.
Run "mq <command> -h" for all flags.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	// Ctrl-C / SIGTERM cancel this context, so every command shuts down cleanly.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch cmd, args := os.Args[1], os.Args[2:]; cmd {
	case "serve":
		err = serve(ctx, args)
	case "topics":
		err = topics(ctx, args)
	case "produce":
		err = produce(ctx, args)
	case "consume":
		err = consume(ctx, args)
	case "-h", "--help", "help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", ":9092", "listen address")
	dir := fs.String("dir", "./data", "data directory")
	autoCreate := fs.Bool("auto-create", true, "create unknown topics on first produce")
	partitions := fs.Uint("partitions", 3, "partitions for auto-created topics")
	syncEvery := fs.Int("sync-every", 0, "fsync after every N appends (0 = never, 1 = every write)")
	segBytes := fs.Uint64("segment-bytes", mqlog.DefaultMaxStoreBytes, "max bytes per segment")
	retBytes := fs.Uint64("retention-bytes", 0, "max bytes per partition before old segments are deleted (0 = unlimited)")
	retAge := fs.Duration("retention-age", 0, "delete segments older than this, e.g. 168h (0 = forever)")
	retCheck := fs.Duration("retention-check", time.Minute, "how often to apply retention")
	session := fs.Duration("session-timeout", 10*time.Second, "remove group members silent for this long")
	id := fs.String("id", "", "cluster mode: this broker's ID (a key of --peers)")
	peers := fs.String("peers", "", "cluster mode: every broker as id=host:port, comma-separated, this one included")
	election := fs.Duration("election-timeout", 300*time.Millisecond, "cluster mode: minimum Raft election timeout")
	clientAddrs := fs.String("client-addrs", "", "cluster mode: id=host:port per broker as clients should reach it, if not the --peers address (e.g. published Docker ports)")
	fs.Parse(args)

	cfg := broker.Config{
		Dir:               *dir,
		AutoCreateTopics:  *autoCreate,
		DefaultPartitions: uint32(*partitions),
		RetentionInterval: *retCheck,
		SessionTimeout:    *session,
	}
	cfg.Log.Segment.MaxStoreBytes = *segBytes
	cfg.Log.Retention.MaxBytes = *retBytes
	cfg.Log.Retention.MaxAge = *retAge
	cfg.Log.SyncEvery = *syncEvery

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}

	var (
		backend server.Backend
		gs      *grpc.Server
		closer  func() error
		mode    = "standalone"
	)
	if *peers == "" {
		b, err := broker.Open(cfg)
		if err != nil {
			return err
		}
		backend, closer = server.Standalone(b), b.Close
		gs = server.NewGRPCServer(backend)
	} else {
		peerMap, err := parsePeers(*peers)
		if err != nil {
			return err
		}
		var clientMap map[string]string
		if *clientAddrs != "" {
			if clientMap, err = parsePeers(*clientAddrs); err != nil {
				return err
			}
		}
		n, err := cluster.Open(cluster.Config{
			ID: *id, Peers: peerMap, ClientAddrs: clientMap, Dir: *dir, Broker: cfg,
			ElectionTimeoutMin: *election,
		})
		if err != nil {
			return err
		}
		backend, closer = n, n.Close
		gs = server.NewGRPCServer(backend, cluster.ServerOptions()...)
		n.Register(gs)
		mode = fmt.Sprintf("cluster node %s of %d", *id, len(peerMap))
	}
	defer closer()

	// Standard gRPC health checks (used by Kubernetes probes in week 10) and
	// reflection (lets tools like grpcurl discover the API).
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	reflection.Register(gs)

	errc := make(chan error, 1)
	go func() { errc <- gs.Serve(lis) }()
	fmt.Fprintf(os.Stderr, "mq: %s serving on %s, data in %s, %d topic(s)\n", mode, lis.Addr(), *dir, len(backend.Topics()))

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}

	// Graceful shutdown: stop accepting, let in-flight calls finish. Streaming
	// consumers never "finish", so force-stop after a grace period.
	fmt.Fprintln(os.Stderr, "mq: shutting down")
	hs.Shutdown()
	done := make(chan struct{})
	go func() { gs.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		gs.Stop()
	}
	return closer() // flushes buffered writes
}

// parsePeers parses "n1=host:port,n2=host:port".
func parsePeers(s string) (map[string]string, error) {
	out := make(map[string]string)
	for kv := range strings.SplitSeq(s, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(kv), "=")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("bad entry %q: want id=host:port", kv)
		}
		out[id] = addr
	}
	return out, nil
}

func dial(fs *flag.FlagSet) *string {
	return fs.String("addr", "localhost:9092", "broker address, or a comma-separated list of a cluster's brokers")
}

func topics(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New(`usage: mq topics list | mq topics create NAME [--partitions N]`)
	}
	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("topics list", flag.ExitOnError)
		addr := dial(fs)
		fs.Parse(args[1:])
		c, err := client.New(*addr)
		if err != nil {
			return err
		}
		defer c.Close()
		list, err := c.ListTopics(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "TOPIC\tPARTITION\tLOWEST\tNEXT")
		for _, t := range list {
			for _, p := range t.Partitions {
				fmt.Fprintf(tw, "%s\t%d\t%d\t%d\n", t.Name, p.Partition, p.LowestOffset, p.NextOffset)
			}
		}
		return tw.Flush()

	case "create":
		fs := flag.NewFlagSet("topics create", flag.ExitOnError)
		addr := dial(fs)
		partitions := fs.Uint("partitions", 3, "number of partitions")
		if len(args) < 2 || strings.HasPrefix(args[1], "-") {
			return errors.New("usage: mq topics create NAME [--partitions N]")
		}
		name := args[1]
		fs.Parse(args[2:])
		c, err := client.New(*addr)
		if err != nil {
			return err
		}
		defer c.Close()
		t, err := c.CreateTopic(ctx, name, uint32(*partitions))
		if err != nil {
			return err
		}
		fmt.Printf("created topic %q with %d partitions\n", t.Name, len(t.Partitions))
		return nil
	}
	return fmt.Errorf("unknown topics command %q (use list or create)", args[0])
}

func produce(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("produce", flag.ExitOnError)
	addr := dial(fs)
	topic := fs.String("topic", "", "topic to produce to (required)")
	key := fs.String("key", "", "record key: same key = same partition = ordered (default: round-robin)")
	fs.Parse(args)
	if *topic == "" {
		return errors.New("--topic is required")
	}

	c, err := client.New(*addr)
	if err != nil {
		return err
	}
	defer c.Close()

	var k []byte
	if *key != "" {
		k = []byte(*key)
	}
	send := func(msg string) error {
		pos, err := c.Produce(ctx, *topic, k, []byte(msg))
		if err != nil {
			return err
		}
		fmt.Printf("partition %d offset %d\n", pos.Partition, pos.Offset)
		return nil
	}

	if fs.NArg() > 0 {
		for _, msg := range fs.Args() {
			if err := send(msg); err != nil {
				return err
			}
		}
		return nil
	}
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		if err := send(sc.Text()); err != nil {
			return err
		}
	}
	return sc.Err()
}

func consume(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("consume", flag.ExitOnError)
	addr := dial(fs)
	topic := fs.String("topic", "", "topic to consume (required)")
	group := fs.String("group", "", "consumer group: share the topic's partitions with other members")
	partition := fs.Uint("partition", 0, "partition to read (without --group)")
	from := fs.Uint64("from", 0, "offset to start from (without --group)")
	follow := fs.Bool("follow", false, "keep waiting for new records, like tail -f (without --group)")
	fs.Parse(args)
	if *topic == "" {
		return errors.New("--topic is required")
	}

	c, err := client.New(*addr)
	if err != nil {
		return err
	}
	defer c.Close()

	printRecord := func(r client.Record) {
		fmt.Printf("p%d/%d\t%s\t%s\n", r.Partition, r.Offset, r.Key, r.Value)
	}

	if *group != "" {
		g := c.NewGroupConsumer(*group, *topic, func(_ context.Context, r client.Record) error {
			printRecord(r)
			return nil
		})
		g.OnAssign = func(a client.Assignment) {
			fmt.Fprintf(os.Stderr, "mq: %s generation %d: partitions %v\n", a.MemberID, a.Generation, a.Partitions)
		}
		return g.Run(ctx)
	}

	p := uint32(*partition)
	if *follow {
		return c.Subscribe(ctx, *topic, p, *from, func(r client.Record) error {
			printRecord(r)
			return nil
		})
	}
	// Without --follow: read to the end of the partition, then exit.
	for off := *from; ; off++ {
		r, err := c.Consume(ctx, *topic, p, off)
		if errors.Is(err, client.ErrOffsetOutOfRange) {
			return nil
		}
		if err != nil {
			return err
		}
		printRecord(r)
	}
}
