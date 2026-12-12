// Command mq runs the server and provides a small CLI client.
//
//	mq serve   --addr :9092 --dir ./data
//	mq produce --addr localhost:9092 hello world     (or pipe lines on stdin)
//	mq consume --addr localhost:9092 --from 0 --follow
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
	"syscall"
	"time"

	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/raamsubash032-arch/go-project/client"
	mqlog "github.com/raamsubash032-arch/go-project/internal/log"
	"github.com/raamsubash032-arch/go-project/internal/server"
)

const usage = `mq: a distributed commit log

Usage:
  mq serve   [--addr :9092] [--dir ./data] [--sync-every 0] [--segment-bytes N]
  mq produce [--addr localhost:9092] [message ...]   (no messages: read lines from stdin)
  mq consume [--addr localhost:9092] [--from 0] [--follow]

Run "mq <command> -h" for details.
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
	syncEvery := fs.Int("sync-every", 0, "fsync after every N appends (0 = never, 1 = every write)")
	segBytes := fs.Uint64("segment-bytes", mqlog.DefaultMaxStoreBytes, "max bytes per segment")
	fs.Parse(args)

	var c mqlog.Config
	c.Segment.MaxStoreBytes = *segBytes
	c.SyncEvery = *syncEvery
	l, err := mqlog.NewLog(*dir, c)
	if err != nil {
		return err
	}
	defer l.Close()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	gs := server.NewGRPCServer(l)

	// Standard gRPC health checks (used by Kubernetes probes in week 10) and
	// reflection (lets tools like grpcurl discover the API).
	hs := health.NewServer()
	healthpb.RegisterHealthServer(gs, hs)
	reflection.Register(gs)

	errc := make(chan error, 1)
	go func() { errc <- gs.Serve(lis) }()
	fmt.Fprintf(os.Stderr, "mq: serving on %s, data in %s (next offset %d)\n", lis.Addr(), *dir, l.NextOffset())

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
	return l.Close() // flushes buffered writes
}

func produce(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("produce", flag.ExitOnError)
	addr := fs.String("addr", "localhost:9092", "server address")
	fs.Parse(args)

	c, err := client.New(*addr)
	if err != nil {
		return err
	}
	defer c.Close()

	send := func(msg string) error {
		off, err := c.Produce(ctx, []byte(msg))
		if err != nil {
			return err
		}
		fmt.Printf("offset %d\n", off)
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
	addr := fs.String("addr", "localhost:9092", "server address")
	from := fs.Uint64("from", 0, "offset to start from")
	follow := fs.Bool("follow", false, "keep waiting for new records (like tail -f)")
	fs.Parse(args)

	c, err := client.New(*addr)
	if err != nil {
		return err
	}
	defer c.Close()

	printRecord := func(off uint64, value []byte) error {
		fmt.Printf("%d\t%s\n", off, value)
		return nil
	}

	if *follow {
		return c.Subscribe(ctx, *from, printRecord)
	}
	// Without --follow: read until the end of the log, then exit.
	for off := *from; ; off++ {
		value, err := c.Consume(ctx, off)
		if errors.Is(err, client.ErrOffsetOutOfRange) {
			return nil
		}
		if err != nil {
			return err
		}
		printRecord(off, value)
	}
}
