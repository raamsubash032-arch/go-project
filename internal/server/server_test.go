package server_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/raamsubash032-arch/go-project/client"
	mqlog "github.com/raamsubash032-arch/go-project/internal/log"
	"github.com/raamsubash032-arch/go-project/internal/server"
)

// setup starts a real gRPC server on a random localhost port and returns a
// connected client plus the underlying log. Everything is cleaned up after.
func setup(t *testing.T, configure func(*mqlog.Config)) (*client.Client, *mqlog.Log) {
	t.Helper()
	var c mqlog.Config
	c.Segment.MaxStoreBytes = 1024 // small segments: tests cross segment boundaries
	if configure != nil {
		configure(&c)
	}
	l, err := mqlog.NewLog(t.TempDir(), c)
	if err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0") // port 0 = OS picks a free port
	if err != nil {
		t.Fatal(err)
	}
	gs := server.NewGRPCServer(l)
	go gs.Serve(lis)

	cl, err := client.New(lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cl.Close()
		gs.Stop()
		l.Close()
	})
	return cl, l
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func msg(i int) []byte { return []byte(fmt.Sprintf("message-%d", i)) }

func TestProduceConsume(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)

	for i := 0; i < 50; i++ {
		off, err := cl.Produce(ctx, msg(i))
		if err != nil {
			t.Fatal(err)
		}
		if off != uint64(i) {
			t.Fatalf("Produce offset = %d, want %d", off, i)
		}
	}
	for i := 0; i < 50; i++ {
		got, err := cl.Consume(ctx, uint64(i))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(msg(i)) {
			t.Fatalf("Consume(%d) = %q, want %q", i, got, msg(i))
		}
	}
}

func TestConsumePastEndIsOutOfRange(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)

	_, err := cl.Consume(ctx, 0)
	if !errors.Is(err, client.ErrOffsetOutOfRange) {
		t.Fatalf("err = %v, want ErrOffsetOutOfRange", err)
	}
	// The client wraps (errors.Join) the original gRPC status, so the code is
	// still visible to callers that want it.
	if code := status.Code(err); code != codes.OutOfRange {
		t.Fatalf("gRPC code = %v, want OutOfRange", code)
	}
}

func TestProduceBatch(t *testing.T) {
	cl, l := setup(t, nil)
	ctx := testCtx(t)

	const n = 1000
	values := make([][]byte, n)
	for i := range values {
		values[i] = msg(i)
	}
	offsets, err := cl.ProduceBatch(ctx, values)
	if err != nil {
		t.Fatal(err)
	}
	if len(offsets) != n {
		t.Fatalf("got %d offsets, want %d", len(offsets), n)
	}
	for i, off := range offsets {
		if off != uint64(i) {
			t.Fatalf("offsets[%d] = %d, want %d (order must be preserved)", i, off, i)
		}
	}
	if l.NextOffset() != n {
		t.Fatalf("log NextOffset = %d, want %d", l.NextOffset(), n)
	}
}

func TestSubscribeReceivesExistingAndNewRecords(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)

	// 3 records exist before the consumer connects...
	for i := 0; i < 3; i++ {
		if _, err := cl.Produce(ctx, msg(i)); err != nil {
			t.Fatal(err)
		}
	}

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	got := make(chan string, 100)
	subErr := make(chan error, 1)
	go func() {
		subErr <- cl.Subscribe(subCtx, 0, func(off uint64, value []byte) error {
			got <- fmt.Sprintf("%d:%s", off, value)
			return nil
		})
	}()

	expect := func(i int) {
		t.Helper()
		want := fmt.Sprintf("%d:%s", i, msg(i))
		select {
		case g := <-got:
			if g != want {
				t.Fatalf("got %q, want %q", g, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for record %d", i)
		}
	}
	for i := 0; i < 3; i++ {
		expect(i)
	}

	// ...and 3 more arrive while it is waiting at the end of the log.
	for i := 3; i < 6; i++ {
		if _, err := cl.Produce(ctx, msg(i)); err != nil {
			t.Fatal(err)
		}
		expect(i)
	}

	// Cancelling is a clean stop, not an error.
	cancel()
	select {
	case err := <-subErr:
		if err != nil {
			t.Fatalf("Subscribe after cancel = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Subscribe did not return after cancel")
	}
}

func TestSubscribeStopsOnHandlerError(t *testing.T) {
	cl, _ := setup(t, nil)
	ctx := testCtx(t)
	if _, err := cl.Produce(ctx, msg(0)); err != nil {
		t.Fatal(err)
	}
	stop := errors.New("stop")
	err := cl.Subscribe(ctx, 0, func(uint64, []byte) error { return stop })
	if !errors.Is(err, stop) {
		t.Fatalf("Subscribe = %v, want the handler's error", err)
	}
}

func TestSubscribeFromDeletedOffsetIsOutOfRange(t *testing.T) {
	cl, l := setup(t, func(c *mqlog.Config) {
		c.Segment.MaxStoreBytes = 128
		c.Retention.MaxBytes = 256
	})
	ctx := testCtx(t)
	for i := 0; i < 50; i++ {
		if _, err := cl.Produce(ctx, msg(i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.ApplyRetention(time.Now()); err != nil {
		t.Fatal(err)
	}
	if l.LowestOffset() == 0 {
		t.Fatal("retention should have deleted offset 0")
	}
	err := cl.Subscribe(ctx, 0, func(uint64, []byte) error { return nil })
	if !errors.Is(err, client.ErrOffsetOutOfRange) {
		t.Fatalf("Subscribe(0) after retention = %v, want ErrOffsetOutOfRange", err)
	}
}

// Network round-trip cost: one RPC per message vs. one stream for the batch.
func BenchmarkProduce(b *testing.B) {
	value := make([]byte, 256)
	newClient := func(b *testing.B) *client.Client {
		l, err := mqlog.NewLog(b.TempDir(), mqlog.Config{})
		if err != nil {
			b.Fatal(err)
		}
		lis, _ := net.Listen("tcp", "127.0.0.1:0")
		gs := server.NewGRPCServer(l)
		go gs.Serve(lis)
		cl, err := client.New(lis.Addr().String())
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { cl.Close(); gs.Stop(); l.Close() })
		return cl
	}

	b.Run("Unary", func(b *testing.B) {
		cl := newClient(b)
		ctx := context.Background()
		b.SetBytes(int64(len(value)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cl.Produce(ctx, value); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Batch1000", func(b *testing.B) {
		cl := newClient(b)
		ctx := context.Background()
		batch := make([][]byte, 1000)
		for i := range batch {
			batch[i] = value
		}
		b.SetBytes(int64(len(value)))
		b.ResetTimer()
		for sent := 0; sent < b.N; sent += len(batch) {
			n := min(len(batch), b.N-sent)
			if _, err := cl.ProduceBatch(ctx, batch[:n]); err != nil {
				b.Fatal(err)
			}
		}
	})
}
