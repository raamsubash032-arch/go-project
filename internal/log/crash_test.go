package log

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"
)

// The week 2 "done" criterion, tested for real:
// a child process appends with SyncEvery=1 and prints each offset once it is
// durable. The parent SIGKILLs it mid-write (no cleanup, no Close, no deferred
// code), reopens the log, and checks that every acknowledged record survived.
//
// This uses the standard Go "re-exec the test binary" trick: the child is this
// same test binary running only TestCrashHelperProcess.

const crashDirEnv = "MQ_CRASH_TEST_DIR"

func crashConfig() Config {
	var c Config
	c.Segment.MaxStoreBytes = 512 // tiny segments: the crash also exercises rolling
	c.Segment.MaxIndexBytes = 1024
	c.SyncEvery = 1 // every record is durable before it is acknowledged
	return c
}

func TestCrashRecoveryKill9(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping crash test in -short mode")
	}
	const killAfter = 300 // acknowledged records before we pull the plug

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHelperProcess$")
	cmd.Env = append(os.Environ(), crashDirEnv+"="+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// Safety net: never leave a runaway child if something hangs.
	watchdog := time.AfterFunc(60*time.Second, func() { cmd.Process.Kill() })
	defer watchdog.Stop()

	acked := -1 // highest offset the child reported as durable
	sc := bufio.NewScanner(out)
	for sc.Scan() {
		off, err := strconv.Atoi(sc.Text())
		if err != nil {
			continue // ignore any non-offset output from the test framework
		}
		acked = off
		if acked+1 >= killAfter {
			cmd.Process.Kill() // SIGKILL: the process gets no chance to clean up
			break
		}
	}
	cmd.Wait() // reap the child; "signal: killed" error is expected
	if acked+1 < killAfter {
		t.Fatalf("child acknowledged only %d records before exiting", acked+1)
	}

	l, err := NewLog(dir, crashConfig())
	if err != nil {
		t.Fatalf("reopen after kill -9: %v", err)
	}
	defer l.Close()

	if next := l.NextOffset(); next < uint64(acked+1) {
		t.Fatalf("NextOffset after crash = %d, but %d records were acknowledged", next, acked+1)
	}
	checkReadable(t, l, 0, uint64(acked+1))

	// The recovered log must accept new writes at the right offset.
	next := l.NextOffset()
	if off, err := l.Append(rec(next)); err != nil || off != next {
		t.Fatalf("Append after recovery = %d, %v; want %d", off, err, next)
	}
	t.Logf("acknowledged %d, recovered %d records across %d segments",
		acked+1, next, len(l.segments))
}

// TestCrashHelperProcess is the child side. It is skipped in normal runs.
func TestCrashHelperProcess(t *testing.T) {
	dir := os.Getenv(crashDirEnv)
	if dir == "" {
		t.Skip("helper process for TestCrashRecoveryKill9")
	}
	l, err := NewLog(dir, crashConfig())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	// Bounded so an orphaned child can't fill the disk.
	for i := uint64(0); i < 100_000; i++ {
		off, err := l.Append(rec(i))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println(off) // only printed after Append returned, i.e. after fsync
	}
}
