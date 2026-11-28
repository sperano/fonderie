package server

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/queue"
)

// blockingReads is a read of the queues that blocks until the test
// releases it; read n returns one queue named after n.
type blockingReads struct {
	started chan context.Context
	release chan error
	waited  chan struct{}
}

// maxWaiters bounds the callers one test starts.
const maxWaiters = 8

func newBlockingReads() (*blockingReads, *snapshots) {
	b := &blockingReads{started: make(chan context.Context), release: make(chan error),
		waited: make(chan struct{}, maxWaiters)}
	n := 0
	sn := &snapshots{waiting: func() { b.waited <- struct{}{} }}
	sn.read = func(ctx context.Context) ([]queue.Queue, error) {
		n++
		b.started <- ctx
		if err := <-b.release; err != nil {
			return nil, err
		}
		return []queue.Queue{{Image: strconv.Itoa(n)}}, nil
	}
	return b, sn
}

type got struct {
	queues []queue.Queue
	err    error
}

func goGet(ctx context.Context, sn *snapshots) <-chan got {
	out := make(chan got, 1)
	go func() {
		q, err := sn.get(ctx)
		out <- got{q, err}
	}()
	return out
}

func wantRead(t *testing.T, ch <-chan got, n string) {
	t.Helper()
	g := receive(t, ch, "get "+n)
	if g.err != nil || len(g.queues) != 1 || g.queues[0].Image != n {
		t.Fatalf("get = %v, %v; want read %s", g.queues, g.err, n)
	}
}

func TestSnapshotsShareTheNextReadBetweenWaiters(t *testing.T) {
	b, sn := newBlockingReads()
	first := goGet(context.Background(), sn)
	receive(t, b.started, "read 1")
	receive(t, b.waited, "first waiting")
	// Read 1 started before these asked: they wait for read 2.
	second, third := goGet(context.Background(), sn), goGet(context.Background(), sn)
	receive(t, b.waited, "second waiting")
	receive(t, b.waited, "third waiting")
	b.release <- nil
	wantRead(t, first, "1")
	receive(t, b.started, "read 2")
	b.release <- nil
	wantRead(t, second, "2")
	wantRead(t, third, "2")
	// Idle again: the next caller starts read 3 at once.
	fourth := goGet(context.Background(), sn)
	receive(t, b.started, "read 3")
	b.release <- nil
	wantRead(t, fourth, "3")
}

func TestSnapshotsCallerLeavingKeepsTheSharedRead(t *testing.T) {
	b, sn := newBlockingReads()
	ctx, cancel := context.WithCancel(context.Background())
	before := time.Now()
	first := goGet(ctx, sn)
	readCtx := receive(t, b.started, "read 1")
	after := time.Now()
	receive(t, b.waited, "first waiting")
	cancel()
	if g := receive(t, first, "get of the caller that left"); !errors.Is(g.err, context.Canceled) {
		t.Fatalf("get = %v, want context.Canceled", g.err)
	}
	if err := readCtx.Err(); err != nil {
		t.Fatalf("read context ended with its caller: %v", err)
	}
	deadline, ok := readCtx.Deadline()
	if !ok {
		t.Fatal("read context has no deadline, want snapshotTimeout")
	}
	// The read starts between before and after, so its deadline is
	// snapshotTimeout past a time in that window.
	if deadline.Before(before.Add(snapshotTimeout)) || deadline.After(after.Add(snapshotTimeout)) {
		t.Fatalf("read deadline = %v, want snapshotTimeout (%v) past a time in [%v, %v]",
			deadline, snapshotTimeout, before, after)
	}
	b.release <- nil
	second := goGet(context.Background(), sn)
	receive(t, b.started, "read 2")
	b.release <- nil
	wantRead(t, second, "2")
}

func TestSnapshotsReturnTheReadError(t *testing.T) {
	b, sn := newBlockingReads()
	first := goGet(context.Background(), sn)
	receive(t, b.started, "read 1")
	readErr := errors.New("database down")
	b.release <- readErr
	if g := receive(t, first, "get"); !errors.Is(g.err, readErr) || g.queues != nil {
		t.Fatalf("get = %v, %v; want %v", g.queues, g.err, readErr)
	}
}

func TestSnapshotsRefuseAnEndedContextWithoutReading(t *testing.T) {
	_, sn := newBlockingReads()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sn.get(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("get = %v, want context.Canceled", err)
	}
	if sn.running {
		t.Fatal("a read started for an ended context")
	}
}
