package server

import (
	"context"
	"sync"
	"time"

	"github.com/sperano/fonderie/internal/queue"
)

// snapshotTimeout bounds one shared read of the queues: it runs for every
// waiting caller, so no single caller's context bounds it.
const snapshotTimeout = 5 * time.Second

// snapshots shares the reads of the queues between concurrent callers, so
// a change seen by every open event stream costs at most two reads under
// the scheduler's mutex instead of one per stream. A caller gets a read
// that started after it asked: it joins the next read, never one already
// running, which may predate the change it was told about.
type snapshots struct {
	read func(context.Context) ([]queue.Queue, error)
	// waiting, when set, is called as a caller starts waiting (tests).
	waiting func()

	mu      sync.Mutex
	running bool
	next    *snapshotRead
}

// snapshotRead is one read; done closes once queues and err are set.
type snapshotRead struct {
	done   chan struct{}
	queues []queue.Queue
	err    error
}

// get returns the queues from a read started after the call, or ctx's
// error once ctx ends first. The read runs on ctx without its
// cancellation, under snapshotTimeout, as other callers may share it.
func (sn *snapshots) get(ctx context.Context) ([]queue.Queue, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sn.mu.Lock()
	if sn.next == nil {
		sn.next = &snapshotRead{done: make(chan struct{})}
	}
	rd := sn.next
	if !sn.running {
		sn.running = true
		sn.next = nil
		go sn.run(context.WithoutCancel(ctx), rd)
	}
	sn.mu.Unlock()
	if sn.waiting != nil {
		sn.waiting()
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-rd.done:
		return rd.queues, rd.err
	}
}

// run performs rd, then the read callers joined meanwhile, until none is
// left.
func (sn *snapshots) run(ctx context.Context, rd *snapshotRead) {
	for rd != nil {
		readCtx, cancel := context.WithTimeout(ctx, snapshotTimeout)
		rd.queues, rd.err = sn.read(readCtx)
		cancel()
		close(rd.done)
		sn.mu.Lock()
		rd, sn.next = sn.next, nil
		sn.running = rd != nil
		sn.mu.Unlock()
	}
}
