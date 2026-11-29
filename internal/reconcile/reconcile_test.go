package reconcile

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/queue/queuetest"
	"github.com/sperano/fonderie/internal/store"
)

const (
	catalogFile = "../catalog/testdata/catalog.json"
	shaA        = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	shaB        = "b1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	// The reconcile request ids, worked out by hand:
	// reconcile-<12 of the SHA>-<6 hex of SHA-256("<image>\0hollingsworth")>.
	puckdbA = "reconcile-a1b2c3d4e5f6-b4ee78"
	puckdbB = "reconcile-b1b2c3d4e5f6-b4ee78"
	vigieA  = "reconcile-a1b2c3d4e5f6-635609"
)

var t0 = time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

// fakeHeads answers BranchHead from heads ("<repository> <branch>"), else
// fails with errs' error or errNoBranch, recording the calls.
type fakeHeads struct {
	mu    sync.Mutex
	heads map[string]string
	errs  map[string]error
	calls []string
}

var errNoBranch = errors.New("no such branch")

func (f *fakeHeads) BranchHead(_ context.Context, repository, branch string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := repository + " " + branch
	f.calls = append(f.calls, k)
	if err := f.errs[k]; err != nil {
		return "", err
	}
	if sha, ok := f.heads[k]; ok {
		return sha, nil
	}
	return "", errNoBranch
}

func (f *fakeHeads) set(k, sha string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heads[k] = sha
}

func (f *fakeHeads) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

type harness struct {
	r     *Reconciler
	heads *fakeHeads
	store *queuetest.MemStore
	sched *queue.Scheduler
	logs  *bytes.Buffer
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	cat, err := catalog.LoadFile(catalogFile)
	if err != nil {
		t.Fatal(err)
	}
	clock := queuetest.NewClock(t0)
	st := queuetest.NewMemStore(clock.Now)
	sched := queue.New(st, &queuetest.Runner{}, queuetest.NewHeads(), cat, clock)
	heads := &fakeHeads{heads: map[string]string{
		"sperano/puckdb main": shaA, "sperano/vigie main": shaA,
	}, errs: map[string]error{}}
	logs := &bytes.Buffer{}
	return &harness{
		r:     &Reconciler{Heads: heads, Queue: sched, Catalog: cat, Log: slog.New(slog.NewJSONHandler(logs, nil))},
		heads: heads, store: st, sched: sched, logs: logs,
	}
}

func (h *harness) activeIDs(t *testing.T) []string {
	t.Helper()
	active, err := h.store.ListActive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, b := range active {
		ids = append(ids, b.ID)
	}
	slices.Sort(ids)
	return ids
}

func TestOnceQueuesTheHeadOfEveryCoalescingImage(t *testing.T) {
	h := newHarness(t)
	if err := h.r.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	// puckdb and vigie coalesce; the other onPush images are push-only.
	if want := []string{"sperano/puckdb main", "sperano/vigie main"}; !reflect.DeepEqual(h.heads.calls, want) {
		t.Fatalf("branch heads read = %q, want %q", h.heads.calls, want)
	}
	if got, want := h.activeIDs(t), []string{vigieA, puckdbA}; !reflect.DeepEqual(got, want) {
		t.Fatalf("active = %q, want %q", got, want)
	}
	b, err := h.sched.Get(context.Background(), puckdbA)
	if err != nil {
		t.Fatal(err)
	}
	if b.Kind != store.KindBranchHead || b.Branch != "main" || b.SHA != shaA || b.Source != store.SourceReconcile ||
		b.RequestedBy != "fonderie:reconcile" || b.State != store.StateQueued {
		t.Fatalf("row = %+v, want a queued branch-head of main at A from reconcile", b)
	}
}

func TestOnceLeavesAKnownHeadAlone(t *testing.T) {
	running := store.Build{ID: "run1", Image: "puckdb", Environment: "hollingsworth", Kind: store.KindBranchHead,
		Ref: shaA, Branch: "main", SHA: shaA, State: store.StateRunning, RequestedBy: "github:sperano",
		Source: store.SourcePush, StartedAt: &t0}
	built := running
	built.ID, built.State, built.FinishedAt = "done1", store.StateSucceeded, &t0
	pending := running
	pending.ID, pending.State, pending.StartedAt = "push1", store.StateQueued, nil
	pendingOther := pending
	pendingOther.SHA, pendingOther.Ref = shaB, shaB
	cancelled := built
	cancelled.State = store.StateCancelled
	for _, tc := range []struct {
		name string
		row  store.Build
	}{{"pending", pending}, {"running", running}, {"last built", built},
		{"pending at another sha", pendingOther}, {"cancelled", cancelled}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			if err := h.store.Insert(context.Background(), tc.row); err != nil {
				t.Fatal(err)
			}
			before, err := h.store.FindRequest(context.Background(), tc.row.ID)
			if err != nil {
				t.Fatal(err)
			}
			if err := h.r.Once(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := h.sched.Get(context.Background(), puckdbA); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("Get(%s) = %v, want not found: the head is %s", puckdbA, err, tc.name)
			}
			if b, err := h.store.FindRequest(context.Background(), tc.row.ID); err != nil || !reflect.DeepEqual(b, before) {
				t.Fatalf("row %s = %+v, %v; want it unchanged", tc.row.ID, b, err)
			}
			if _, err := h.sched.Get(context.Background(), vigieA); err != nil {
				t.Fatalf("Get(%s) = %v: vigie's unknown head was not queued", vigieA, err)
			}
		})
	}
}

func TestOnceQueuesAMovedHead(t *testing.T) {
	h := newHarness(t)
	built := store.Build{ID: "done1", Image: "puckdb", Environment: "hollingsworth", Kind: store.KindBranchHead,
		Ref: shaA, Branch: "main", SHA: shaA, State: store.StateSucceeded, RequestedBy: "github:sperano",
		Source: store.SourcePush, FinishedAt: &t0}
	if err := h.store.Insert(context.Background(), built); err != nil {
		t.Fatal(err)
	}
	h.heads.set("sperano/puckdb main", shaB)
	if err := h.r.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got, want := h.activeIDs(t), []string{vigieA, puckdbB}; !reflect.DeepEqual(got, want) {
		t.Fatalf("active = %q, want %q", got, want)
	}
}

func TestOnceGoesOnPastAFailingBranch(t *testing.T) {
	h := newHarness(t)
	errDown := errors.New("github down")
	h.heads.errs["sperano/puckdb main"] = errDown
	err := h.r.Once(context.Background())
	if !errors.Is(err, errDown) || err.Error() != "puckdb main: github down" {
		t.Fatalf("Once = %v, want puckdb main: github down", err)
	}
	if got, want := h.activeIDs(t), []string{vigieA}; !reflect.DeepEqual(got, want) {
		t.Fatalf("active = %q, want %q", got, want)
	}
}

// TestRunReconcilesAtStartThenOnEveryTick drives Run's ticker by hand. Run
// receives a tick only once the round before it ended, and starts the
// next round at once: so a send returns after the previous round, and the
// round it starts reads what was set before the send.
func TestRunReconcilesAtStartThenOnEveryTick(t *testing.T) {
	h := newHarness(t)
	h.heads.errs["sperano/vigie main"] = errors.New("github down")
	ctx, cancel := context.WithCancel(context.Background())
	tick := make(chan time.Time)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.r.Run(ctx, tick)
	}()
	tick <- t0 // received: the start round, before any tick, is over
	if got := h.activeIDs(t); !reflect.DeepEqual(got, []string{puckdbA}) {
		t.Fatalf("after the start round: active = %q, want [%s]", got, puckdbA)
	}
	tick <- t0 // the first tick's round is over
	finish(t, h, puckdbA)
	h.heads.set("sperano/puckdb main", shaB)
	tick <- t0 // starts a round that reads B
	tick <- t0 // that round is over
	cancel()
	<-done
	if got := h.activeIDs(t); !reflect.DeepEqual(got, []string{puckdbB}) {
		t.Fatalf("after the ticks: active = %q, want [%s]", got, puckdbB)
	}
	if !bytes.Contains(h.logs.Bytes(), []byte(`"err":"vigie main: github down"`)) {
		t.Fatalf("logs %s do not name the failing branch", h.logs.String())
	}
}

// finish marks the build id succeeded at t0.
func finish(t *testing.T, h *harness, id string) {
	t.Helper()
	b, err := h.store.FindRequest(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	b.State, b.FinishedAt = store.StateSucceeded, &t0
	if err := h.store.Update(context.Background(), b); err != nil {
		t.Fatal(err)
	}
}

func TestRunStopsWhenTheContextIsDone(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	h.r.Run(ctx, make(chan time.Time))
	if n := h.heads.callCount(); n != 2 {
		t.Fatalf("%d branch heads read, want 2: the start round runs, then Run returns", n)
	}
}
