package queue_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/queue/queuetest"
	"github.com/sperano/fonderie/internal/store"
	"github.com/sperano/fonderie/internal/store/storetest"
)

// t0 is the tests' start time, in whole seconds so that times read back
// from Postgres (microseconds) equal those of the in-memory store.
var t0 = time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

// The timings of image "app" in testCatalog.
const (
	quiet       = 60 * time.Second
	maxWait     = 180 * time.Second
	maxAttempts = 2
)

const (
	shaA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	shaB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	shaC = "cccccccccccccccccccccccccccccccccccccccc"
)

// testCatalog: "app" pushes main and dev with two required checks and
// short timings, "plain" pushes main with the defaults and no checks,
// "tool" and "extra" are built on request only.
const testCatalog = `{
  "app": {"repository": "sperano/app", "environment": "prod", "branches": ["main", "dev"],
    "platforms": ["linux/amd64"],
    "onPush": {"branches": ["main", "dev"], "requiredChecks": ["test", "lint"],
      "quietSeconds": 60, "maxWaitSeconds": 180, "maxAttempts": 2}},
  "plain": {"repository": "sperano/plain", "environment": "prod", "branches": ["main"],
    "platforms": ["linux/amd64"], "onPush": {"branches": ["main"]}},
  "tool": {"repository": "sperano/tool", "environment": "lab", "branches": ["main"],
    "platforms": ["linux/arm64"]},
  "extra": {"repository": "sperano/extra", "environment": "lab", "branches": ["main"],
    "platforms": ["linux/arm64"]}
}`

type harness struct {
	s      *queue.Scheduler
	store  queue.Store
	clock  *queuetest.Clock
	runner *queuetest.Runner
	heads  *queuetest.Heads
}

// eachStore runs fn on a scheduler over the in-memory store and, when
// FONDERIE_TEST_DATABASE_URL is set, over Postgres: one suite, so the fake
// cannot drift from the real store.
func eachStore(t *testing.T, fn func(t *testing.T, h *harness), opts ...queue.Option) {
	t.Helper()
	t.Run("memory", func(t *testing.T) {
		clock := queuetest.NewClock(t0)
		fn(t, newHarness(t, queuetest.NewMemStore(clock.Now), clock, opts...))
	})
	t.Run("postgres", func(t *testing.T) {
		st, _ := storetest.Open(t)
		fn(t, newHarness(t, st, queuetest.NewClock(t0), opts...))
	})
}

func newHarness(t *testing.T, st queue.Store, clock *queuetest.Clock, opts ...queue.Option) *harness {
	t.Helper()
	h := &harness{store: st, clock: clock, runner: &queuetest.Runner{}, heads: queuetest.NewHeads()}
	h.s = queue.New(st, h.runner, h.heads, mustCatalog(t), clock, opts...)
	return h
}

// mustCatalog loads testCatalog.
func mustCatalog(t *testing.T) *catalog.Catalog {
	t.Helper()
	cat, err := catalog.Load([]byte(testCatalog))
	if err != nil {
		t.Fatal(err)
	}
	return cat
}

func manual(id, image, env string) queue.Request {
	return queue.Request{ID: id, Image: image, Environment: env, Kind: store.KindManual,
		Ref: "main", RequestedBy: "eric", Source: store.SourceAPI}
}

func push(id, branch, sha string) queue.Request {
	return queue.Request{ID: id, Image: "app", Environment: "prod", Kind: store.KindBranchHead,
		Branch: branch, SHA: sha, RequestedBy: "github", Source: store.SourcePush}
}

// passChecks makes app's required checks pass on sha.
func (h *harness) passChecks(sha string) {
	h.heads.Set("sperano/app", sha,
		queue.CheckRun{Name: "test", Status: "completed", Conclusion: "success"},
		queue.CheckRun{Name: "lint", Status: "completed", Conclusion: "success"})
}

func (h *harness) submit(t *testing.T, r queue.Request) store.Build {
	t.Helper()
	b, _, err := h.s.Submit(context.Background(), r)
	if err != nil {
		t.Fatalf("Submit(%s): %v", r.ID, err)
	}
	return b
}

func (h *harness) tick(t *testing.T) {
	t.Helper()
	if err := h.s.Tick(context.Background(), h.clock.Now()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
}

func (h *harness) complete(t *testing.T, id string, status queue.Status, reason string) {
	t.Helper()
	if err := h.s.Completed(context.Background(), id, queue.Result{Status: status, Reason: reason}); err != nil {
		t.Fatalf("Completed(%s): %v", id, err)
	}
}

func (h *harness) get(t *testing.T, id string) store.Build {
	t.Helper()
	b, err := h.s.Get(context.Background(), id)
	if err != nil {
		t.Fatalf("Get(%s): %v", id, err)
	}
	return b
}

// insert stores b as is, for states Submit cannot reach directly.
func (h *harness) insert(t *testing.T, b store.Build) {
	t.Helper()
	if err := h.store.Insert(context.Background(), b); err != nil {
		t.Fatalf("Insert(%s): %v", b.ID, err)
	}
}

func (h *harness) activeIDs(t *testing.T) []string {
	t.Helper()
	active, err := h.store.ListActive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return ids(active)
}

func ids(bs []store.Build) []string {
	out := []string{}
	for _, b := range bs {
		out = append(out, b.ID)
	}
	return out
}

func wantState(t *testing.T, b store.Build, state store.State, reason string) {
	t.Helper()
	if b.State != state || b.Reason != reason {
		t.Fatalf("%s: state %s reason %q, want %s %q", b.ID, b.State, b.Reason, state, reason)
	}
}

func wantTime(t *testing.T, field string, got *time.Time, want time.Time) {
	t.Helper()
	if got == nil || !got.Equal(want) {
		t.Fatalf("%s = %v, want %v", field, got, want)
	}
}

func wantNil(t *testing.T, field string, got *time.Time) {
	t.Helper()
	if got != nil {
		t.Fatalf("%s = %v, want nil", field, *got)
	}
}

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("err = %v, want %v", err, target)
	}
}
