package queue_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
)

// submitKeys submits one manual build of each of four keys, a second apart,
// "x" first: creation order, not the ids' order, decides.
func submitKeys(t *testing.T, h *harness) {
	t.Helper()
	for _, r := range []queue.Request{
		manual("x", "tool", "lab"), manual("b", "plain", "prod"),
		manual("a", "app", "prod"), manual("w", "extra", "lab"),
	} {
		h.submit(t, r)
		h.clock.Advance(time.Second)
	}
}

func TestTickRunsDefaultMaxRunningBuildsAtOnce(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		submitKeys(t, h)
		h.tick(t)
		if got := h.runner.StartedIDs(); !slices.Equal(got, []string{"x", "b", "a"}) {
			t.Fatalf("started = %v, want [x b a]: %d at once", got, queue.DefaultMaxRunning)
		}
		wantState(t, h.get(t, "w"), store.StateQueued, "")
	})
}

func TestTickStartsTheOldestKeysUpToMaxRunning(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		submitKeys(t, h)
		h.tick(t)
		h.tick(t)
		if got := h.runner.StartedIDs(); !slices.Equal(got, []string{"x", "b"}) {
			t.Fatalf("started = %v, want [x b]", got)
		}
		h.complete(t, "b", queue.StatusSucceeded, "")
		h.tick(t)
		if got := h.runner.StartedIDs(); !slices.Equal(got, []string{"x", "b", "a"}) {
			t.Fatalf("started = %v, want a in the freed slot", got)
		}
		wantState(t, h.get(t, "w"), store.StateQueued, "")
	}, queue.WithMaxRunning(2))
}

func TestTickWithNoFreeSlotReadsNoChecks(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, manual("m1", "tool", "lab"))
		h.tick(t)
		h.submit(t, push("p1", "main", shaA))
		h.tick(t)
		if h.heads.Calls != 0 {
			t.Fatalf("checks read %d times with no slot free", h.heads.Calls)
		}
		wantState(t, h.get(t, "p1"), store.StateQueued, "")
		h.complete(t, "m1", queue.StatusSucceeded, "")
		h.passChecks(shaA)
		h.tick(t)
		wantState(t, h.get(t, "p1"), store.StateRunning, "")
	}, queue.WithMaxRunning(1))
}

func TestTickGatedKeyLeavesItsSlotToTheNext(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, push("p1", "main", shaA))
		h.clock.Advance(time.Second)
		h.submit(t, manual("m1", "tool", "lab"))
		h.tick(t)
		wantState(t, h.get(t, "p1"), store.StateWaiting, "missing required checks: lint, test")
		wantState(t, h.get(t, "m1"), store.StateRunning, "")
	}, queue.WithMaxRunning(1))
}

func TestTickStartsNothingWhileMoreThanMaxRunningRun(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		submitKeys(t, h)
		h.tick(t)
		lowered := newHarness(t, h.store, h.clock, queue.WithMaxRunning(1))
		h.complete(t, "x", queue.StatusSucceeded, "")
		lowered.tick(t)
		if got := lowered.runner.StartedIDs(); len(got) != 0 {
			t.Fatalf("started = %v with 2 running over a limit of 1", got)
		}
		wantState(t, h.get(t, "w"), store.StateQueued, "")
	})
}

// endsMidTick is a Store whose first ListActive, the one commitsToCheck
// finds no free slot by, ends the running build id once it has listed: a
// build ending after the tick found no slot, before any check read.
type endsMidTick struct {
	queue.Store
	id    string
	now   time.Time
	lists int
}

func (s *endsMidTick) ListActive(ctx context.Context) ([]store.Build, error) {
	active, err := s.Store.ListActive(ctx)
	s.lists++
	if err != nil || s.lists != 1 {
		return active, err
	}
	b, err := s.FindRequest(ctx, s.id)
	if err != nil {
		return nil, err
	}
	b.State, b.FinishedAt = store.StateSucceeded, &s.now
	return active, s.Update(ctx, b)
}

// A slot freed after a tick found none is not claimed by that tick, whose
// check runs were not read: the gated row stays as it was instead of
// waiting with ReasonChecksUnread, and the next tick starts it.
func TestTickSlotFreedAfterANoSlotTickWaitsForTheNextTick(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, manual("m1", "tool", "lab"))
		h.tick(t)
		h.submit(t, push("p1", "main", shaA))
		h.passChecks(shaA)
		racing := &endsMidTick{Store: h.store, id: "m1", now: h.clock.Now()}
		h.s = queue.New(racing, h.runner, h.heads, mustCatalog(t), h.clock, queue.WithMaxRunning(1))
		h.tick(t)
		wantState(t, h.get(t, "m1"), store.StateSucceeded, "")
		wantState(t, h.get(t, "p1"), store.StateQueued, "")
		if h.heads.Calls != 0 {
			t.Fatalf("checks read %d times by the tick that found no slot", h.heads.Calls)
		}
		h.tick(t)
		wantState(t, h.get(t, "p1"), store.StateRunning, "")
	}, queue.WithMaxRunning(1))
}
