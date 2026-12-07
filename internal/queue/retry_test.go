package queue_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/queue/queuetest"
	"github.com/sperano/fonderie/internal/store"
)

// plainAttempts is image plain's maxAttempts (the catalogue default).
const plainAttempts = catalog.DefaultMaxAttempts

// plainPush asks for a build of plain's main at sha.
func plainPush(id, sha string) queue.Request {
	return queue.Request{ID: id, Image: "plain", Environment: "prod", Kind: store.KindBranchHead,
		Branch: "main", SHA: sha, RequestedBy: "github", Source: store.SourcePush}
}

// fail ends id's running attempt with result.
func (h *harness) fail(t *testing.T, id string, result queue.Result) {
	t.Helper()
	result.Status = queue.StatusFailed
	if err := h.s.Completed(context.Background(), id, result); err != nil {
		t.Fatalf("Completed(%s): %v", id, err)
	}
}

// wantRetryAt checks id is queued for attempt at, due at due, and that a
// tick a second before due starts nothing while one at due starts it.
func (h *harness) wantRetryAt(t *testing.T, id string, attempt int, due time.Time) {
	t.Helper()
	b := h.get(t, id)
	if b.State != store.StateQueued || b.Attempt != attempt {
		t.Fatalf("%s = %s attempt %d, want queued for attempt %d", id, b.State, b.Attempt, attempt)
	}
	wantTime(t, "not_before", b.NotBefore, due)
	started := len(h.runner.StartedIDs())
	h.clock.Advance(due.Add(-time.Second).Sub(h.clock.Now()))
	h.tick(t)
	if got := h.get(t, id).State; got != store.StateQueued || len(h.runner.StartedIDs()) != started {
		t.Fatalf("a second early: %s is %s, %d starts, want queued and no start", id, got, len(h.runner.StartedIDs()))
	}
	h.clock.Advance(time.Second)
	h.tick(t)
	if got := h.get(t, id); got.State != store.StateRunning || got.Attempt != attempt {
		t.Fatalf("at not_before: %s is %s attempt %d, want running attempt %d", id, got.State, got.Attempt, attempt)
	}
}

func TestRetriesBackOffExponentiallyUpToTheCap(t *testing.T) {
	cases := []struct {
		name   string
		max    time.Duration
		second time.Duration
	}{
		{"growing", 10 * time.Minute, 2 * time.Minute},
		{"capped", 90 * time.Second, 90 * time.Second},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			eachStore(t, func(t *testing.T, h *harness) {
				h.submit(t, plainPush("p1", shaA))
				h.tick(t)
				h.fail(t, "p1", queue.Result{Reason: "bake failed"})
				wantState(t, h.get(t, "p1"), store.StateQueued, "attempt 1 failed: bake failed")
				h.wantRetryAt(t, "p1", 2, h.clock.Now().Add(time.Minute))
				h.fail(t, "p1", queue.Result{Reason: "bake failed"})
				h.wantRetryAt(t, "p1", plainAttempts, h.clock.Now().Add(c.second))
				h.fail(t, "p1", queue.Result{Reason: "bake failed"})
				wantState(t, h.get(t, "p1"), store.StateFailed, queue.ReasonRetryExhausted)
				h.clock.Advance(time.Hour)
				h.tick(t)
				if got := h.runner.StartedIDs(); len(got) != plainAttempts {
					t.Fatalf("started = %v, want %d attempts", got, plainAttempts)
				}
			}, queue.WithBackoff(queue.Backoff{Base: time.Minute, Max: c.max}))
		})
	}
}

func TestARetryHonoursTheRegistryDelayWithinTheCap(t *testing.T) {
	cases := []struct {
		name   string
		result queue.Result
		wait   time.Duration
	}{
		{"rate limited with a delay", queue.Result{FailureClass: queue.FailureRegistryRateLimited,
			RetryAfter: after(5 * time.Minute)}, 5 * time.Minute},
		{"rate limited past the cap", queue.Result{FailureClass: queue.FailureRegistryRateLimited,
			RetryAfter: after(time.Hour)}, 10 * time.Minute},
		{"rate limited without a delay", queue.Result{FailureClass: queue.FailureRegistryRateLimited},
			time.Minute},
		{"an unknown class waits the backoff", queue.Result{FailureClass: "registry-gone",
			RetryAfter: after(5 * time.Minute)}, time.Minute},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			eachStore(t, func(t *testing.T, h *harness) {
				h.submit(t, plainPush("p1", shaA))
				h.tick(t)
				c.result.Reason = "publication: 429"
				h.fail(t, "p1", c.result)
				wantState(t, h.get(t, "p1"), store.StateQueued, "attempt 1 failed: publication: 429")
				h.wantRetryAt(t, "p1", 2, h.clock.Now().Add(c.wait))
			}, queue.WithBackoff(queue.Backoff{Base: time.Minute, Max: 10 * time.Minute}))
		})
	}
}

func TestARateLimitedManualBuildIsNotRetried(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.running(t, "m1")
		h.fail(t, "m1", queue.Result{Reason: "publication: 429",
			FailureClass: queue.FailureRegistryRateLimited, RetryAfter: after(time.Minute)})
		got := h.get(t, "m1")
		wantState(t, got, store.StateFailed, "publication: 429")
		wantNil(t, "not_before", got.NotBefore)
		h.clock.Advance(time.Hour)
		h.tick(t)
		if started := h.runner.StartedIDs(); !slices.Equal(started, []string{"m1"}) {
			t.Fatalf("started = %v", started)
		}
	})
}

func TestARetryKeepsItsBackoffAcrossARestart(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, plainPush("p1", shaA))
		h.tick(t)
		h.fail(t, "p1", queue.Result{Reason: "bake failed"})
		due := h.clock.Now().Add(queue.DefaultRetryBaseDelay)
		restarted := newHarness(t, h.store, h.clock)
		if err := restarted.s.Recover(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
		restarted.wantRetryAt(t, "p1", 2, due)
		if got := restarted.runner.StartedIDs(); !slices.Equal(got, []string{"p1"}) {
			t.Fatalf("restarted scheduler started %v, want the retry once", got)
		}
	})
}

func TestANewerHeadSkipsTheBackoffOfAPendingRetry(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.runningHead(t, "p1", shaA)
		h.fail(t, "p1", queue.Result{Reason: "publication: 429",
			FailureClass: queue.FailureRegistryRateLimited, RetryAfter: after(10 * time.Minute)})
		if got := h.get(t, "p1"); got.Attempt != 2 || got.NotBefore == nil || !got.NotBefore.After(h.clock.Now()) {
			t.Fatalf("setup: p1 = attempt %d not_before %v, want a pending retry", got.Attempt, got.NotBefore)
		}
		h.passChecks(shaB)
		h.submit(t, push("p2", "main", shaB))
		merged := h.get(t, "p1")
		wantState(t, merged, store.StateQueued, "")
		wantTime(t, "not_before", merged.NotBefore, h.clock.Now())
		h.tick(t)
		got := h.get(t, "p1")
		if got.State != store.StateRunning || got.Attempt != 1 || got.SHA != shaB ||
			got.TaskName != queuetest.TaskName("p1", 1) {
			t.Fatalf("p1 = %s attempt %d sha %s task %q, want the newer head running at attempt 1",
				got.State, got.Attempt, got.SHA, got.TaskName)
		}
	})
}
