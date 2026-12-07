package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/queue/queuetest"
	"github.com/sperano/fonderie/internal/store"
)

// running submits a manual build of tool and starts it.
func (h *harness) running(t *testing.T, id string) store.Build {
	t.Helper()
	h.submit(t, manual(id, "tool", "lab"))
	h.tick(t)
	b := h.get(t, id)
	wantState(t, b, store.StateRunning, "")
	return b
}

// runningHead submits a push of app's main at sha and starts it.
func (h *harness) runningHead(t *testing.T, id, sha string) {
	t.Helper()
	h.passChecks(sha)
	h.submit(t, push(id, "main", sha))
	h.clock.Advance(quiet)
	h.tick(t)
	wantState(t, h.get(t, id), store.StateRunning, "")
}

func TestCompletedRecordsTheEnd(t *testing.T) {
	for status, state := range map[queue.Status]store.State{
		queue.StatusSucceeded: store.StateSucceeded, queue.StatusFailed: store.StateFailed,
		queue.StatusSuperseded: store.StateSuperseded, queue.StatusDeferred: store.StateDeferred,
	} {
		t.Run(string(status), func(t *testing.T) {
			eachStore(t, func(t *testing.T, h *harness) {
				b := h.running(t, "m1")
				now := h.clock.Advance(time.Minute)
				detail := json.RawMessage(`{"status": "` + string(status) + `"}`)
				err := h.s.Completed(context.Background(), "m1",
					queue.Result{Status: status, TaskName: b.TaskName, Reason: "why", Detail: detail})
				if err != nil {
					t.Fatal(err)
				}
				got := h.get(t, "m1")
				wantState(t, got, state, "why")
				wantTime(t, "finished_at", got.FinishedAt, now)
				if string(got.Result) != string(detail) || got.Attempt != 1 {
					t.Fatalf("result %s attempt %d, want %s and no retry", got.Result, got.Attempt, detail)
				}
			})
		})
	}
}

func TestCompletedRefuses(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		ctx := context.Background()
		h.running(t, "m1")
		h.submit(t, manual("m2", "tool", "lab"))
		err := h.s.Completed(ctx, "m1", queue.Result{Status: "exploded"})
		if !errors.Is(err, queue.ErrInvalidRequest) || err.Error() != `invalid build request m1: unknown result status "exploded"` {
			t.Fatalf("unknown status: %v", err)
		}
		wantErr(t, h.s.Completed(ctx, "nope", queue.Result{Status: queue.StatusSucceeded}), store.ErrNotFound)
		wantErr(t, h.s.Completed(ctx, "m2", queue.Result{Status: queue.StatusSucceeded}), queue.ErrNotRunning)
		stale := queue.Result{Status: queue.StatusFailed, TaskName: "img-m1-0"}
		wantErr(t, h.s.Completed(ctx, "m1", stale), queue.ErrNotRunning)
		wantState(t, h.get(t, "m1"), store.StateRunning, "")
	})
}

func TestCompletedOfAMergedIDIsRefused(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.runningHead(t, "p1", shaA)
		h.submit(t, push("p2", "main", shaB))
		h.submit(t, push("p3", "main", shaC))
		err := h.s.Completed(context.Background(), "p3", queue.Result{Status: queue.StatusSucceeded})
		wantErr(t, err, queue.ErrNotRunning)
	})
}

func TestAFailedBranchHeadIsRetriedUntilMaxAttempts(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.runningHead(t, "p1", shaA)
		h.complete(t, "p1", queue.StatusFailed, "bake failed")
		retry := h.get(t, "p1")
		wantState(t, retry, store.StateQueued, "attempt 1 failed: bake failed")
		wantNil(t, "started_at", retry.StartedAt)
		wantTime(t, "not_before", retry.NotBefore, h.clock.Now().Add(queue.DefaultRetryBaseDelay))
		if retry.Attempt != 2 || retry.TaskName != "" || retry.TaskUID != "" || retry.SHA != shaA {
			t.Fatalf("retry = %+v, want attempt 2 of %s, no task", retry, shaA)
		}
		h.clock.Advance(queue.DefaultRetryBaseDelay)
		h.tick(t)
		again := h.get(t, "p1")
		if again.State != store.StateRunning || again.TaskName != queuetest.TaskName("p1", maxAttempts) ||
			again.TaskUID != queuetest.TaskUID("p1", maxAttempts) {
			t.Fatalf("second attempt = %s %q uid %q", again.State, again.TaskName, again.TaskUID)
		}
		h.complete(t, "p1", queue.StatusFailed, "bake failed")
		wantState(t, h.get(t, "p1"), store.StateFailed, queue.ReasonRetryExhausted)
		h.tick(t)
		if got := h.runner.StartedIDs(); !slices.Equal(got, []string{"p1", "p1"}) {
			t.Fatalf("started = %v, want two attempts", got)
		}
	})
}

func TestAFailedBranchHeadIsNotRetriedWhenANewerHeadIsPending(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.runningHead(t, "p1", shaA)
		h.passChecks(shaB)
		h.submit(t, push("p2", "main", shaB))
		h.complete(t, "p1", queue.StatusFailed, "bake failed")
		got := h.get(t, "p1")
		wantState(t, got, store.StateFailed, "bake failed")
		if got.Attempt != 1 {
			t.Fatalf("attempt = %d", got.Attempt)
		}
		h.clock.Advance(quiet)
		h.tick(t)
		wantState(t, h.get(t, "p2"), store.StateRunning, "")
	})
}

func TestAFailedManualBuildIsNotRetried(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.running(t, "m1")
		h.complete(t, "m1", queue.StatusFailed, "bake failed")
		wantState(t, h.get(t, "m1"), store.StateFailed, "bake failed")
		h.tick(t)
		if got := h.runner.StartedIDs(); !slices.Equal(got, []string{"m1"}) {
			t.Fatalf("started = %v", got)
		}
	})
}

func TestRetriesOfAnImageGoneFromTheCatalogueUseTheDefault(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		for i, id := range []string{"g2", "g3"} {
			h.insert(t, store.Build{ID: id, Image: "gone" + id, Environment: "prod", Kind: store.KindBranchHead,
				Ref: shaA, Branch: "main", SHA: shaA, State: store.StateRunning, RequestedBy: "github",
				Source: store.SourcePush, CreatedAt: t0, Attempt: i + 2, TaskName: "t-" + id})
			h.complete(t, id, queue.StatusFailed, "x")
		}
		wantState(t, h.get(t, "g2"), store.StateQueued, "attempt 2 failed: x")
		wantState(t, h.get(t, "g3"), store.StateFailed, queue.ReasonRetryExhausted)
	})
}

func TestCancelAPendingBuild(t *testing.T) {
	for _, state := range []store.State{store.StateQueued, store.StateWaiting} {
		t.Run(string(state), func(t *testing.T) {
			eachStore(t, func(t *testing.T, h *harness) {
				h.submit(t, push("p1", "main", shaA))
				if state == store.StateWaiting {
					h.clock.Advance(quiet)
					h.tick(t)
				}
				if got := h.get(t, "p1").State; got != state {
					t.Fatalf("setup: state %s, want %s", got, state)
				}
				now := h.clock.Advance(time.Second)
				b, err := h.s.Cancel(context.Background(), "p1")
				if err != nil {
					t.Fatal(err)
				}
				wantState(t, b, store.StateCancelled, queue.ReasonCancelled)
				got := h.get(t, "p1")
				wantState(t, got, store.StateCancelled, queue.ReasonCancelled)
				wantTime(t, "finished_at", got.FinishedAt, now)
				if len(h.runner.Stopped) != 0 {
					t.Fatalf("stopped %v", h.runner.Stopped)
				}
			})
		})
	}
}

func TestCancelARunningBuildFreesTheKey(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		b := h.running(t, "m1")
		h.submit(t, manual("m2", "tool", "lab"))
		now := h.clock.Advance(time.Second)
		if _, err := h.s.Cancel(context.Background(), "m1"); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(h.runner.Stopped, []string{b.TaskName}) {
			t.Fatalf("stopped = %v, want [%s]", h.runner.Stopped, b.TaskName)
		}
		got := h.get(t, "m1")
		wantState(t, got, store.StateCancelled, queue.ReasonCancelled)
		wantTime(t, "finished_at", got.FinishedAt, now)
		h.tick(t)
		wantState(t, h.get(t, "m2"), store.StateRunning, "")
	})
}

func TestCancelRefuses(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		ctx := context.Background()
		h.running(t, "m1")
		h.complete(t, "m1", queue.StatusSucceeded, "")
		_, err := h.s.Cancel(ctx, "m1")
		if !errors.Is(err, queue.ErrNotCancellable) || err.Error() != "build is finished, it cannot be cancelled: m1 is succeeded" {
			t.Fatalf("finished: %v", err)
		}
		_, err = h.s.Cancel(ctx, "nope")
		wantErr(t, err, store.ErrNotFound)
	})
}

func TestCancelKeepsTheBuildRunningWhenStopFails(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		b := h.running(t, "m1")
		h.runner.StopErr = errors.New("forbidden")
		_, err := h.s.Cancel(context.Background(), "m1")
		if err == nil || err.Error() != "stop "+b.TaskName+": forbidden" {
			t.Fatalf("Cancel = %v", err)
		}
		wantState(t, h.get(t, "m1"), store.StateRunning, "")
	})
}

func TestCancelByAMergedID(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, push("p1", "main", shaA))
		h.submit(t, push("p2", "main", shaB))
		b, err := h.s.Cancel(context.Background(), "p2")
		if err != nil || b.ID != "p1" {
			t.Fatalf("Cancel(p2) = %s, %v; want p1 cancelled", b.ID, err)
		}
		wantState(t, h.get(t, "p1"), store.StateCancelled, queue.ReasonCancelled)
	})
}

func TestRecover(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		run := func(id, image, task, uid string) {
			h.insert(t, store.Build{ID: id, Image: image, Environment: "lab", Kind: store.KindManual, Ref: "main",
				State: store.StateRunning, RequestedBy: "eric", Source: store.SourceAPI, CreatedAt: t0,
				StartedAt: &t0, TaskName: task, TaskUID: uid})
		}
		run("kept", "a", "task-kept", "uid-kept")
		run("stale", "f", "task-stale", "uid-earlier-attempt")
		run("lost", "b", "task-lost", "")
		run("renamed", "c", "task-renamed-1", "")
		run("unnamed", "d", "", "")
		run("uidless", "e", "task-uidless", "")
		h.submit(t, manual("queued", "tool", "lab"))
		now := h.clock.Advance(time.Minute)
		err := h.s.Recover(context.Background(), []queue.TaskRef{
			{BuildID: "kept", TaskName: "task-kept", TaskUID: "uid-kept"},
			{BuildID: "stale", TaskName: "task-stale", TaskUID: "uid-stale"},
			{BuildID: "renamed", TaskName: "task-renamed-0"},
			{BuildID: "unnamed", TaskName: "task-unnamed", TaskUID: "uid-unnamed"},
			{BuildID: "uidless", TaskName: "task-uidless", TaskUID: "uid-uidless"},
		})
		if err != nil {
			t.Fatal(err)
		}
		kept := h.get(t, "kept")
		wantState(t, kept, store.StateRunning, "")
		if kept.TaskUID != "uid-kept" {
			t.Fatalf("kept uid = %q, want uid-kept", kept.TaskUID)
		}
		if got := h.get(t, "stale"); got.State != store.StateRunning || got.TaskUID != "uid-stale" {
			t.Fatalf("stale = %s uid %q, want running with its Task's UID", got.State, got.TaskUID)
		}
		for _, id := range []string{"lost", "renamed"} {
			got := h.get(t, id)
			wantState(t, got, store.StateFailed, queue.ReasonTaskLost)
			wantTime(t, "finished_at", got.FinishedAt, now)
		}
		if got := h.get(t, "unnamed"); got.State != store.StateRunning || got.TaskName != "task-unnamed" ||
			got.TaskUID != "uid-unnamed" {
			t.Fatalf("unnamed = %s %q uid %q, want running and adopting its Task", got.State, got.TaskName, got.TaskUID)
		}
		if got := h.get(t, "uidless"); got.State != store.StateRunning || got.TaskName != "task-uidless" ||
			got.TaskUID != "uid-uidless" {
			t.Fatalf("uidless = %s %q uid %q, want running and adopting its Task's UID", got.State, got.TaskName, got.TaskUID)
		}
		wantState(t, h.get(t, "queued"), store.StateQueued, "")
	})
}
