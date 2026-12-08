package queue_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/queue/queuetest"
	"github.com/sperano/fonderie/internal/store"
)

func TestCancelOfABuildThatFinishedDuringStop(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		b := h.running(t, "m1")
		h.runner.OnStop = func(task string) {
			err := h.s.Completed(context.Background(), "m1", queue.Result{Status: queue.StatusSucceeded, TaskName: task})
			if err != nil {
				t.Errorf("Completed during Stop: %v", err)
			}
		}
		_, err := h.s.Cancel(context.Background(), "m1")
		if !errors.Is(err, queue.ErrNotCancellable) || err.Error() != "build is finished, it cannot be cancelled: m1 is succeeded" {
			t.Fatalf("Cancel = %v", err)
		}
		wantState(t, h.get(t, "m1"), store.StateSucceeded, "")
		if !slices.Equal(h.runner.Stopped, []string{b.TaskName}) {
			t.Fatalf("stopped = %v, want [%s]", h.runner.Stopped, b.TaskName)
		}
	})
}

func TestCancelOfABuildRetriedDuringStopCancelsTheRetry(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.runningHead(t, "p1", shaA)
		first := h.get(t, "p1").TaskName
		h.runner.OnStop = func(task string) {
			h.runner.OnStop = nil
			err := h.s.Completed(context.Background(), "p1", queue.Result{Status: queue.StatusFailed, TaskName: task, Reason: "x"})
			if err != nil {
				t.Errorf("Completed during Stop: %v", err)
			}
		}
		b, err := h.s.Cancel(context.Background(), "p1")
		if err != nil {
			t.Fatal(err)
		}
		if b.Attempt != 2 {
			t.Fatalf("cancelled attempt %d, want the retry (2)", b.Attempt)
		}
		wantState(t, h.get(t, "p1"), store.StateCancelled, queue.ReasonCancelled)
		if !slices.Equal(h.runner.Stopped, []string{first}) {
			t.Fatalf("stopped = %v, want [%s]", h.runner.Stopped, first)
		}
	})
}

func TestCancelOfABuildRetriedAndRestartedDuringStopStopsTheRetry(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.runningHead(t, "p1", shaA)
		first := h.get(t, "p1").TaskName
		h.runner.OnStop = func(task string) {
			h.runner.OnStop = nil
			err := h.s.Completed(context.Background(), "p1", queue.Result{Status: queue.StatusFailed, TaskName: task, Reason: "x"})
			if err != nil {
				t.Errorf("Completed during Stop: %v", err)
			}
			if err := h.s.Tick(context.Background(), h.clock.Advance(queue.DefaultRetryBaseDelay)); err != nil {
				t.Errorf("Tick during Stop: %v", err)
			}
		}
		b, err := h.s.Cancel(context.Background(), "p1")
		if err != nil {
			t.Fatal(err)
		}
		second := queuetest.TaskName("p1", 2)
		if b.Attempt != 2 || b.TaskName != second {
			t.Fatalf("cancelled attempt %d task %q, want the restarted retry (2, %s)", b.Attempt, b.TaskName, second)
		}
		wantState(t, h.get(t, "p1"), store.StateCancelled, queue.ReasonCancelled)
		if want := []string{first, second}; !slices.Equal(h.runner.Stopped, want) {
			t.Fatalf("stopped = %v, want %v", h.runner.Stopped, want)
		}
	})
}

func TestCancelByOfABuildRetriedDuringStopRecordsWhoOnTheRetry(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.runningHead(t, "p1", shaA)
		h.runner.OnStop = func(task string) {
			h.runner.OnStop = nil
			err := h.s.Completed(context.Background(), "p1", queue.Result{Status: queue.StatusFailed, TaskName: task, Reason: "x"})
			if err != nil {
				t.Errorf("Completed during Stop: %v", err)
			}
		}
		b, err := h.s.CancelBy(context.Background(), "p1", "eric")
		if err != nil {
			t.Fatal(err)
		}
		if b.Attempt != 2 || b.CancelledBy != "eric" {
			t.Fatalf("cancelled attempt %d by %q, want the retry (2) by eric", b.Attempt, b.CancelledBy)
		}
		if got := h.get(t, "p1"); got.State != store.StateCancelled || got.CancelledBy != "eric" {
			t.Fatalf("stored %s by %q, want cancelled by eric", got.State, got.CancelledBy)
		}
	})
}
