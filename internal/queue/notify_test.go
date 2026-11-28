package queue_test

import (
	"context"
	"testing"

	"github.com/sperano/fonderie/internal/store"
)

// signalled reports whether ch holds a signal, taking it.
func signalled(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestSubscribeSignalsEveryWrite(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		changed, unsubscribe := h.s.Subscribe()
		defer unsubscribe()
		steps := []struct {
			name string
			do   func()
		}{
			{"submit", func() { h.submit(t, manual("m1", "tool", "lab")) }},
			{"start", func() { h.tick(t) }},
			{"end", func() { h.complete(t, "m1", "succeeded", "") }},
			{"submit again", func() { h.submit(t, manual("m2", "tool", "lab")) }},
			{"cancel", func() {
				if _, err := h.s.Cancel(context.Background(), "m2"); err != nil {
					t.Fatal(err)
				}
			}},
		}
		for _, step := range steps {
			step.do()
			if !signalled(changed) {
				t.Fatalf("no signal after %s", step.name)
			}
		}
	})
}

func TestSubscribeDoesNotSignalWithoutAWrite(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, manual("m1", "tool", "lab"))
		changed, unsubscribe := h.s.Subscribe()
		defer unsubscribe()
		h.submit(t, manual("m1", "tool", "lab")) // a known id: nothing written
		if _, _, err := h.s.Submit(context.Background(), manual("m2", "nope", "lab")); err == nil {
			t.Fatal("Submit of an unknown image succeeded")
		}
		if _, err := h.s.Snapshot(context.Background()); err != nil {
			t.Fatal(err)
		}
		if signalled(changed) {
			t.Fatal("a signal without a write")
		}
	})
}

func TestSubscribeFoldsChangesIntoOneSignal(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		changed, unsubscribe := h.s.Subscribe()
		defer unsubscribe()
		h.submit(t, manual("m1", "tool", "lab"))
		h.submit(t, manual("m2", "tool", "lab"))
		if !signalled(changed) {
			t.Fatal("no signal after two submits")
		}
		if signalled(changed) {
			t.Fatal("a second signal pending: want the changes folded into one")
		}
	})
}

func TestSubscribeSignalsEverySubscriberUntilItLeaves(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		first, leave := h.s.Subscribe()
		second, unsubscribe := h.s.Subscribe()
		defer unsubscribe()
		h.submit(t, manual("m1", "tool", "lab"))
		if !signalled(first) || !signalled(second) {
			t.Fatal("a subscriber missed the submit")
		}
		leave()
		h.submit(t, manual("m2", "tool", "lab"))
		if signalled(first) {
			t.Fatal("signal after unsubscribing")
		}
		if !signalled(second) {
			t.Fatal("the remaining subscriber missed the submit")
		}
	})
}

func TestCancelByRecordsWhoCancelled(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		running := h.running(t, "m2")
		h.submit(t, manual("m1", "tool", "lab")) // queued behind m2
		for _, id := range []string{"m1", running.ID} {
			b, err := h.s.CancelBy(context.Background(), id, "eric")
			if err != nil {
				t.Fatalf("CancelBy(%s): %v", id, err)
			}
			if b.CancelledBy != "eric" || h.get(t, id).CancelledBy != "eric" {
				t.Fatalf("%s: cancelled by %q (stored %q), want eric", id, b.CancelledBy, h.get(t, id).CancelledBy)
			}
			wantState(t, h.get(t, id), store.StateCancelled, "cancelled")
		}
	})
}

func TestCancelRecordsNoCanceller(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, manual("m1", "tool", "lab"))
		b, err := h.s.Cancel(context.Background(), "m1")
		if err != nil {
			t.Fatal(err)
		}
		if b.CancelledBy != "" || h.get(t, "m1").CancelledBy != "" {
			t.Fatalf("cancelled by %q, want empty", b.CancelledBy)
		}
	})
}
