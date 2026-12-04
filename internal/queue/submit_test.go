package queue_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
)

func TestSubmitManualIsDueAtOnce(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		b, outcome, err := h.s.Submit(context.Background(), manual("m1", "tool", "lab"))
		if err != nil || outcome != queue.OutcomeCreated {
			t.Fatalf("Submit = %v, %v; want created", outcome, err)
		}
		got := h.get(t, "m1")
		wantState(t, got, store.StateQueued, "")
		wantNil(t, "not_before", got.NotBefore)
		wantNil(t, "first_seen_at", got.FirstSeenAt)
		if !got.CreatedAt.Equal(t0) || got.Attempt != 1 || got.Ref != "main" || b.ID != "m1" {
			t.Fatalf("row = %+v, want created at t0, attempt 1, ref main", got)
		}
	})
}

func TestSubmitAnExistingIDReturnsItsRow(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		first := h.submit(t, manual("m1", "tool", "lab"))
		h.clock.Advance(time.Minute)
		again := manual("m1", "tool", "lab")
		again.Ref = "dev"
		b, outcome, err := h.s.Submit(context.Background(), again)
		if err != nil || outcome != queue.OutcomeExisting {
			t.Fatalf("Submit = %v, %v; want existing", outcome, err)
		}
		if b.Ref != first.Ref || !b.CreatedAt.Equal(first.CreatedAt) {
			t.Fatalf("returned %+v, want the first row", b)
		}
		if got := h.activeIDs(t); !reflect.DeepEqual(got, []string{"m1"}) {
			t.Fatalf("active = %v, want [m1]", got)
		}
	})
}

func TestSubmitManualIsNeverMerged(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, manual("m1", "app", "prod"))
		h.clock.Advance(time.Second)
		h.submit(t, manual("m2", "app", "prod"))
		if got := h.activeIDs(t); !reflect.DeepEqual(got, []string{"m1", "m2"}) {
			t.Fatalf("active = %v, want [m1 m2]", got)
		}
	})
}

func TestSubmitRefuses(t *testing.T) {
	cases := []struct {
		name   string
		edit   func(*queue.Request)
		target error
		msg    string
	}{
		{"unknown image", func(r *queue.Request) { r.Image = "nope" }, catalog.ErrUnknownImage, `unknown image "nope"`},
		{"wrong environment", func(r *queue.Request) { r.Environment = "lab" }, catalog.ErrWrongEnvironment,
			`wrong environment: image "app" is built for "prod", not "lab"`},
		{"unknown kind", func(r *queue.Request) { r.Kind = "nightly" }, queue.ErrInvalidRequest,
			`invalid build request p1: unknown kind "nightly"`},
		{"manual without ref", func(r *queue.Request) { r.Kind, r.Ref = store.KindManual, "" }, queue.ErrInvalidRequest,
			"invalid build request p1: a manual build needs a ref"},
		{"head without sha", func(r *queue.Request) { r.SHA = "" }, queue.ErrInvalidRequest,
			"invalid build request p1: a branch-head build needs a branch and a sha"},
		{"head without branch", func(r *queue.Request) { r.Branch = "" }, queue.ErrInvalidRequest,
			"invalid build request p1: a branch-head build needs a branch and a sha"},
		{"head ref not its sha", func(r *queue.Request) { r.Ref = shaB }, queue.ErrInvalidRequest,
			"invalid build request p1: a branch-head build's ref is its sha"},
		{"head of an image without onPush", func(r *queue.Request) { r.Image, r.Environment = "tool", "lab" },
			queue.ErrInvalidRequest, `invalid build request p1: image "tool" has no push automation`},
		{"head of another branch", func(r *queue.Request) { r.Branch = "feature" }, queue.ErrInvalidRequest,
			`invalid build request p1: branch "feature" is not one of image "app"'s onPush branches`},
		{"invalid id", func(r *queue.Request) { r.ID = "P_1" }, store.ErrInvalid,
			`invalid build: id "P_1" must be 1 to 30 of [a-z0-9-], starting and ending with a letter or digit`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eachStore(t, func(t *testing.T, h *harness) {
				r := push("p1", "main", shaA)
				tc.edit(&r)
				_, _, err := h.s.Submit(context.Background(), r)
				if !errors.Is(err, tc.target) || err.Error() != tc.msg {
					t.Fatalf("err = %v, want %q", err, tc.msg)
				}
				if got := h.activeIDs(t); len(got) != 0 {
					t.Fatalf("active = %v, want none", got)
				}
			})
		})
	}
}

// occupy runs the manual build m0 of image's prod queue, so that a push
// queues behind it.
func (h *harness) occupy(t *testing.T, image string) {
	t.Helper()
	h.submit(t, manual("m0", image, "prod"))
	h.tick(t)
	wantState(t, h.get(t, "m0"), store.StateRunning, "")
}

func TestSubmitBranchHeadFirstInItsQueueIsDueAtOnce(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		// A running build of another key does not count.
		h.submit(t, manual("o1", "tool", "lab"))
		h.tick(t)
		h.submit(t, push("p1", "main", shaA))
		got := h.get(t, "p1")
		wantState(t, got, store.StateQueued, "")
		wantTime(t, "not_before", got.NotBefore, t0)
		wantTime(t, "first_seen_at", got.FirstSeenAt, t0)
		if got.Ref != shaA || got.SHA != shaA || got.Branch != "main" || got.MergedIDs != nil {
			t.Fatalf("row = %+v, want ref and sha %s on main, no merged ids", got, shaA)
		}
		h.passChecks(shaA)
		h.tick(t)
		wantState(t, h.get(t, "p1"), store.StateRunning, "")
	})
}

func TestSubmitBranchHeadBehindARunningBuildWaitsTheQuietWindow(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.occupy(t, "app")
		h.submit(t, push("p1", "main", shaA))
		got := h.get(t, "p1")
		wantState(t, got, store.StateQueued, "")
		wantTime(t, "not_before", got.NotBefore, t0.Add(quiet))
		wantTime(t, "first_seen_at", got.FirstSeenAt, t0)
	})
}

func TestSubmitBranchHeadBehindAPendingBuildWaitsTheQuietWindow(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, manual("m1", "app", "prod"))
		h.clock.Advance(time.Second)
		h.submit(t, push("p1", "main", shaA))
		wantTime(t, "not_before", h.get(t, "p1").NotBefore, t0.Add(time.Second+quiet))
	})
}

func TestANewHeadMergedIntoTheFirstRowKeepsItDueAtOnce(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, push("p1", "main", shaA))
		h.clock.Advance(time.Second)
		_, outcome, err := h.s.Submit(context.Background(), push("p2", "main", shaB))
		if err != nil || outcome != queue.OutcomeMerged {
			t.Fatalf("Submit = %v, %v; want merged", outcome, err)
		}
		got := h.get(t, "p1")
		if got.SHA != shaB {
			t.Fatalf("sha = %s, want %s", got.SHA, shaB)
		}
		wantTime(t, "not_before", got.NotBefore, t0.Add(time.Second))
	})
}

func TestANewHeadMergedIntoTheFirstRowIgnoresALaterPendingBuild(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, push("p1", "main", shaA))
		h.clock.Advance(time.Second)
		h.submit(t, manual("m1", "app", "prod"))
		h.clock.Advance(time.Second)
		h.submit(t, push("p2", "main", shaB))
		got := h.get(t, "p1")
		if got.SHA != shaB {
			t.Fatalf("sha = %s, want %s", got.SHA, shaB)
		}
		wantTime(t, "not_before", got.NotBefore, t0.Add(2*time.Second))
	})
}

func TestANewHeadMergedOnceTheRowIsFirstIsDueAtOnce(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.occupy(t, "app")
		h.submit(t, push("p1", "main", shaA))
		h.complete(t, "m0", queue.StatusSucceeded, "")
		h.clock.Advance(time.Second)
		h.submit(t, push("p2", "main", shaB))
		wantTime(t, "not_before", h.get(t, "p1").NotBefore, t0.Add(time.Second))
	})
}

func TestANewHeadMergedBehindALaterRunningBuildWaitsTheQuietWindow(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, push("p1", "main", shaA))
		h.tick(t)
		wantState(t, h.get(t, "p1"), store.StateWaiting, "missing required checks: lint, test")
		h.clock.Advance(time.Second)
		h.submit(t, manual("m1", "app", "prod"))
		h.tick(t)
		wantState(t, h.get(t, "m1"), store.StateRunning, "")
		h.clock.Advance(time.Second)
		h.submit(t, push("p2", "main", shaB))
		got := h.get(t, "p1")
		wantState(t, got, store.StateQueued, "")
		wantTime(t, "not_before", got.NotBefore, t0.Add(2*time.Second+quiet))
	})
}

func TestSubmitBranchHeadUsesTheCatalogueDefaults(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.occupy(t, "plain")
		r := push("p1", "main", shaA)
		r.Image = "plain"
		h.submit(t, r)
		wantTime(t, "not_before", h.get(t, "p1").NotBefore, t0.Add(catalog.DefaultQuietSeconds*time.Second))
		// A newer head just before the cap would quiet past it.
		h.clock.Advance(catalog.DefaultMaxWaitSeconds*time.Second - time.Second)
		r.ID, r.SHA = "p2", shaB
		h.submit(t, r)
		wantTime(t, "capped not_before", h.get(t, "p1").NotBefore, t0.Add(catalog.DefaultMaxWaitSeconds*time.Second))
	})
}

func TestTwoPushesASecondApartMakeOneRow(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.occupy(t, "app")
		h.submit(t, push("p1", "main", shaA))
		h.clock.Advance(time.Second)
		b, outcome, err := h.s.Submit(context.Background(), push("p2", "main", shaB))
		if err != nil || outcome != queue.OutcomeMerged || b.ID != "p1" {
			t.Fatalf("Submit = %s %v, %v; want p1 merged", b.ID, outcome, err)
		}
		got := h.get(t, "p1")
		if got.SHA != shaB || got.Ref != shaB || !reflect.DeepEqual(got.MergedIDs, []string{"p2"}) {
			t.Fatalf("row = %+v, want sha %s and merged [p2]", got, shaB)
		}
		wantTime(t, "not_before", got.NotBefore, t0.Add(time.Second+quiet))
		wantTime(t, "first_seen_at", got.FirstSeenAt, t0)
		if active := h.activeIDs(t); !reflect.DeepEqual(active, []string{"m0", "p1"}) {
			t.Fatalf("active = %v, want [m0 p1]", active)
		}
		if merged := h.get(t, "p2"); merged.ID != "p1" {
			t.Fatalf("Get(p2) = %s, want the row that merged it", merged.ID)
		}
	})
}

func TestMaxWaitCapsTheQuietWindow(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.occupy(t, "app")
		const step = 50 * time.Second
		shas := []string{shaA, shaB, shaC, shaA[:39] + "d"}
		for i, sha := range shas {
			if i > 0 {
				h.clock.Advance(step)
			}
			h.submit(t, push(fmt.Sprintf("p%d", i+1), "main", sha))
		}
		// The last push at 150 s would quiet until 210 s; the cap is 180 s.
		got := h.get(t, "p1")
		wantTime(t, "not_before", got.NotBefore, t0.Add(maxWait))
		if !reflect.DeepEqual(got.MergedIDs, []string{"p2", "p3", "p4"}) {
			t.Fatalf("merged = %v", got.MergedIDs)
		}
	})
}

func TestSubmitTheSameSHAOnlyRecordsTheID(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.occupy(t, "app")
		h.submit(t, push("p1", "main", shaA))
		h.clock.Advance(30 * time.Second)
		b, outcome, err := h.s.Submit(context.Background(), push("r1", "main", shaA))
		if err != nil || outcome != queue.OutcomeMerged {
			t.Fatalf("Submit = %v, %v; want merged", outcome, err)
		}
		got := h.get(t, "p1")
		wantTime(t, "not_before", got.NotBefore, t0.Add(quiet))
		if !reflect.DeepEqual(got.MergedIDs, []string{"r1"}) || !reflect.DeepEqual(b.MergedIDs, got.MergedIDs) {
			t.Fatalf("merged = %v (returned %v), want [r1]", got.MergedIDs, b.MergedIDs)
		}
	})
}

func TestAnOlderRequestNeverMovesTheRowBack(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.occupy(t, "app")
		h.submit(t, push("p1", "main", shaA))
		h.clock.Advance(time.Second)
		h.submit(t, push("p2", "main", shaB))
		h.clock.Advance(time.Second)
		// A redelivery of either earlier push changes nothing.
		for _, id := range []string{"p1", "p2"} {
			_, outcome, err := h.s.Submit(context.Background(), push(id, "main", shaA))
			if err != nil || outcome != queue.OutcomeExisting {
				t.Fatalf("redeliver %s = %v, %v; want existing", id, outcome, err)
			}
		}
		got := h.get(t, "p1")
		if got.SHA != shaB || !reflect.DeepEqual(got.MergedIDs, []string{"p2"}) {
			t.Fatalf("row = sha %s merged %v, want %s [p2]", got.SHA, got.MergedIDs, shaB)
		}
		wantTime(t, "not_before", got.NotBefore, t0.Add(time.Second+quiet))
	})
}

func TestBranchesQueueSeparately(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, push("p1", "main", shaA))
		h.clock.Advance(time.Second)
		h.submit(t, push("p2", "dev", shaB))
		if got := h.activeIDs(t); !reflect.DeepEqual(got, []string{"p1", "p2"}) {
			t.Fatalf("active = %v, want [p1 p2]", got)
		}
	})
}

func TestANewHeadPutsAWaitingRowBackInTheQueue(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, push("p1", "main", shaA))
		h.clock.Advance(quiet)
		h.tick(t)
		wantState(t, h.get(t, "p1"), store.StateWaiting, "missing required checks: lint, test")
		h.submit(t, push("p2", "main", shaB))
		got := h.get(t, "p1")
		wantState(t, got, store.StateQueued, "")
		if got.SHA != shaB {
			t.Fatalf("sha = %s, want %s", got.SHA, shaB)
		}
	})
}

func TestAPushDuringARunningBuildQueuesOneRowStartedAfterCompleted(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.passChecks(shaA)
		h.passChecks(shaB)
		h.submit(t, push("p1", "main", shaA))
		h.clock.Advance(quiet)
		h.tick(t)
		wantState(t, h.get(t, "p1"), store.StateRunning, "")
		h.submit(t, push("p2", "main", shaB))
		h.clock.Advance(time.Second)
		h.submit(t, push("p3", "main", shaC))
		h.passChecks(shaC)
		h.clock.Advance(quiet)
		h.tick(t)
		if got := h.runner.StartedIDs(); !slices.Equal(got, []string{"p1"}) {
			t.Fatalf("started = %v while p1 runs, want [p1]", got)
		}
		pending := h.get(t, "p2")
		if pending.SHA != shaC || !reflect.DeepEqual(pending.MergedIDs, []string{"p3"}) {
			t.Fatalf("pending = %+v, want one row at %s", pending, shaC)
		}
		h.complete(t, "p1", queue.StatusSucceeded, "")
		h.tick(t)
		if got := h.runner.StartedIDs(); !slices.Equal(got, []string{"p1", "p2"}) {
			t.Fatalf("started = %v, want [p1 p2]", got)
		}
	})
}

func TestSubmitBranchHeadAcceptsItsSHAAsRef(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		r := push("p1", "main", shaA)
		r.Ref = shaA
		h.submit(t, r)
		if got := h.get(t, "p1"); got.Ref != shaA || got.SHA != shaA {
			t.Fatalf("ref %q sha %q, want both %s", got.Ref, got.SHA, shaA)
		}
	})
}

func TestAPushOfAnotherKeyIsNotMerged(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, push("p1", "main", shaA))
		other := push("o1", "main", shaB)
		other.Image = "plain"
		_, outcome, err := h.s.Submit(context.Background(), other)
		if err != nil || outcome != queue.OutcomeCreated {
			t.Fatalf("Submit(o1) = %v, %v; want created", outcome, err)
		}
		if got := h.activeIDs(t); !slices.Equal(got, []string{"o1", "p1"}) {
			t.Fatalf("active = %v, want p1 and o1", got)
		}
		if got := h.get(t, "p1"); got.SHA != shaA || got.MergedIDs != nil {
			t.Fatalf("p1 sha %s merged %v, want %s and none", got.SHA, got.MergedIDs, shaA)
		}
	})
}

func TestANewHeadMergedIntoARetryStartsAtAttemptOne(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.runningHead(t, "p1", shaA)
		h.complete(t, "p1", queue.StatusFailed, "x")
		if got := h.get(t, "p1"); got.Attempt != 2 {
			t.Fatalf("setup: attempt %d, want 2", got.Attempt)
		}
		h.submit(t, push("p2", "main", shaB))
		got := h.get(t, "p1")
		wantState(t, got, store.StateQueued, "")
		if got.Attempt != 1 || got.SHA != shaB {
			t.Fatalf("attempt %d sha %s, want 1 at %s", got.Attempt, got.SHA, shaB)
		}
		h.passChecks(shaB)
		h.clock.Advance(quiet)
		h.tick(t)
		h.complete(t, "p1", queue.StatusFailed, "y")
		wantState(t, h.get(t, "p1"), store.StateQueued, "attempt 1 failed: y")
	})
}
