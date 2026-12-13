package queue_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
)

// promoteLimited is the reason of a promote GitHub rate-limited.
const promoteLimited = "promote: 403 API rate limit exceeded"

// githubLimited is a GitHub rate-limit failure resetting at reset.
func githubLimited(reset time.Time) queue.Result {
	return queue.Result{Reason: promoteLimited, FailureClass: queue.FailureGitHubRateLimited,
		RateLimitResetAt: &reset, RetryAfter: after(time.Hour)}
}

// limitedReason is the reason of a retry after attempt, rate limited and
// retried at retryAt.
func limitedReason(attempt int, retryAt time.Time) string {
	return fmt.Sprintf("attempt %d rate limited by GitHub, retrying at %s: %s",
		attempt, retryAt.UTC().Format(time.RFC3339), promoteLimited)
}

func wantRateLimited(t *testing.T, b store.Build, n int) {
	t.Helper()
	if b.RateLimitedAttempts != n {
		t.Fatalf("%s rate-limited attempts = %d, want %d", b.ID, b.RateLimitedAttempts, n)
	}
}

func TestAGitHubRateLimitRetriesAtItsResetWithoutUsingAnAttempt(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, plainPush("p1", shaA))
		h.tick(t)
		limited := plainAttempts + 1
		for attempt := 1; attempt <= limited; attempt++ {
			reset := h.clock.Now().Add(17 * time.Minute)
			h.fail(t, "p1", githubLimited(reset))
			got := h.get(t, "p1")
			wantState(t, got, store.StateQueued, limitedReason(attempt, reset.Add(queue.GitHubRateLimitMargin)))
			wantRateLimited(t, got, attempt)
			h.wantRetryAt(t, "p1", attempt+1, reset.Add(queue.GitHubRateLimitMargin))
		}
		// The counted failures back off from the first and exhaust at
		// maxAttempts, as if no rate limit had come first.
		h.fail(t, "p1", queue.Result{Reason: "bake failed"})
		h.wantRetryAt(t, "p1", limited+2, h.clock.Now().Add(queue.DefaultRetryBaseDelay))
		h.fail(t, "p1", queue.Result{Reason: "bake failed"})
		h.wantRetryAt(t, "p1", limited+plainAttempts, h.clock.Now().Add(2*queue.DefaultRetryBaseDelay))
		h.fail(t, "p1", queue.Result{Reason: "bake failed"})
		got := h.get(t, "p1")
		wantState(t, got, store.StateFailed, queue.ReasonRetryExhausted)
		wantRateLimited(t, got, limited)
	})
}

func TestAGitHubRateLimitAfterCountedFailuresIsStillRetried(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, plainPush("p1", shaA))
		h.tick(t)
		for attempt := 1; attempt < plainAttempts; attempt++ {
			h.fail(t, "p1", queue.Result{Reason: "bake failed"})
			h.clock.Advance(time.Hour)
			h.tick(t)
		}
		reset := h.clock.Now().Add(time.Minute)
		h.fail(t, "p1", githubLimited(reset))
		wantState(t, h.get(t, "p1"), store.StateQueued, limitedReason(plainAttempts, reset.Add(queue.GitHubRateLimitMargin)))
		h.wantRetryAt(t, "p1", plainAttempts+1, reset.Add(queue.GitHubRateLimitMargin))
		h.fail(t, "p1", queue.Result{Reason: "bake failed"})
		wantState(t, h.get(t, "p1"), store.StateFailed, queue.ReasonRetryExhausted)
	})
}

func TestAGitHubRateLimitWhoseResetIsPastRetriesAtOnce(t *testing.T) {
	for name, ago := range map[string]time.Duration{"now": 0, "past": time.Minute} {
		t.Run(name, func(t *testing.T) {
			eachStore(t, func(t *testing.T, h *harness) {
				h.submit(t, plainPush("p1", shaA))
				h.tick(t)
				reset := h.clock.Now().Add(-ago)
				h.fail(t, "p1", githubLimited(reset))
				got := h.get(t, "p1")
				wantState(t, got, store.StateQueued, limitedReason(1, h.clock.Now()))
				wantTime(t, "not_before", got.NotBefore, h.clock.Now())
				wantRateLimited(t, got, 1)
				h.tick(t)
				if got := h.get(t, "p1"); got.State != store.StateRunning || got.Attempt != 2 {
					t.Fatalf("p1 = %s attempt %d, want attempt 2 running at once", got.State, got.Attempt)
				}
			})
		})
	}
}

func TestAGitHubRateLimitWaitIsCapped(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, plainPush("p1", shaA))
		h.tick(t)
		reset := h.clock.Now().Add(5 * time.Hour)
		h.fail(t, "p1", githubLimited(reset))
		capped := h.clock.Now().Add(queue.GitHubRateLimitMaxWait)
		wantState(t, h.get(t, "p1"), store.StateQueued, limitedReason(1, capped))
		h.wantRetryAt(t, "p1", 2, capped)
	})
}

func TestAGitHubRateLimitWithoutResetAtWaitsItsRetryAfter(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, plainPush("p1", shaA))
		h.tick(t)
		reset := h.clock.Now().Add(10 * time.Minute)
		h.fail(t, "p1", queue.Result{Reason: promoteLimited, FailureClass: queue.FailureGitHubRateLimited,
			RetryAfter: after(10 * time.Minute)})
		got := h.get(t, "p1")
		wantState(t, got, store.StateQueued, limitedReason(1, reset.Add(queue.GitHubRateLimitMargin)))
		wantRateLimited(t, got, 1)
		h.wantRetryAt(t, "p1", 2, reset.Add(queue.GitHubRateLimitMargin))
	})
}

func TestAGitHubRateLimitWithoutAResetIsAPlainFailure(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, plainPush("p1", shaA))
		h.tick(t)
		h.fail(t, "p1", queue.Result{Reason: promoteLimited, FailureClass: queue.FailureGitHubRateLimited})
		got := h.get(t, "p1")
		wantState(t, got, store.StateQueued, "attempt 1 failed: "+promoteLimited)
		wantRateLimited(t, got, 0)
		h.wantRetryAt(t, "p1", 2, h.clock.Now().Add(queue.DefaultRetryBaseDelay))
	})
}

func TestAResetOfAnotherClassIsIgnored(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, plainPush("p1", shaA))
		h.tick(t)
		reset := h.clock.Now().Add(10 * time.Minute)
		h.fail(t, "p1", queue.Result{Reason: "bake failed", RateLimitResetAt: &reset})
		got := h.get(t, "p1")
		wantState(t, got, store.StateQueued, "attempt 1 failed: bake failed")
		wantRateLimited(t, got, 0)
		h.wantRetryAt(t, "p1", 2, h.clock.Now().Add(queue.DefaultRetryBaseDelay))
	})
}

func TestAGitHubRateLimitedHeadIsNotRetriedWhenANewerHeadIsPending(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.runningHead(t, "p1", shaA)
		h.passChecks(shaB)
		h.submit(t, push("p2", "main", shaB))
		h.fail(t, "p1", githubLimited(h.clock.Now().Add(time.Minute)))
		got := h.get(t, "p1")
		wantState(t, got, store.StateFailed, promoteLimited)
		wantRateLimited(t, got, 0)
	})
}

func TestAGitHubRateLimitedManualBuildIsNotRetried(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.running(t, "m1")
		h.fail(t, "m1", githubLimited(h.clock.Now().Add(time.Minute)))
		got := h.get(t, "m1")
		wantState(t, got, store.StateFailed, promoteLimited)
		wantNil(t, "not_before", got.NotBefore)
	})
}

func TestANewHeadMergedIntoARateLimitedRetryClearsItsRateLimitedAttempts(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.runningHead(t, "p1", shaA)
		h.fail(t, "p1", githubLimited(h.clock.Now().Add(time.Minute)))
		wantRateLimited(t, h.get(t, "p1"), 1)
		h.submit(t, push("p2", "main", shaB))
		got := h.get(t, "p1")
		wantState(t, got, store.StateQueued, "")
		wantRateLimited(t, got, 0)
		if got.Attempt != 1 || got.SHA != shaB {
			t.Fatalf("attempt %d sha %s, want 1 at %s", got.Attempt, got.SHA, shaB)
		}
	})
}
