package queue_test

import (
	"math"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/queue"
)

func after(d time.Duration) *time.Duration { return &d }

func TestBackoffDelay(t *testing.T) {
	b := queue.Backoff{Base: time.Minute, Max: 10 * time.Minute}
	limited := func(d *time.Duration) queue.Result {
		return queue.Result{FailureClass: queue.FailureRegistryRateLimited, RetryAfter: d}
	}
	cases := []struct {
		name    string
		attempt int
		result  queue.Result
		want    time.Duration
	}{
		{"first failure waits the base", 1, queue.Result{}, time.Minute},
		{"second doubles", 2, queue.Result{}, 2 * time.Minute},
		{"third doubles again", 3, queue.Result{}, 4 * time.Minute},
		{"fourth doubles again", 4, queue.Result{}, 8 * time.Minute},
		{"fifth is capped", 5, queue.Result{}, 10 * time.Minute},
		{"a huge attempt stays capped", math.MaxInt, queue.Result{}, 10 * time.Minute},
		{"a longer registry delay wins", 1, limited(after(3 * time.Minute)), 3 * time.Minute},
		{"a shorter registry delay keeps the backoff", 3, limited(after(30 * time.Second)), 4 * time.Minute},
		{"a zero registry delay keeps the backoff", 1, limited(after(0)), time.Minute},
		{"a registry delay past the cap is capped", 1, limited(after(time.Hour)), 10 * time.Minute},
		{"a rate limit without a delay waits the backoff", 2, limited(nil), 2 * time.Minute},
		{"another class's delay is ignored", 1,
			queue.Result{FailureClass: "registry-unreachable", RetryAfter: after(5 * time.Minute)}, time.Minute},
		{"a delay without a class is ignored", 1, queue.Result{RetryAfter: after(5 * time.Minute)}, time.Minute},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := b.Delay(c.attempt, c.result); got != c.want {
				t.Fatalf("Delay(%d) = %s, want %s", c.attempt, got, c.want)
			}
		})
	}
}

func TestBackoffDelayNeverOverflowsNearTheLargestMax(t *testing.T) {
	b := queue.Backoff{Base: math.MaxInt64/2 + 1, Max: math.MaxInt64}
	if got := b.Delay(2, queue.Result{}); got != math.MaxInt64 {
		t.Fatalf("Delay = %d, want the max %d", got, int64(math.MaxInt64))
	}
}

func TestDefaultBackoff(t *testing.T) {
	want := queue.Backoff{Base: time.Minute, Max: 30 * time.Minute}
	if queue.DefaultBackoff != want {
		t.Fatalf("DefaultBackoff = %+v, want %+v", queue.DefaultBackoff, want)
	}
}
