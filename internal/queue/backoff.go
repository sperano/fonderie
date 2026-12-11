package queue

import "time"

// FailureRegistryRateLimited is the runner's failureClass for a registry
// that refused a manifest check with 429; its RetryAfter is the
// registry's Retry-After.
const FailureRegistryRateLimited = "registry-rate-limited"

// The default Backoff: a failed first attempt waits a minute, each later
// one twice the one before, never more than half an hour.
const (
	DefaultRetryBaseDelay = time.Minute
	DefaultRetryMaxDelay  = 30 * time.Minute
)

// DefaultBackoff is the Backoff of a Scheduler made without WithBackoff.
var DefaultBackoff = Backoff{Base: DefaultRetryBaseDelay, Max: DefaultRetryMaxDelay}

// Backoff is how long a failed branch-head build waits before its next
// attempt: Base after attempt 1, doubled for each later attempt, capped at
// Max.
type Backoff struct {
	Base, Max time.Duration
}

// Delay is the wait before the attempt after failed attempt attempt (1 or
// more). result's RetryAfter lengthens it, up to Max, when result is a
// registry rate limit; a failure of any other class, or of none, waits the
// exponential delay alone, and so does a rate limit without a RetryAfter.
func (b Backoff) Delay(attempt int, result Result) time.Duration {
	d := b.Base
	for i := 1; i < attempt && d < b.Max; i++ {
		if d > b.Max/2 {
			d = b.Max // doubling would pass Max, or overflow
		} else {
			d *= 2
		}
	}
	if result.FailureClass == FailureRegistryRateLimited && result.RetryAfter != nil && *result.RetryAfter > d {
		d = *result.RetryAfter
	}
	return min(d, b.Max)
}

// Option configures New.
type Option func(*Scheduler)

// WithBackoff sets the retry Backoff (DefaultBackoff without it): Base
// and Max positive, Max not below Base (config.Load checks them).
func WithBackoff(b Backoff) Option {
	return func(s *Scheduler) { s.backoff = b }
}

// DefaultMaxRunning is how many builds run at once, across every key, in a
// Scheduler made without WithMaxRunning.
const DefaultMaxRunning = 3

// WithMaxRunning sets how many builds may run at once across every key
// (DefaultMaxRunning without it): n positive (config.Load checks it). A
// lower n does not stop builds already running; it starts no new one
// until fewer than n run.
func WithMaxRunning(n int) Option {
	return func(s *Scheduler) { s.maxRunning = n }
}
