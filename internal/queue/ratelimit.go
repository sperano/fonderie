package queue

import (
	"fmt"
	"time"

	"github.com/sperano/fonderie/internal/store"
)

// FailureGitHubRateLimited is the runner's failureClass for a GitHub API
// call refused for a rate limit (the pin PR at promote, on the App
// installation Gordon and every agent share); its RateLimitResetAt is when
// the limit resets.
const FailureGitHubRateLimited = "github-rate-limited"

// GitHubRateLimitMargin is waited past a GitHub rate limit's reset before
// the retry, so a clock a little behind GitHub's does not retry early.
const GitHubRateLimitMargin = 15 * time.Second

// GitHubRateLimitMaxWait caps the wait for a GitHub rate limit's reset: the
// primary limit's window is one hour, so a later reset is malformed.
const GitHubRateLimitMaxWait = 2 * time.Hour

// GitHubRateLimitReasonFormat is a retried build's reason after an attempt
// GitHub rate-limited: the attempt, its retry time (githubRetryAt, the
// build's NotBefore) in RFC 3339 UTC, the runner's reason.
const GitHubRateLimitReasonFormat = "attempt %d rate limited by GitHub, retrying at %s: %s"

// githubReset is when the GitHub rate limit that failed result resets:
// its RateLimitResetAt, else now plus its RetryAfter. ok is false when
// result is no GitHub rate limit or says neither.
func githubReset(result Result, now time.Time) (time.Time, bool) {
	switch {
	case result.FailureClass != FailureGitHubRateLimited:
		return time.Time{}, false
	case result.RateLimitResetAt != nil:
		return *result.RateLimitResetAt, true
	case result.RetryAfter != nil:
		return now.Add(*result.RetryAfter), true
	}
	return time.Time{}, false
}

// githubRetryAt is when to retry after a GitHub rate limit resetting at
// reset: now when the reset is not after now, else the reset plus
// GitHubRateLimitMargin, never later than now plus GitHubRateLimitMaxWait.
func githubRetryAt(reset, now time.Time) time.Time {
	if !reset.After(now) {
		return now
	}
	return minTime(reset.Add(GitHubRateLimitMargin), now.Add(GitHubRateLimitMaxWait))
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// rateLimitedRetry queues b's next attempt for the same SHA after GitHub
// rate-limited it, due at githubRetryAt: the attempt number moves on (its
// Task needs a name of its own) but the attempt is counted as rate
// limited, so it does not count against maxAttempts.
func rateLimitedRetry(b store.Build, result Result, reset, now time.Time) store.Build {
	retry := queuedRetry(b)
	retry.RateLimitedAttempts = b.RateLimitedAttempts + 1
	at := githubRetryAt(reset, now)
	retry.Reason = fmt.Sprintf(GitHubRateLimitReasonFormat, b.Attempt, at.UTC().Format(time.RFC3339), result.Reason)
	retry.NotBefore = ptr(at)
	return retry
}

// queuedRetry is b queued again for its next attempt, its Task and run
// cleared.
func queuedRetry(b store.Build) store.Build {
	retry := b
	retry.State, retry.Attempt = store.StateQueued, b.Attempt+1
	retry.StartedAt, retry.TaskName, retry.TaskUID, retry.Result = nil, "", "", nil
	return retry
}
