package kelos

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/sperano/fonderie/internal/queue"
)

// Task phases (status.phase) that end a Task.
const (
	PhaseSucceeded = "Succeeded"
	PhaseFailed    = "Failed"
)

// resultKey is the Task result the runner writes its result JSON to
// (image_build.py emit_outputs; status.results.result).
const resultKey = "result"

// Reasons the Observer records.
const (
	ReasonNoResult    = "no result"
	ReasonTaskDeleted = "task deleted"
	ReasonDeadline    = "deadline"
	// reasonFailed is a failure the runner gave no error for.
	reasonFailed = "the runner failed"
)

// maxReasonBytes caps the part of the runner's error kept as the reason;
// a cut reason ends with an ellipsis, up to 3 bytes more.
const maxReasonBytes = 500

// runnerStatuses maps the runner's result statuses (image_build.py) to
// the scheduler's.
var runnerStatuses = map[string]queue.Status{
	"succeeded":       queue.StatusSucceeded,
	"already-pinned":  queue.StatusSucceeded,
	"superseded":      queue.StatusSuperseded,
	"deferred":        queue.StatusDeferred,
	"failed":          queue.StatusFailed,
	"retry-exhausted": queue.StatusFailed,
}

// runnerRunning is the status of a result written before the runner's
// end: an ended Task still saying it died without a result.
const runnerRunning = "running"

// runnerResult is the part of the runner's result JSON fonderie reads;
// the whole object (sha, reference, immutableReference, pinPullRequest,
// the log tail, ...) is kept as the build's result.
type runnerResult struct {
	Status string `json:"status"`
	Step   string `json:"step"`
	Error  string `json:"error"`
	Reason string `json:"reason"`
}

// runnerFailure is the runner's machine-readable failure classification
// (helm/kelos README, image_build.py finish): failureClass names a
// transient cause, retryAfterSeconds the delay before a retry may work in
// whole seconds, rateLimitResetAt when a GitHub rate limit resets (RFC
// 3339). Each is read on its own and dropped when malformed, so a bad one
// never costs the rest of the result.
type runnerFailure struct {
	FailureClass      json.RawMessage `json:"failureClass"`
	RetryAfterSeconds json.RawMessage `json:"retryAfterSeconds"`
	RateLimitResetAt  json.RawMessage `json:"rateLimitResetAt"`
}

// failure is what parseFailure reads of a failed result.
type failure struct {
	class      string
	retryAfter *time.Duration
	resetAt    *time.Time
}

// maxRetryAfterSeconds is the largest retryAfterSeconds a time.Duration
// holds; a larger one is malformed.
const maxRetryAfterSeconds = math.MaxInt64 / int64(time.Second)

// Terminal reports a Task whose phase ended it.
func Terminal(task *unstructured.Unstructured) bool {
	phase, _, _ := unstructured.NestedString(task.Object, "status", "phase")
	return phase == PhaseSucceeded || phase == PhaseFailed
}

// ParseResult reads the result of an ended Task as image_build_cli.py's
// task_result does: the JSON object in status.results.result. A Task with
// no result, one that is no JSON object, or one still saying running (the
// runner died before writing its end) is failed with ReasonNoResult; an
// unknown status is failed naming it.
func ParseResult(task *unstructured.Unstructured) queue.Result {
	out := queue.Result{TaskName: task.GetName()}
	raw, _, _ := unstructured.NestedString(task.Object, "status", "results", resultKey)
	var r runnerResult
	// A JSON object without a status (or null) is no result either.
	if raw == "" || json.Unmarshal([]byte(raw), &r) != nil || r.Status == "" {
		out.Status, out.Reason = queue.StatusFailed, ReasonNoResult
		return out
	}
	out.Detail = json.RawMessage(raw)
	status, ok := runnerStatuses[r.Status]
	switch {
	case r.Status == runnerRunning:
		out.Status, out.Reason = queue.StatusFailed, ReasonNoResult
	case !ok:
		out.Status, out.Reason = queue.StatusFailed, fmt.Sprintf("unknown result status %q", r.Status)
	case status == queue.StatusFailed:
		out.Status, out.Reason = status, failureReason(r)
		f := parseFailure(raw)
		out.FailureClass, out.RetryAfter, out.RateLimitResetAt = f.class, f.retryAfter, f.resetAt
	default:
		out.Status, out.Reason = status, truncate(r.Reason)
	}
	return out
}

// parseFailure reads a failed result's failureClass (empty unless a JSON
// string), retryAfterSeconds (nil unless a JSON integer from 0 to
// maxRetryAfterSeconds, written without a fraction or an exponent) and
// rateLimitResetAt (nil unless a JSON string in RFC 3339).
func parseFailure(raw string) failure {
	var f runnerFailure
	if json.Unmarshal([]byte(raw), &f) != nil {
		return failure{}
	}
	var class string
	if json.Unmarshal(f.FailureClass, &class) != nil {
		class = ""
	}
	return failure{class: class, retryAfter: retryAfter(f.RetryAfterSeconds), resetAt: resetAt(f.RateLimitResetAt)}
}

func resetAt(raw json.RawMessage) *time.Time {
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return nil
	}
	t = t.UTC()
	return &t
}

func retryAfter(raw json.RawMessage) *time.Duration {
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil || n < 0 || n > maxRetryAfterSeconds {
		return nil
	}
	d := time.Duration(n) * time.Second
	return &d
}

// failureReason is "<step>: <error>", the error alone without a step.
func failureReason(r runnerResult) string {
	msg := r.Error
	if msg == "" {
		msg = r.Reason
	}
	if msg == "" {
		msg = reasonFailed
	}
	if r.Step != "" {
		msg = r.Step + ": " + msg
	}
	return truncate(msg)
}

// truncate returns s when it fits maxReasonBytes, else its first
// maxReasonBytes at most, cut on a rune boundary, followed by "…" (so up
// to maxReasonBytes+3 bytes).
func truncate(s string) string {
	if len(s) <= maxReasonBytes {
		return s
	}
	end := maxReasonBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end] + "…"
}
