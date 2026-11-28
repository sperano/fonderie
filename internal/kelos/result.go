package kelos

import (
	"encoding/json"
	"fmt"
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
	default:
		out.Status, out.Reason = status, truncate(r.Reason)
	}
	return out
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
