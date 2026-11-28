package kelos

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/sperano/fonderie/internal/queue"
)

// endedTask is a Task named name in phase with result as its
// status.results.result ("" for none).
func endedTask(name, phase, result string) *unstructured.Unstructured {
	status := map[string]any{"phase": phase}
	if result != "" {
		status["results"] = map[string]any{resultKey: result, "status": "ignored"}
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": APIVersion, "kind": KindTask,
		"metadata": map[string]any{"name": name, "namespace": testNamespace},
		"status":   status,
	}}
}

const succeededResult = `{"status":"succeeded","reason":"pinned","sha":"abc","reference":"r:1",` +
	`"immutableReference":"r@sha256:1","pinPullRequest":"https://github.com/o/r/pull/1","log":"done"}`

func TestParseResult(t *testing.T) {
	cases := map[string]struct {
		phase, raw string
		status     queue.Status
		reason     string
		detail     bool
	}{
		"succeeded":       {PhaseSucceeded, succeededResult, queue.StatusSucceeded, "pinned", true},
		"already pinned":  {PhaseSucceeded, `{"status":"already-pinned"}`, queue.StatusSucceeded, "", true},
		"superseded":      {PhaseSucceeded, `{"status":"superseded","reason":"newer head"}`, queue.StatusSuperseded, "newer head", true},
		"deferred":        {PhaseSucceeded, `{"status":"deferred","reason":"checks red"}`, queue.StatusDeferred, "checks red", true},
		"failed":          {PhaseFailed, `{"status":"failed","step":"publish","error":"push refused","log":"x"}`, queue.StatusFailed, "publish: push refused", true},
		"failed no step":  {PhaseFailed, `{"status":"failed","error":"boom"}`, queue.StatusFailed, "boom", true},
		"failed bare":     {PhaseFailed, `{"status":"failed"}`, queue.StatusFailed, "the runner failed", true},
		"retry exhausted": {PhaseSucceeded, `{"status":"retry-exhausted","reason":"3 attempts"}`, queue.StatusFailed, "3 attempts", true},
		"still running":   {PhaseFailed, `{"status":"running","step":"publish"}`, queue.StatusFailed, ReasonNoResult, true},
		"unknown status":  {PhaseSucceeded, `{"status":"odd"}`, queue.StatusFailed, `unknown result status "odd"`, true},
		"no result":       {PhaseFailed, "", queue.StatusFailed, ReasonNoResult, false},
		"not JSON":        {PhaseFailed, "status: failed", queue.StatusFailed, ReasonNoResult, false},
		"not an object":   {PhaseFailed, `["failed"]`, queue.StatusFailed, ReasonNoResult, false},
		"null":            {PhaseFailed, `null`, queue.StatusFailed, ReasonNoResult, false},
		"no status":       {PhaseSucceeded, `{"sha":"abc"}`, queue.StatusFailed, ReasonNoResult, false},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			got := ParseResult(endedTask("task-1", c.phase, c.raw))
			if got.Status != c.status || got.Reason != c.reason || got.TaskName != "task-1" {
				t.Fatalf("ParseResult = %+v, want %s %q task-1", got, c.status, c.reason)
			}
			wantDetail := ""
			if c.detail {
				wantDetail = c.raw
			}
			if string(got.Detail) != wantDetail {
				t.Fatalf("Detail = %s, want %s", got.Detail, wantDetail)
			}
		})
	}
}

func TestParseResultTruncatesALongError(t *testing.T) {
	long := strings.Repeat("é", maxReasonBytes)
	got := ParseResult(endedTask("t", PhaseFailed, `{"status":"failed","error":"`+long+`"}`))
	want := strings.Repeat("é", maxReasonBytes/len("é")) + "…"
	if got.Reason != want {
		t.Fatalf("Reason = %q (%d bytes), want %d bytes", got.Reason, len(got.Reason), len(want))
	}
}

func TestTruncate(t *testing.T) {
	ascii := strings.Repeat("a", maxReasonBytes-1)
	cases := map[string]struct{ in, want string }{
		"exactly the cap":         {ascii + "b", ascii + "b"},
		"one byte over":           {ascii + "bc", ascii + "b…"},
		"cap inside a rune":       {ascii + "é", ascii + "…"},
		"cap after a 2-byte rune": {ascii[1:] + "éz", ascii[1:] + "é…"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if got := truncate(c.in); got != c.want {
				t.Fatalf("truncate = %q (%d bytes), want %d bytes", got, len(got), len(c.want))
			}
		})
	}
}

func TestTerminal(t *testing.T) {
	for phase, want := range map[string]bool{PhaseSucceeded: true, PhaseFailed: true, "Running": false, "Pending": false, "": false} {
		if got := Terminal(endedTask("t", phase, "")); got != want {
			t.Errorf("Terminal(%q) = %v, want %v", phase, got, want)
		}
	}
}
