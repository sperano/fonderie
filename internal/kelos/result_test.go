package kelos

import (
	"strings"
	"testing"
	"time"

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

func TestParseResultReadsTheFailureClassification(t *testing.T) {
	seconds := func(n int64) *time.Duration { d := time.Duration(n) * time.Second; return &d }
	const failed = `{"status":"failed","step":"publication","error":"429"`
	cases := map[string]struct {
		raw   string
		class string
		after *time.Duration
	}{
		"rate limited with a delay":  {failed + `,"failureClass":"registry-rate-limited","retryAfterSeconds":30}`, queue.FailureRegistryRateLimited, seconds(30)},
		"zero delay":                 {failed + `,"failureClass":"registry-rate-limited","retryAfterSeconds":0}`, queue.FailureRegistryRateLimited, seconds(0)},
		"largest delay":              {failed + `,"failureClass":"registry-rate-limited","retryAfterSeconds":9223372036}`, queue.FailureRegistryRateLimited, seconds(maxRetryAfterSeconds)},
		"rate limited without delay": {failed + `,"failureClass":"registry-rate-limited"}`, queue.FailureRegistryRateLimited, nil},
		"unclassified":               {failed + `}`, "", nil},
		"unknown class kept":         {failed + `,"failureClass":"registry-gone","retryAfterSeconds":5}`, "registry-gone", seconds(5)},
		"class not a string":         {failed + `,"failureClass":7,"retryAfterSeconds":5}`, "", seconds(5)},
		"class null":                 {failed + `,"failureClass":null}`, "", nil},
		"delay a string":             {failed + `,"failureClass":"registry-rate-limited","retryAfterSeconds":"30"}`, queue.FailureRegistryRateLimited, nil},
		"delay negative":             {failed + `,"failureClass":"registry-rate-limited","retryAfterSeconds":-1}`, queue.FailureRegistryRateLimited, nil},
		"delay fractional":           {failed + `,"failureClass":"registry-rate-limited","retryAfterSeconds":1.5}`, queue.FailureRegistryRateLimited, nil},
		"delay exponent":             {failed + `,"failureClass":"registry-rate-limited","retryAfterSeconds":3e1}`, queue.FailureRegistryRateLimited, nil},
		"delay past a Duration":      {failed + `,"failureClass":"registry-rate-limited","retryAfterSeconds":9223372037}`, queue.FailureRegistryRateLimited, nil},
		"delay past an int64":        {failed + `,"failureClass":"registry-rate-limited","retryAfterSeconds":99999999999999999999}`, queue.FailureRegistryRateLimited, nil},
		"delay null":                 {failed + `,"failureClass":"registry-rate-limited","retryAfterSeconds":null}`, queue.FailureRegistryRateLimited, nil},
		"not read on a success":      {`{"status":"succeeded","failureClass":"registry-rate-limited","retryAfterSeconds":30}`, "", nil},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			got := ParseResult(endedTask("t", PhaseFailed, c.raw))
			if got.FailureClass != c.class || !sameDuration(got.RetryAfter, c.after) {
				t.Fatalf("ParseResult = class %q after %v, want %q %v", got.FailureClass, got.RetryAfter, c.class, c.after)
			}
			if string(got.Detail) != c.raw {
				t.Fatalf("Detail = %s, want the whole result", got.Detail)
			}
		})
	}
}

func TestParseResultReadsTheGitHubRateLimitReset(t *testing.T) {
	at := func(s string) *time.Time { v, _ := time.Parse(time.RFC3339, s); v = v.UTC(); return &v }
	const failed = `{"status":"failed","step":"promote","error":"403 API rate limit exceeded",` +
		`"failureClass":"github-rate-limited","retryAfterSeconds":1000`
	// failed: the rest of the failure (its class and retryAfter) is kept.
	cases := map[string]struct {
		raw    string
		reset  *time.Time
		failed bool
	}{
		"UTC reset":        {failed + `,"rateLimitResetAt":"2026-12-11T08:33:20Z"}`, at("2026-12-11T08:33:20Z"), true},
		"offset in UTC":    {failed + `,"rateLimitResetAt":"2026-12-11T03:33:20-05:00"}`, at("2026-12-11T08:33:20Z"), true},
		"no reset":         {failed + `}`, nil, true},
		"reset null":       {failed + `,"rateLimitResetAt":null}`, nil, true},
		"reset a number":   {failed + `,"rateLimitResetAt":1796977000}`, nil, true},
		"reset not a time": {failed + `,"rateLimitResetAt":"soon"}`, nil, true},
		"not read on a success": {`{"status":"succeeded","failureClass":"github-rate-limited",` +
			`"rateLimitResetAt":"2026-12-11T08:33:20Z"}`, nil, false},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			got := ParseResult(endedTask("t", PhaseFailed, c.raw))
			r := got.RateLimitResetAt
			if (r == nil) != (c.reset == nil) || (r != nil && (!r.Equal(*c.reset) || r.Location() != time.UTC)) {
				t.Fatalf("RateLimitResetAt = %v, want %v in UTC", r, c.reset)
			}
			if c.failed && (got.FailureClass != queue.FailureGitHubRateLimited ||
				!sameDuration(got.RetryAfter, ptrDuration(1000*time.Second))) {
				t.Fatalf("ParseResult = class %q after %v, want %q 1000s kept", got.FailureClass, got.RetryAfter, queue.FailureGitHubRateLimited)
			}
		})
	}
}

func ptrDuration(d time.Duration) *time.Duration { return &d }

func sameDuration(a, b *time.Duration) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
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
