package github

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

// hollingsworthBefore is the before of the hollingsworth payloads.
const hollingsworthBefore = "9999999999999999999999999999999999999999"

// hollingsworthCompare is the path of the comparison base...head of
// sperano/hollingsworth.
func hollingsworthCompare(base, head string) string {
	return "/repos/sperano/hollingsworth/compare/" + base + "..." + head
}

// compareBody is a compare answer with status, listing files; its
// strings always marshal.
func compareBody(status string, files ...string) string {
	list := []map[string]string{}
	for _, f := range files {
		list = append(list, map[string]string{"filename": f, "status": "modified"})
	}
	body, _ := json.Marshal(map[string]any{"status": status, "files": list})
	return string(body)
}

// compares makes the API answer the comparison base...head of
// sperano/hollingsworth with status and files.
func (h *webhookHarness) compares(base, head, status string, files ...string) {
	h.api.answers[hollingsworthCompare(base, head)] = answer{http.StatusOK, compareBody(status, files...)}
}

// pushWith delivers the payload name with fields replaced.
func (h *webhookHarness) pushWith(t *testing.T, name string, fields map[string]any) (int, map[string]any) {
	t.Helper()
	var push map[string]any
	if err := json.Unmarshal(payload(t, name), &push); err != nil {
		t.Fatal(err)
	}
	for k, v := range fields {
		push[k] = v
	}
	body, err := json.Marshal(push)
	if err != nil {
		t.Fatal(err)
	}
	return h.deliver(t, "push", signed(body), body)
}

// everyHollingsworthImage is the answer of a hollingsworth push whose
// changed files are unknown: every image of main, in catalogue order.
func everyHollingsworthImage() map[string]any {
	return builds(
		[3]string{devboxPushA, "devbox", "hollingsworth"},
		[3]string{kelosAgentPushA, "kelos-agent", "hollingsworth"},
		[3]string{builderPushA, "kelos-image-builder", "hollingsworth"},
		[3]string{portalDocsPushA, "portal-docs", "hollingsworth"})
}

// asked lists the paths the API was asked, with their query.
func (h *webhookHarness) asked() []string {
	var out []string
	for _, r := range h.api.requests() {
		out = append(out, r.URL.Path+"?"+r.URL.RawQuery)
	}
	return out
}

func wantAsked(t *testing.T, h *webhookHarness, want ...string) {
	t.Helper()
	got := h.asked()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("GitHub was asked %q, want %q", got, want)
	}
}

// wantFallback checks the warning of a push whose changed files are
// unknown, naming cause.
func wantFallback(t *testing.T, h *webhookHarness, cause string) {
	t.Helper()
	logs := h.logs.String()
	if !strings.Contains(logs, `"msg":"the push's changed files are unknown: every image of its branch is queued"`) ||
		!strings.Contains(logs, `"err":"`+cause+`"`) {
		t.Fatalf("logs %s do not warn of unknown changed files, err %q", logs, cause)
	}
}

func TestWebhookMatchesTheNetChangeNotTheMergedCommits(t *testing.T) {
	h := newWebhook(t)
	// The payload's merge commits list kelos-agent's and devbox's files,
	// brought in from main; the net change is the docs page alone.
	h.compares(hollingsworthBefore, shaA, compareAhead, "portal-docs/docs/new.md")
	code, got := h.push(t, "push-merges.json")
	wantAnswer(t, code, got, http.StatusAccepted, builds([3]string{portalDocsPushA, "portal-docs", "hollingsworth"}))
	wantAsked(t, h, hollingsworthCompare(hollingsworthBefore, shaA)+"?per_page=1")
	if strings.Contains(h.logs.String(), "unknown") {
		t.Fatalf("a complete comparison warned: %s", h.logs.String())
	}
}

func TestWebhookForcePushMatchesBothSidesOfTheMergeBase(t *testing.T) {
	h := newWebhook(t)
	h.compares(hollingsworthBefore, shaA, compareDiverged, "portal-docs/docs/new.md")
	// The commits the force push dropped changed devbox: the new head
	// no longer has that change, so devbox builds again.
	h.compares(shaA, hollingsworthBefore, compareDiverged, "docker/devbox/Dockerfile")
	code, got := h.pushWith(t, "push-merges.json", map[string]any{"forced": true})
	wantAnswer(t, code, got, http.StatusAccepted, builds(
		[3]string{devboxPushA, "devbox", "hollingsworth"},
		[3]string{portalDocsPushA, "portal-docs", "hollingsworth"}))
	wantAsked(t, h, hollingsworthCompare(hollingsworthBefore, shaA)+"?per_page=1",
		hollingsworthCompare(shaA, hollingsworthBefore)+"?per_page=1")
}

func TestWebhookQueuesEveryImageOfACreatedBranch(t *testing.T) {
	for _, tt := range []struct {
		name   string
		fields map[string]any
	}{
		{"created", map[string]any{"created": true}},
		{"zero before", map[string]any{"before": zeroSHA}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newWebhook(t)
			code, got := h.pushWith(t, "push-merges.json", tt.fields)
			wantAnswer(t, code, got, http.StatusAccepted, everyHollingsworthImage())
			wantAsked(t, h)
			wantFallback(t, h, errBranchCreated.Error())
		})
	}
}

func TestWebhookQueuesEveryImageOfAPushWithAMalformedBefore(t *testing.T) {
	h := newWebhook(t)
	code, got := h.pushWith(t, "push-merges.json", map[string]any{"before": "not-a-sha"})
	wantAnswer(t, code, got, http.StatusAccepted, everyHollingsworthImage())
	wantAsked(t, h)
	wantFallback(t, h, errMalformedBefore.Error())
}

func TestWebhookQueuesEveryImageWhenTheComparisonHitsTheFileLimit(t *testing.T) {
	h := newWebhook(t)
	files := make([]string, CompareFileLimit)
	for i := range files {
		files[i] = "README.md"
	}
	h.compares(hollingsworthBefore, shaA, compareAhead, files...)
	code, got := h.push(t, "push-merges.json")
	wantAnswer(t, code, got, http.StatusAccepted, everyHollingsworthImage())
	wantFallback(t, h, "github: GET "+hollingsworthCompare(hollingsworthBefore, shaA)+": "+ErrIncompleteDiff.Error())
}

func TestWebhookQueuesEveryImageWhenTheComparisonFails(t *testing.T) {
	h := newWebhook(t)
	h.api.answers[hollingsworthCompare(hollingsworthBefore, shaA)] = answer{http.StatusInternalServerError, `{"message":"boom"}`}
	code, got := h.push(t, "push-merges.json")
	wantAnswer(t, code, got, http.StatusAccepted, everyHollingsworthImage())
	wantFallback(t, h, "github: GET "+hollingsworthCompare(hollingsworthBefore, shaA)+": 500 Internal Server Error: boom")
}

func TestWebhookFallbackRedeliveryAnswersTheSameBuilds(t *testing.T) {
	h := newWebhook(t)
	h.pushWith(t, "push-merges.json", map[string]any{"created": true})
	code, got := h.pushWith(t, "push-merges.json", map[string]any{"created": true})
	wantAnswer(t, code, got, http.StatusAccepted, everyHollingsworthImage())
	if active := h.active(t); len(active) != len(everyHollingsworthImage()["builds"].([]any)) {
		t.Fatalf("active = %d rows, want one per image", len(active))
	}
}
