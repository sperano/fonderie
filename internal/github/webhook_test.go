package github

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/queue/queuetest"
	"github.com/sperano/fonderie/internal/signature"
	"github.com/sperano/fonderie/internal/store"
)

const (
	webhookSecret = "webhook-test-secret"
	shaA          = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	shaB          = "b1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	// The request ids of the payloads' pushes, worked out by hand:
	// push-<12 of after>-<6 hex of SHA-256("<image>\0hollingsworth")>.
	puckdbPushA     = "push-a1b2c3d4e5f6-b4ee78"
	puckdbPushB     = "push-b1b2c3d4e5f6-b4ee78"
	kelosAgentPushA = "push-a1b2c3d4e5f6-8e0b7d"
	portalDocsPushA = "push-a1b2c3d4e5f6-6549f5"
)

type webhookHarness struct {
	hook  *Webhook
	sched *queue.Scheduler
	logs  *bytes.Buffer
}

func newWebhook(t *testing.T) *webhookHarness {
	t.Helper()
	cat := loadCatalog(t)
	clock := queuetest.NewClock(testNow)
	sched := queue.New(queuetest.NewMemStore(clock.Now), &queuetest.Runner{}, queuetest.NewHeads(), cat, clock)
	logs := &bytes.Buffer{}
	return &webhookHarness{
		hook: &Webhook{SecretFile: writeFile(t, "secret", webhookSecret+"\n"), Catalog: cat, Queue: sched,
			Log: slog.New(slog.NewJSONHandler(logs, nil))},
		sched: sched, logs: logs,
	}
}

func payload(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func signed(body []byte) string {
	return signature.Prefix + signature.Sign([]byte(webhookSecret), body)
}

// deliver posts body as event, signed with sig, and returns the status and
// the decoded JSON answer.
func (h *webhookHarness) deliver(t *testing.T, event, sig string, body []byte) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/webhook/github", bytes.NewReader(body))
	if event != "" {
		req.Header.Set(EventHeader, event)
	}
	if sig != "" {
		req.Header.Set(SignatureHeader, sig)
	}
	rec := httptest.NewRecorder()
	h.hook.ServeHTTP(rec, req)
	if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q", ct)
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("answer %q: %v", rec.Body.String(), err)
	}
	return rec.Code, out
}

func (h *webhookHarness) push(t *testing.T, name string) (int, map[string]any) {
	t.Helper()
	body := payload(t, name)
	return h.deliver(t, "push", signed(body), body)
}

func builds(entries ...[3]string) map[string]any {
	list := []any{}
	for _, e := range entries {
		list = append(list, map[string]any{"id": e[0], "image": e[1], "environment": e[2]})
	}
	return map[string]any{"builds": list}
}

func wantAnswer(t *testing.T, code int, got map[string]any, wantCode int, want map[string]any) {
	t.Helper()
	if code != wantCode || !reflect.DeepEqual(got, want) {
		t.Fatalf("answer = %d %v, want %d %v", code, got, wantCode, want)
	}
}

func (h *webhookHarness) active(t *testing.T) []store.Build {
	t.Helper()
	var out []store.Build
	queues, err := h.sched.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range queues {
		out = append(out, q.Pending...)
	}
	return out
}

func TestWebhookQueuesAMatchingPush(t *testing.T) {
	h := newWebhook(t)
	code, got := h.push(t, "push-puckdb.json")
	wantAnswer(t, code, got, http.StatusAccepted, builds([3]string{puckdbPushA, "puckdb", "hollingsworth"}))
	b, err := h.sched.Get(context.Background(), puckdbPushA)
	if err != nil {
		t.Fatal(err)
	}
	want := store.Build{ID: puckdbPushA, Image: "puckdb", Environment: "hollingsworth", Kind: store.KindBranchHead,
		Ref: shaA, Branch: "main", SHA: shaA, State: store.StateQueued, RequestedBy: "github:sperano",
		Source: store.SourcePush, Attempt: 1}
	b.CreatedAt, b.NotBefore, b.FirstSeenAt = time.Time{}, nil, nil
	if !reflect.DeepEqual(b, want) {
		t.Fatalf("row = %+v, want %+v", b, want)
	}
}

func TestWebhookQueuesEveryImageAPushBuilds(t *testing.T) {
	h := newWebhook(t)
	code, got := h.push(t, "push-hollingsworth-two-images.json")
	wantAnswer(t, code, got, http.StatusAccepted, builds(
		[3]string{kelosAgentPushA, "kelos-agent", "hollingsworth"},
		[3]string{portalDocsPushA, "portal-docs", "hollingsworth"}))
}

func TestWebhookReadsTheHeadCommitOfATruncatedPush(t *testing.T) {
	h := newWebhook(t)
	code, got := h.push(t, "push-truncated.json")
	wantAnswer(t, code, got, http.StatusAccepted, builds([3]string{kelosAgentPushA, "kelos-agent", "hollingsworth"}))
}

func TestWebhookWarnsOfAPushAtTheCommitLimit(t *testing.T) {
	const warning = "files changed only in the commits it left out are not matched"
	for _, tt := range []struct {
		commits int
		warns   bool
	}{{MaxPushCommits - 1, false}, {MaxPushCommits, true}} {
		t.Run(fmt.Sprint(tt.commits), func(t *testing.T) {
			h := newWebhook(t)
			var push map[string]any
			if err := json.Unmarshal(payload(t, "push-puckdb.json"), &push); err != nil {
				t.Fatal(err)
			}
			commits := make([]any, tt.commits)
			for i := range commits {
				commits[i] = map[string]any{"added": []string{}, "modified": []string{"README.md"}, "removed": []string{}}
			}
			push["commits"] = commits
			body, err := json.Marshal(push)
			if err != nil {
				t.Fatal(err)
			}
			code, got := h.deliver(t, "push", signed(body), body)
			wantAnswer(t, code, got, http.StatusAccepted, builds([3]string{puckdbPushA, "puckdb", "hollingsworth"}))
			if warned := strings.Contains(h.logs.String(), warning); warned != tt.warns {
				t.Fatalf("warned = %v, want %v; logs %s", warned, tt.warns, h.logs.String())
			}
		})
	}
}

func TestWebhookQueuesNothingForAPushNoImageBuilds(t *testing.T) {
	for _, name := range []string{
		"push-unknown-repository.json", "push-other-branch.json", "push-tag.json",
		"push-kelos-agent-pin.json", "push-deleted.json",
	} {
		t.Run(name, func(t *testing.T) {
			h := newWebhook(t)
			code, got := h.push(t, name)
			wantAnswer(t, code, got, http.StatusAccepted, builds())
			if active := h.active(t); len(active) != 0 {
				t.Fatalf("queued %+v", active)
			}
		})
	}
}

func TestWebhookRedeliveryAnswersTheSameBuild(t *testing.T) {
	h := newWebhook(t)
	h.push(t, "push-puckdb.json")
	code, got := h.push(t, "push-puckdb.json")
	wantAnswer(t, code, got, http.StatusAccepted, builds([3]string{puckdbPushA, "puckdb", "hollingsworth"}))
	if active := h.active(t); len(active) != 1 {
		t.Fatalf("active = %d rows, want 1", len(active))
	}
}

func TestWebhookForcePushReplacesThePendingSHA(t *testing.T) {
	h := newWebhook(t)
	h.push(t, "push-puckdb.json")
	code, got := h.push(t, "push-puckdb-forced.json")
	// The force push merged into the pending row, which keeps its id.
	wantAnswer(t, code, got, http.StatusAccepted, builds([3]string{puckdbPushA, "puckdb", "hollingsworth"}))
	b, err := h.sched.Get(context.Background(), puckdbPushB)
	if err != nil || b.ID != puckdbPushA || b.SHA != shaB || !reflect.DeepEqual(b.MergedIDs, []string{puckdbPushB}) {
		t.Fatalf("row = %+v, %v; want %s at sha B merging %s", b, err, puckdbPushA, puckdbPushB)
	}
}

func TestWebhookIgnoresOtherEvents(t *testing.T) {
	h := newWebhook(t)
	body := payload(t, "ping.json")
	code, got := h.deliver(t, "ping", signed(body), body)
	wantAnswer(t, code, got, http.StatusAccepted, map[string]any{"ignored": "ping"})
	code, got = h.deliver(t, "", signed(body), body)
	wantAnswer(t, code, got, http.StatusAccepted, map[string]any{"ignored": ""})
}

func TestWebhookRefusesBadSignatures(t *testing.T) {
	body := payload(t, "push-puckdb.json")
	altered := bytes.Replace(body, []byte(shaA), []byte(shaB), 1)
	tests := []struct {
		name string
		sig  string
		body []byte
		want int
	}{
		{"missing", "", body, http.StatusUnauthorized},
		{"body altered", signed(body), altered, http.StatusForbidden},
		{"no prefix", signature.Sign([]byte(webhookSecret), body), body, http.StatusForbidden},
		{"other key", signature.Prefix + signature.Sign([]byte("other"), body), body, http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newWebhook(t)
			code, got := h.deliver(t, "push", tt.sig, tt.body)
			wantAnswer(t, code, got, tt.want, map[string]any{"error": http.StatusText(tt.want)})
			if active := h.active(t); len(active) != 0 {
				t.Fatalf("queued %+v", active)
			}
		})
	}
}

func TestWebhookRefusesEveryDeliveryWithoutASecret(t *testing.T) {
	body := payload(t, "push-puckdb.json")
	// emptyKeySig is what a sender holding no secret can compute.
	emptyKeySig := signature.Prefix + signature.Sign(nil, body)
	tests := []struct {
		name, file, sig string
	}{
		{"unset, signed with the empty key", "", emptyKeySig},
		{"blank file, signed with the empty key", writeFile(t, "blank", " \n"), emptyKeySig},
		{"unreadable", filepath.Join(t.TempDir(), "gone"), signed(body)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newWebhook(t)
			h.hook.SecretFile = tt.file
			code, got := h.deliver(t, "push", tt.sig, body)
			wantAnswer(t, code, got, http.StatusForbidden, map[string]any{"error": "Forbidden"})
			if active := h.active(t); len(active) != 0 {
				t.Fatalf("queued %+v", active)
			}
		})
	}
}

func TestWebhookRefusesAnUnreadableBody(t *testing.T) {
	h := newWebhook(t)
	req := httptest.NewRequest(http.MethodPost, "/webhook/github", iotest.ErrReader(errors.New("connection reset")))
	req.Header.Set(EventHeader, "push")
	req.Header.Set(SignatureHeader, signed(nil))
	rec := httptest.NewRecorder()
	h.hook.ServeHTTP(rec, req)
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("answer %q: %v", rec.Body.String(), err)
	}
	wantAnswer(t, rec.Code, got, http.StatusBadRequest, map[string]any{"error": "unreadable body"})
}

func TestWebhookIgnoresAMalformedAfter(t *testing.T) {
	h := newWebhook(t)
	body := bytes.Replace(payload(t, "push-puckdb.json"), []byte(`"after": "`+shaA+`"`), []byte(`"after": "not-a-sha"`), 1)
	if bytes.Contains(body, []byte(`"after": "`+shaA+`"`)) || !bytes.Contains(body, []byte("not-a-sha")) {
		t.Fatal("push-puckdb.json's after was not replaced")
	}
	code, got := h.deliver(t, "push", signed(body), body)
	wantAnswer(t, code, got, http.StatusAccepted, builds())
	if active := h.active(t); len(active) != 0 {
		t.Fatalf("queued %+v", active)
	}
}

func TestWebhookRefusesABodyThatIsNotAPush(t *testing.T) {
	h := newWebhook(t)
	body := []byte(`["not", "an", "object"]`)
	code, got := h.deliver(t, "push", signed(body), body)
	wantAnswer(t, code, got, http.StatusBadRequest, map[string]any{"error": "not a push payload"})
}

func TestWebhookRefusesABodyOverTheLimit(t *testing.T) {
	h := newWebhook(t)
	body := bytes.Repeat([]byte(" "), MaxWebhookBytes+1)
	code, got := h.deliver(t, "push", signed(body), body)
	wantAnswer(t, code, got, http.StatusRequestEntityTooLarge, map[string]any{"error": "body too large"})
	atLimit := append([]byte(`{}`), bytes.Repeat([]byte(" "), MaxWebhookBytes-2)...)
	code, got = h.deliver(t, "push", signed(atLimit), atLimit)
	wantAnswer(t, code, got, http.StatusAccepted, builds())
}

// failingQueue fails every Submit, as a database outage does.
type failingQueue struct{ err error }

func (f failingQueue) Submit(context.Context, queue.Request) (store.Build, queue.Outcome, error) {
	return store.Build{}, "", f.err
}

func TestWebhookAnswers500WhenTheQueueFails(t *testing.T) {
	h := newWebhook(t)
	h.hook.Queue = failingQueue{errors.New("database down")}
	code, got := h.push(t, "push-puckdb.json")
	wantAnswer(t, code, got, http.StatusInternalServerError, map[string]any{"error": "internal error"})
	if !strings.Contains(h.logs.String(), `"err":"database down"`) {
		t.Fatalf("log %q does not name the cause", h.logs.String())
	}
}

func TestWebhookNamesAnUnknownPusher(t *testing.T) {
	h := newWebhook(t)
	body := bytes.Replace(payload(t, "push-puckdb.json"), []byte("\"pusher\": {\n    \"name\": \"sperano\""),
		[]byte("\"pusher\": {\n    \"name\": \" \""), 1)
	h.deliver(t, "push", signed(body), body)
	b, err := h.sched.Get(context.Background(), puckdbPushA)
	if err != nil || b.RequestedBy != "github:unknown" {
		t.Fatalf("requestedBy = %q, %v; want github:unknown", b.RequestedBy, err)
	}
}
