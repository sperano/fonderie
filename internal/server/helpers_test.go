package server

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/queue/queuetest"
	"github.com/sperano/fonderie/internal/store"
)

// t0 is the tests' clock at start.
var t0 = time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

const (
	testToken = "api-token-0123456789"
	testKey   = "dispatch-key"
	// testCatalog: "tool" built for lab, "web" for prod, with push
	// automation on main and the default quiet window.
	testCatalog = `{
  "tool": {"repository": "sperano/tool", "environment": "lab", "branches": ["main"],
    "platforms": ["linux/arm64"]},
  "web": {"repository": "sperano/web", "environment": "prod", "branches": ["main"],
    "platforms": ["linux/amd64"], "onPush": {"branches": ["main"]}}
}`
)

// apiHarness is a server over a real scheduler on the in-memory store.
type apiHarness struct {
	srv    *Server
	sched  *queue.Scheduler
	clock  *queuetest.Clock
	runner *queuetest.Runner
	ticks  *fakeTicks
	logs   *bytes.Buffer
}

// newAPI returns a harness; edit, when set, changes the options first.
func newAPI(t *testing.T, edit func(*Options)) *apiHarness {
	t.Helper()
	cat, err := catalog.Load([]byte(testCatalog))
	if err != nil {
		t.Fatal(err)
	}
	h := &apiHarness{clock: queuetest.NewClock(t0), runner: &queuetest.Runner{},
		ticks: &fakeTicks{made: make(chan struct{}, maxTickers)}, logs: &bytes.Buffer{}}
	h.sched = queue.New(queuetest.NewMemStore(h.clock.Now), h.runner, queuetest.NewHeads(), cat, h.clock)
	dir := t.TempDir()
	opts := Options{
		DB: &fakeDB{}, Started: started, Scheduler: h.sched, Catalog: cat,
		DispatchKeyFile: writeFile(t, dir, "key", testKey+"\n"),
		APITokenFile:    writeFile(t, dir, "token", testToken+"\n"),
		Log:             slog.New(slog.NewJSONHandler(syncWriter{w: h.logs}, nil)),
		Now:             h.clock.Now, Tick: h.ticks.tick,
	}
	if edit != nil {
		edit(&opts)
	}
	h.srv = New(opts)
	return h
}

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// syncWriter serialises writes to w: streams log from their goroutine.
type syncWriter struct {
	w io.Writer
}

var logMu sync.Mutex

func (s syncWriter) Write(p []byte) (int, error) {
	logMu.Lock()
	defer logMu.Unlock()
	return s.w.Write(p)
}

// maxTickers bounds the tickers one test makes.
const maxTickers = 16

// fakeTicks hands out channels the test fires by hand; made receives one
// signal per ticker made.
type fakeTicks struct {
	mu      sync.Mutex
	chans   []chan time.Time
	periods []time.Duration
	made    chan struct{}
}

func (f *fakeTicks) tick(d time.Duration) (<-chan time.Time, func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := make(chan time.Time)
	f.chans = append(f.chans, ch)
	f.periods = append(f.periods, d)
	f.made <- struct{}{}
	return ch, func() {}
}

// fire ticks the latest channel; it blocks until the stream takes it.
func (f *fakeTicks) fire() {
	f.mu.Lock()
	ch := f.chans[len(f.chans)-1]
	f.mu.Unlock()
	ch <- t0
}

// sign is the X-Kelos-Signature-256 value of body under key.
func sign(key, body string) string {
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte(body))
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// call serves one request; headers are name, value pairs.
func (h *apiHarness) call(t *testing.T, method, path, body string, headers ...string) *httptest.ResponseRecorder {
	t.Helper()
	return h.callCtx(t, context.Background(), method, path, body, headers...)
}

func (h *apiHarness) callCtx(t *testing.T, ctx context.Context, method, path, body string, headers ...string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(rec, req)
	return rec
}

// authed adds the bearer token to a call.
func (h *apiHarness) authed(t *testing.T, method, path string, headers ...string) *httptest.ResponseRecorder {
	t.Helper()
	return h.call(t, method, path, "", append([]string{"Authorization", "Bearer " + testToken}, headers...)...)
}

// post submits body signed with the dispatch key.
func (h *apiHarness) post(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	return h.call(t, http.MethodPost, buildsPath, body, SignatureHeader, sign(testKey, body))
}

const buildsPath = "/api/v1/builds"

// submitBody is a valid submit of image tool.
func submitBody(id string) string {
	return `{"id": "` + id + `", "image": "tool", "environment": "lab", "ref": "main", "requestedBy": "eric"}`
}

// mustSubmit submits id and fails unless it is created.
func (h *apiHarness) mustSubmit(t *testing.T, id string) {
	t.Helper()
	if rec := h.post(t, submitBody(id)); rec.Code != http.StatusCreated {
		t.Fatalf("submit %s = %d %s", id, rec.Code, rec.Body)
	}
}

// want checks status and that the body is JSON equal to wantJSON.
func want(t *testing.T, rec *httptest.ResponseRecorder, status int, wantJSON string) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d (%s), want %d", rec.Code, rec.Body, status)
	}
	if got := rec.Header().Get("Content-Type"); got != jsonContentType {
		t.Fatalf("Content-Type = %q, want %q", got, jsonContentType)
	}
	if !jsonEqual(t, rec.Body.String(), wantJSON) {
		t.Fatalf("body =\n%s\nwant\n%s", rec.Body, wantJSON)
	}
}

func jsonEqual(t *testing.T, a, b string) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal([]byte(a), &x); err != nil {
		t.Fatalf("not JSON: %v: %s", err, a)
	}
	if err := json.Unmarshal([]byte(b), &y); err != nil {
		t.Fatalf("want is not JSON: %v: %s", err, b)
	}
	ja, _ := json.Marshal(x)
	jb, _ := json.Marshal(y)
	return bytes.Equal(ja, jb)
}

// queuedTool is the JSON of a fresh submitBody(id) build at t0.
func queuedTool(id string) string {
	return `{"id": "` + id + `", "image": "tool", "environment": "lab", "kind": "manual", "ref": "main",
		"state": "queued", "requestedBy": "eric", "source": "api", "attempt": 1,
		"createdAt": "2026-11-28T12:00:00Z"}`
}

// finish runs id's Task to succeeded.
func (h *apiHarness) finish(t *testing.T, id string) {
	t.Helper()
	if err := h.sched.Tick(context.Background(), h.clock.Now()); err != nil {
		t.Fatal(err)
	}
	if err := h.sched.Completed(context.Background(), id, queue.Result{Status: queue.StatusSucceeded}); err != nil {
		t.Fatal(err)
	}
}

func (h *apiHarness) build(t *testing.T, id string) store.Build {
	t.Helper()
	b, err := h.sched.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func decode(t *testing.T, r *http.Response, v any) {
	t.Helper()
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		t.Fatalf("decoding the body: %v", err)
	}
}
