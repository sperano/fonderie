package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/builders"
)

const buildersPath = "/api/v1/builders"

// nowFunc is a builders.Clock over a func.
type nowFunc func() time.Time

func (f nowFunc) Now() time.Time { return f() }

// fakeProber answers each address with its error (nil: one worker).
type fakeProber struct {
	mu   sync.Mutex
	errs map[string]error
}

func (p *fakeProber) Probe(_ context.Context, address string) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.errs[address]; err != nil {
		return 0, err
	}
	return 1, nil
}

func (p *fakeProber) fail(address string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.errs[address] = err
}

// withMonitor returns a harness whose server shows a monitor of two
// builders, probed once, both healthy.
func withMonitor(t *testing.T) (*apiHarness, *builders.Monitor, *fakeProber) {
	t.Helper()
	p := &fakeProber{errs: map[string]error{}}
	var m *builders.Monitor
	h := newAPI(t, func(o *Options) {
		m = builders.NewMonitor(map[string]string{
			"linux/arm64": "tcp://bk-arm64:1234", "linux/amd64": "tcp://bk-amd64:1234",
		}, p, nowFunc(o.Now), slog.New(slog.NewTextHandler(io.Discard, nil)))
		o.Builders = m
	})
	m.ProbeAll(context.Background())
	return h, m, p
}

const healthyBuilders = `[
	{"platform": "linux/amd64", "address": "tcp://bk-amd64:1234", "state": "healthy", "workers": 1,
	 "checkedAt": "2026-11-28T12:00:00Z", "since": "2026-11-28T12:00:00Z"},
	{"platform": "linux/arm64", "address": "tcp://bk-arm64:1234", "state": "healthy", "workers": 1,
	 "checkedAt": "2026-11-28T12:00:00Z", "since": "2026-11-28T12:00:00Z"}]`

func TestBuildersWithoutProbesIs404(t *testing.T) {
	h := newAPI(t, nil)
	want(t, h.authed(t, http.MethodGet, buildersPath), http.StatusNotFound, `{"error": "builder probes not configured"}`)
}

func TestBuildersNeedTheBearer(t *testing.T) {
	h, _, _ := withMonitor(t)
	want(t, h.call(t, http.MethodGet, buildersPath, ""), http.StatusUnauthorized, `{"error": "unauthorized"}`)
}

func TestBuildersReturnsTheSortedStatuses(t *testing.T) {
	h, m, p := withMonitor(t)
	p.fail("tcp://bk-arm64:1234", errors.New("x509: certificate signed by unknown authority"))
	h.clock.Advance(time.Minute)
	m.ProbeAll(context.Background())
	want(t, h.authed(t, http.MethodGet, buildersPath), http.StatusOK, `{"generatedAt": "2026-11-28T12:01:00Z", "builders": [
		{"platform": "linux/amd64", "address": "tcp://bk-amd64:1234", "state": "healthy", "workers": 1,
		 "checkedAt": "2026-11-28T12:01:00Z", "since": "2026-11-28T12:00:00Z"},
		{"platform": "linux/arm64", "address": "tcp://bk-arm64:1234", "state": "refused", "workers": 0,
		 "checkedAt": "2026-11-28T12:01:00Z", "since": "2026-11-28T12:01:00Z",
		 "error": "x509: certificate signed by unknown authority"}]}`)
}

func TestBuildersBeforeTheFirstProbesIsEmpty(t *testing.T) {
	m := builders.NewMonitor(map[string]string{"linux/amd64": "tcp://bk:1234"}, &fakeProber{},
		nowFunc(func() time.Time { return t0 }), slog.New(slog.NewTextHandler(io.Discard, nil)))
	h := newAPI(t, func(o *Options) { o.Builders = m })
	want(t, h.authed(t, http.MethodGet, buildersPath), http.StatusOK, `{"generatedAt": "2026-11-28T12:00:00Z", "builders": []}`)
	want(t, h.authed(t, http.MethodGet, "/api/v1/queues"), http.StatusOK, `{"generatedAt": "2026-11-28T12:00:00Z", "queues": [
		{"image": "tool", "environment": "lab", "running": null, "pending": [], "finished": []},
		{"image": "web", "environment": "prod", "running": null, "pending": [], "finished": []}], "builders": []}`)
}

func TestQueuesCarryTheBuilders(t *testing.T) {
	h, _, _ := withMonitor(t)
	want(t, h.authed(t, http.MethodGet, "/api/v1/queues"), http.StatusOK, `{"generatedAt": "2026-11-28T12:00:00Z", "queues": [
		{"image": "tool", "environment": "lab", "running": null, "pending": [], "finished": []},
		{"image": "web", "environment": "prod", "running": null, "pending": [], "finished": []}],
		"builders": `+healthyBuilders+`}`)
}

func TestQueuesWithoutProbesHaveNoBuilders(t *testing.T) {
	h := newAPI(t, nil)
	rec := h.authed(t, http.MethodGet, "/api/v1/queues")
	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if _, ok := body["builders"]; ok {
		t.Fatalf("snapshot %s has builders, want none without probes", rec.Body)
	}
}

func TestEventsSendOneSnapshotOnABuilderStateChange(t *testing.T) {
	h, m, p := withMonitor(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := newStreamWriter()
	done := h.stream(ctx, w)
	if got := snapshotBuilders(t, receive(t, w.frames, "connect frame")); got != "healthy healthy" {
		t.Fatalf("connect builders = %q", got)
	}
	// An identical probe changes no state: no event.
	m.ProbeAll(context.Background())
	p.fail("tcp://bk-amd64:1234", errors.New("connection refused"))
	m.ProbeAll(context.Background())
	if got := snapshotBuilders(t, receive(t, w.frames, "frame after the flip")); got != "unreachable healthy" {
		t.Fatalf("builders after the flip = %q", got)
	}
	// Then the keepalive, not a second snapshot.
	h.ticks.fire()
	if got := receive(t, w.frames, "keepalive"); got != keepaliveFrame {
		t.Fatalf("frame after the flip's event = %q, want the keepalive", got)
	}
	cancel()
	receive(t, done, "handler return")
}

// snapshotBuilders parses a snapshot frame into its builders' states.
func snapshotBuilders(t *testing.T, frame string) string {
	t.Helper()
	data, ok := strings.CutPrefix(frame, "event: snapshot\ndata: ")
	if !ok {
		t.Fatalf("frame %q is not a snapshot event", frame)
	}
	var snap snapshotJSON
	if err := json.Unmarshal([]byte(data), &snap); err != nil {
		t.Fatal(err)
	}
	var states []string
	for _, b := range snap.Builders {
		states = append(states, string(b.State))
	}
	return strings.Join(states, " ")
}
