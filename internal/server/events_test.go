package server

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

const eventsPath = "/api/v1/events"

// streamWriter hands each write of an event stream to the test through
// frames (unbuffered: a write blocks until the test reads it), and records
// the write deadline set before each.
type streamWriter struct {
	header    http.Header
	frames    chan string
	mu        sync.Mutex
	deadlines []time.Time
}

func newStreamWriter() *streamWriter {
	return &streamWriter{header: make(http.Header), frames: make(chan string)}
}

func (w *streamWriter) Header() http.Header { return w.header }
func (w *streamWriter) Flush()              {}
func (w *streamWriter) WriteHeader(int)     {}

func (w *streamWriter) Write(p []byte) (int, error) {
	w.frames <- string(p)
	return len(p), nil
}

func (w *streamWriter) SetWriteDeadline(d time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.deadlines = append(w.deadlines, d)
	return nil
}

// stream serves an event stream to w until ctx ends; the returned channel
// closes when the handler returns.
func (h *apiHarness) stream(ctx context.Context, w http.ResponseWriter) <-chan struct{} {
	done := make(chan struct{})
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, eventsPath, nil)
	req.Header.Set("Authorization", "Bearer "+testToken)
	go func() {
		h.srv.Handler().ServeHTTP(w, req)
		close(done)
	}()
	return done
}

// snapshotIDs parses a snapshot frame into the ids of each state, by key.
func snapshotIDs(t *testing.T, frame string) map[string][]string {
	t.Helper()
	data, ok := strings.CutPrefix(frame, "event: snapshot\ndata: ")
	if !ok || !strings.HasSuffix(data, "\n\n") || strings.Count(data, "\n") != 2 {
		t.Fatalf("frame %q is not one snapshot event", frame)
	}
	var snap snapshotJSON
	if err := json.Unmarshal([]byte(data), &snap); err != nil {
		t.Fatal(err)
	}
	out := map[string][]string{}
	for _, q := range snap.Queues {
		k := q.Image + "/" + q.Environment
		if q.Running != nil {
			out[k] = append(out[k], "running:"+q.Running.ID)
		}
		for _, b := range q.Pending {
			out[k] = append(out[k], "pending:"+b.ID)
		}
		for _, b := range q.Finished {
			out[k] = append(out[k], "finished:"+b.ID)
		}
	}
	return out
}

func wantIDs(t *testing.T, frame string, want ...string) {
	t.Helper()
	got := snapshotIDs(t, frame)["tool/lab"]
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("tool/lab = %v, want %v", got, want)
	}
}

func TestEventsSendASnapshotAtConnectThenOnEveryChange(t *testing.T) {
	h := newAPI(t, nil)
	h.mustSubmit(t, "r1")
	ctx, cancel := context.WithCancel(context.Background())
	w := newStreamWriter()
	done := h.stream(ctx, w)
	wantIDs(t, receive(t, w.frames, "connect frame"), "pending:r1")
	h.mustSubmit(t, "r2")
	wantIDs(t, receive(t, w.frames, "frame after a submit"), "pending:r1", "pending:r2")
	if rec := h.authed(t, http.MethodDelete, buildsPath+"/r1"); rec.Code != http.StatusOK {
		t.Fatalf("cancel = %d", rec.Code)
	}
	wantIDs(t, receive(t, w.frames, "frame after a cancel"), "pending:r2", "finished:r1")
	h.ticks.fire()
	if got := receive(t, w.frames, "keepalive"); got != keepaliveFrame {
		t.Fatalf("keepalive frame = %q, want %q", got, keepaliveFrame)
	}
	cancel()
	receive(t, done, "handler return after the client left")

	if got := w.header.Get("Content-Type"); got != "text/event-stream" {
		t.Errorf("Content-Type = %q", got)
	}
	if w.header.Get("Cache-Control") != "no-cache" || w.header.Get("X-Accel-Buffering") != "no" {
		t.Errorf("headers = %v, want no-cache and no buffering", w.header)
	}
	if len(h.ticks.periods) != 1 || h.ticks.periods[0] != KeepaliveInterval {
		t.Errorf("keepalive periods = %v, want [%v]", h.ticks.periods, KeepaliveInterval)
	}
}

func TestEventsSetAWriteDeadlineBeforeEveryFrame(t *testing.T) {
	h := newAPI(t, nil)
	h.srv.wallNow = h.clock.Now
	ctx, cancel := context.WithCancel(context.Background())
	w := newStreamWriter()
	done := h.stream(ctx, w)
	receive(t, w.frames, "connect frame")
	const later = time.Minute
	h.clock.Advance(later)
	h.mustSubmit(t, "r1")
	receive(t, w.frames, "frame after a submit")
	h.clock.Advance(later)
	h.ticks.fire()
	receive(t, w.frames, "keepalive")
	cancel()
	receive(t, done, "handler return")
	want := []time.Time{t0.Add(frameWriteTimeout), t0.Add(later + frameWriteTimeout),
		t0.Add(2*later + frameWriteTimeout)}
	if !slices.Equal(w.deadlines, want) {
		t.Fatalf("deadlines = %v, want %v", w.deadlines, want)
	}
}

func TestEventsGiveASlowClientTheLatestSnapshotOnly(t *testing.T) {
	h := newAPI(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := newStreamWriter()
	done := h.stream(ctx, w)
	// The stream makes its keepalive ticker once it holds its connect
	// snapshot, then blocks writing it while the test submits.
	receive(t, h.ticks.made, "keepalive ticker")
	h.mustSubmit(t, "r1")
	h.mustSubmit(t, "r2")
	h.mustSubmit(t, "r3")
	wantIDs(t, receive(t, w.frames, "connect frame"))
	wantIDs(t, receive(t, w.frames, "frame after three submits"), "pending:r1", "pending:r2", "pending:r3")
	h.ticks.fire()
	if got := receive(t, w.frames, "next frame"); got != keepaliveFrame {
		t.Fatalf("next frame = %q, want the keepalive: no backlog of snapshots", got)
	}
	cancel()
	receive(t, done, "handler return")
}

func TestEventsEndWhenTheServerCloses(t *testing.T) {
	h := newAPI(t, nil)
	w := newStreamWriter()
	done := h.stream(context.Background(), w)
	receive(t, w.frames, "connect frame")
	h.srv.Close()
	receive(t, done, "handler return after Close")
	want(t, h.authed(t, http.MethodGet, eventsPath), http.StatusServiceUnavailable, `{"error": "shutting down"}`)
}

func TestEventsRefuseStreamsOverTheCap(t *testing.T) {
	h := newAPI(t, func(o *Options) { o.MaxStreams = 1 })
	ctx, cancel := context.WithCancel(context.Background())
	w := newStreamWriter()
	done := h.stream(ctx, w)
	receive(t, w.frames, "connect frame")
	want(t, h.authed(t, http.MethodGet, eventsPath), http.StatusServiceUnavailable, `{"error": "too many event streams"}`)
	cancel()
	receive(t, done, "handler return")
	// The slot is free again.
	second := newStreamWriter()
	ctx, cancel = context.WithCancel(context.Background())
	done = h.stream(ctx, second)
	receive(t, second.frames, "connect frame of the next stream")
	cancel()
	receive(t, done, "handler return")
}

func TestEventsSnapshotFailureAtConnect(t *testing.T) {
	h := newAPI(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rec := h.callCtx(t, ctx, http.MethodGet, eventsPath, "", "Authorization", "Bearer "+testToken)
	want(t, rec, http.StatusInternalServerError, `{"error": "internal error"}`)
}

// TestEventsOverHTTP reads a stream through a real server, then shuts it
// down: Serve ends the stream rather than waiting ShutdownTimeout for it.
func TestEventsOverHTTP(t *testing.T) {
	h := newAPI(t, nil)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- h.srv.Serve(ctx, ln) }()
	req, _ := http.NewRequest(http.MethodGet, "http://"+ln.Addr().String()+eventsPath, nil)
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := resp.Header.Get("Content-Type"); resp.StatusCode != http.StatusOK || got != "text/event-stream" {
		t.Fatalf("status, type = %d, %q; want 200, text/event-stream", resp.StatusCode, got)
	}
	r := bufio.NewReader(resp.Body)
	wantIDs(t, readFrame(t, r))
	h.mustSubmit(t, "r1")
	wantIDs(t, readFrame(t, r), "pending:r1")
	stop()
	if err := receive(t, served, "Serve return"); err != nil {
		t.Fatalf("Serve = %v, want nil", err)
	}
}

// readFrame reads one SSE frame, up to its blank line.
func readFrame(t *testing.T, r *bufio.Reader) string {
	t.Helper()
	var frame strings.Builder
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("reading a frame: %v (so far %q)", err, frame.String())
		}
		frame.WriteString(line)
		if line == "\n" {
			return frame.String()
		}
	}
}

func TestEventsLinkTheRunningBuildsTask(t *testing.T) {
	h := runningWithLinks(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := newStreamWriter()
	done := h.stream(ctx, w)
	frame := receive(t, w.frames, "connect frame")
	data, ok := strings.CutPrefix(frame, "event: snapshot\ndata: ")
	if !ok {
		t.Fatalf("frame %q is not a snapshot event", frame)
	}
	var snap snapshotJSON
	if err := json.Unmarshal([]byte(data), &snap); err != nil {
		t.Fatal(err)
	}
	wantR1Links(t, "event", toolLabRunning(t, snap))
	cancel()
	receive(t, done, "handler return after the client left")
}
