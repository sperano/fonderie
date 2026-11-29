package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// fakeDB answers Ping with err, recording the time its context had left.
type fakeDB struct {
	err         error
	left        time.Duration
	hasDeadline bool
}

func (f *fakeDB) Ping(ctx context.Context) error {
	var deadline time.Time
	deadline, f.hasDeadline = ctx.Deadline()
	f.left = time.Until(deadline)
	return f.err
}

func get(t *testing.T, h http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	return rec
}

func started() bool { return true }

func discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

func TestHealthz(t *testing.T) {
	rec := get(t, New(Options{DB: &fakeDB{err: errors.New("down")}, Started: started, Log: discard()}).Handler(), http.MethodGet, "/healthz")
	if rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("healthz = %d %q, want 200 ok (whatever the database)", rec.Code, rec.Body.String())
	}
}

func TestReadyzWhenTheDatabaseAnswers(t *testing.T) {
	db := &fakeDB{}
	rec := get(t, New(Options{DB: db, Started: started, Log: discard()}).Handler(), http.MethodGet, "/readyz")
	if rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("readyz = %d %q, want 200 ok", rec.Code, rec.Body.String())
	}
	if !db.hasDeadline || db.left <= 0 || db.left > ReadyTimeout {
		t.Fatalf("ping had %v left (deadline set: %v), want at most %v", db.left, db.hasDeadline, ReadyTimeout)
	}
}

func TestReadyzWhenTheDatabaseFails(t *testing.T) {
	db := &fakeDB{err: errors.New("dial tcp 10.0.0.1:5432: secret detail")}
	rec := get(t, New(Options{DB: db, Started: started, Log: discard()}).Handler(), http.MethodGet, "/readyz")
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "database unavailable\n" {
		t.Fatalf("readyz = %d %q, want 503 without the cause", rec.Code, rec.Body.String())
	}
}

func TestProbesRefuseOtherMethods(t *testing.T) {
	h := New(Options{DB: &fakeDB{}, Started: started, Log: discard()}).Handler()
	for _, path := range []string{"/healthz", "/readyz"} {
		if rec := get(t, h, http.MethodPost, path); rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST %s = %d, want 405", path, rec.Code)
		}
	}
	if rec := get(t, h, http.MethodGet, "/api/v1/nope"); rec.Code != http.StatusNotFound {
		t.Errorf("GET /api/v1/nope = %d, want 404", rec.Code)
	}
}

// blockingDB holds Ping until released, to keep a request in flight, then
// fails it when the request's context was cancelled meanwhile.
type blockingDB struct {
	entered chan struct{}
	release chan struct{}
}

func (b *blockingDB) Ping(ctx context.Context) error {
	close(b.entered)
	<-b.release
	return ctx.Err()
}

// stepTimeout bounds each wait of the shutdown test, so a stuck step fails
// it instead of hanging until the package timeout.
const stepTimeout = 5 * time.Second

func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(stepTimeout):
		t.Fatalf("no %s within %v", what, stepTimeout)
		var zero T
		return zero
	}
}

func TestHTTPServerTimeouts(t *testing.T) {
	srv := New(Options{DB: &fakeDB{}, Started: started, Log: discard()}).httpServer(context.Background())
	got := [4]time.Duration{srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout}
	want := [4]time.Duration{10 * time.Second, 10 * time.Second, 6 * time.Second, time.Minute}
	if got != want {
		t.Fatalf("timeouts (read header, read, write, idle) = %v, want %v", got, want)
	}
}

func TestServeShutsDownGracefully(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	db := &blockingDB{entered: make(chan struct{}), release: make(chan struct{})}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- New(Options{DB: db, Started: started, Log: discard()}).Serve(ctx, ln) }()

	type answer struct {
		status int
		body   string
		err    error
	}
	answered := make(chan answer, 1)
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String() + "/readyz")
		if err != nil {
			answered <- answer{err: err}
			return
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		answered <- answer{resp.StatusCode, string(body), err}
	}()
	receive(t, db.entered, "readiness ping")
	stop()
	close(db.release)

	a := receive(t, answered, "answer")
	if a.err != nil || a.status != http.StatusOK || a.body != "ok\n" {
		t.Fatalf("in-flight request = %d %q %v, want 200 ok (its context not cancelled)", a.status, a.body, a.err)
	}
	if err := receive(t, served, "Serve return"); err != nil {
		t.Fatalf("Serve = %v, want nil after shutdown", err)
	}
	if conn, err := net.Dial("tcp", ln.Addr().String()); err == nil {
		conn.Close()
		t.Fatal("the listener still accepts after shutdown")
	}
}

func TestServeReturnsAListenerFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
	err = New(Options{DB: &fakeDB{}, Started: started, Log: discard()}).Serve(context.Background(), ln)
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Serve = %v, want net.ErrClosed", err)
	}
}

func TestReadyzBeforeTheSchedulerStarted(t *testing.T) {
	db := &fakeDB{}
	rec := get(t, New(Options{DB: db, Started: func() bool { return false }, Log: discard()}).Handler(), http.MethodGet, "/readyz")
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "starting\n" {
		t.Fatalf("readyz = %d %q, want 503 starting", rec.Code, rec.Body.String())
	}
	if db.hasDeadline {
		t.Fatal("readyz pinged the database before the scheduler started")
	}
}

func TestWebhookRouteServesTheWebhook(t *testing.T) {
	var got string
	hook := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Method + " " + r.URL.Path
		w.WriteHeader(http.StatusAccepted)
	})
	h := New(Options{DB: &fakeDB{}, Started: started, Log: discard(), Webhook: hook}).Handler()
	rec := get(t, h, http.MethodPost, "/webhook/github")
	if rec.Code != http.StatusAccepted || got != "POST /webhook/github" {
		t.Fatalf("POST /webhook/github = %d, webhook saw %q; want 202 from the webhook", rec.Code, got)
	}
	if rec := get(t, h, http.MethodGet, "/webhook/github"); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /webhook/github = %d, want 405", rec.Code)
	}
}

func TestWebhookRouteWithoutAWebhookIs404(t *testing.T) {
	rec := get(t, New(Options{DB: &fakeDB{}, Started: started, Log: discard()}).Handler(), http.MethodPost, "/webhook/github")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("POST /webhook/github = %d, want 404", rec.Code)
	}
}
