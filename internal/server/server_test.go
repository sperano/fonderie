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

func discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

func TestHealthz(t *testing.T) {
	rec := get(t, New(&fakeDB{err: errors.New("down")}, discard()).Handler(), http.MethodGet, "/healthz")
	if rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("healthz = %d %q, want 200 ok (whatever the database)", rec.Code, rec.Body.String())
	}
}

func TestReadyzWhenTheDatabaseAnswers(t *testing.T) {
	db := &fakeDB{}
	rec := get(t, New(db, discard()).Handler(), http.MethodGet, "/readyz")
	if rec.Code != http.StatusOK || rec.Body.String() != "ok\n" {
		t.Fatalf("readyz = %d %q, want 200 ok", rec.Code, rec.Body.String())
	}
	if !db.hasDeadline || db.left <= 0 || db.left > ReadyTimeout {
		t.Fatalf("ping had %v left (deadline set: %v), want at most %v", db.left, db.hasDeadline, ReadyTimeout)
	}
}

func TestReadyzWhenTheDatabaseFails(t *testing.T) {
	db := &fakeDB{err: errors.New("dial tcp 10.0.0.1:5432: secret detail")}
	rec := get(t, New(db, discard()).Handler(), http.MethodGet, "/readyz")
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "database unavailable\n" {
		t.Fatalf("readyz = %d %q, want 503 without the cause", rec.Code, rec.Body.String())
	}
}

func TestProbesRefuseOtherMethods(t *testing.T) {
	h := New(&fakeDB{}, discard()).Handler()
	for _, path := range []string{"/healthz", "/readyz"} {
		if rec := get(t, h, http.MethodPost, path); rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("POST %s = %d, want 405", path, rec.Code)
		}
	}
	if rec := get(t, h, http.MethodGet, "/api/v1/queues"); rec.Code != http.StatusNotFound {
		t.Errorf("GET /api/v1/queues = %d, want 404", rec.Code)
	}
}

// blockingDB holds Ping until released, to keep a request in flight.
type blockingDB struct {
	entered chan struct{}
	release chan struct{}
}

func (b *blockingDB) Ping(context.Context) error {
	close(b.entered)
	<-b.release
	return nil
}

func TestServeShutsDownGracefully(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	db := &blockingDB{entered: make(chan struct{}), release: make(chan struct{})}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- New(db, discard()).Serve(ctx, ln) }()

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
	<-db.entered
	stop()
	close(db.release)

	a := <-answered
	if a.err != nil || a.status != http.StatusOK || a.body != "ok\n" {
		t.Fatalf("in-flight request = %d %q %v, want 200 ok", a.status, a.body, a.err)
	}
	if err := <-served; err != nil {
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
	err = New(&fakeDB{}, discard()).Serve(context.Background(), ln)
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Serve = %v, want net.ErrClosed", err)
	}
}
