// Package server is fonderie's HTTP server: the probes (GET /healthz, GET
// /readyz) and the API under /api/v1 (submit, get and cancel builds, list
// the queues and the builders' health, and the SSE stream of them). DEPLOYMENT.md's "API" section and
// docs/openapi.yaml describe every route.
package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/links"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
)

const (
	// ReadyTimeout bounds the database check of /readyz.
	ReadyTimeout = 2 * time.Second
	// ShutdownTimeout bounds the wait for in-flight requests on shutdown.
	ShutdownTimeout = 10 * time.Second
	// readHeaderTimeout bounds a client sending its request headers.
	readHeaderTimeout = 10 * time.Second
	// readTimeout bounds reading a whole request (a body is at most
	// MaxBodyBytes).
	readTimeout = 10 * time.Second
	// writeTimeout bounds a response; it outlasts ReadyTimeout. The event
	// stream sets a deadline per frame instead.
	writeTimeout = 3 * ReadyTimeout
	// idleTimeout closes a keep-alive connection left unused.
	idleTimeout = 60 * time.Second
)

// Pinger checks the database: store.Store's Ping (SELECT 1).
type Pinger interface {
	Ping(ctx context.Context) error
}

// Scheduler is the part of *queue.Scheduler the API drives.
type Scheduler interface {
	Submit(ctx context.Context, r queue.Request) (store.Build, queue.Outcome, error)
	Get(ctx context.Context, id string) (store.Build, error)
	CancelBy(ctx context.Context, id, by string) (store.Build, error)
	Snapshot(ctx context.Context) ([]queue.Queue, error)
	Subscribe() (<-chan struct{}, func())
}

// Catalog is the part of *catalog.Catalog a submit is checked against.
type Catalog interface {
	Lookup(image, environment string) (catalog.Image, error)
}

// Options wires the server.
type Options struct {
	DB Pinger
	// Started reports whether the scheduler recovered its running builds.
	Started   func() bool
	Scheduler Scheduler
	Catalog   Catalog
	// DispatchKeyFile holds the key of X-Kelos-Signature-256 and
	// APITokenFile the bearer token; each is read at every request, so a
	// rotated Secret applies at once. Empty turns the scheme off.
	DispatchKeyFile string
	APITokenFile    string
	Log             *slog.Logger
	// Now stamps the snapshots; nil is time.Now.
	Now func() time.Time
	// Tick returns a channel firing every d and the func stopping it; nil
	// is a time.Ticker.
	Tick func(d time.Duration) (<-chan time.Time, func())
	// MaxStreams caps the open event streams; zero is DefaultMaxStreams.
	MaxStreams int
	// Webhook serves POST /webhook/github (*github.Webhook); nil answers
	// 404.
	Webhook http.Handler
	// Builders is the builder probes (*builders.Monitor); nil when they
	// are off: the snapshot has no builders and GET /api/v1/builders
	// answers 404. Leave it unset rather than a nil *builders.Monitor.
	Builders Builders
	// Links makes each build's Lucarne and Sillage links; the zero value
	// makes none.
	Links links.Config
}

// Server serves the probes and the API.
type Server struct {
	opts Options
	auth authenticator
	// streams counts the open event streams; closing ends them.
	streams streams
	// snaps shares the reads of the queues between the streams.
	snaps *snapshots
	// wallNow sets the event frames' write deadlines. It is time.Now, not
	// Options.Now, because the connection's deadlines run on the real clock;
	// tests replace it to check the deadlines set.
	wallNow func() time.Time
}

// New returns a server over opts.
func New(opts Options) *Server {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Tick == nil {
		opts.Tick = tick
	}
	if opts.MaxStreams <= 0 {
		opts.MaxStreams = DefaultMaxStreams
	}
	s := &Server{
		opts:    opts,
		auth:    authenticator{keyFile: opts.DispatchKeyFile, tokenFile: opts.APITokenFile, log: opts.Log},
		streams: streams{max: opts.MaxStreams, closing: make(chan struct{})},
		wallNow: time.Now,
	}
	// Bound at the read: a server for the probes alone has no Scheduler.
	s.snaps = &snapshots{read: func(ctx context.Context) ([]queue.Queue, error) {
		return s.opts.Scheduler.Snapshot(ctx)
	}}
	return s
}

func tick(d time.Duration) (<-chan time.Time, func()) {
	t := time.NewTicker(d)
	return t.C, t.Stop
}

// route is one endpoint; the openapi test checks each is documented.
type route struct {
	method, path string
	handler      func(*Server) http.HandlerFunc
}

var routes = []route{
	{http.MethodGet, "/healthz", func(s *Server) http.HandlerFunc { return s.healthz }},
	{http.MethodGet, "/readyz", func(s *Server) http.HandlerFunc { return s.readyz }},
	{http.MethodPost, "/api/v1/builds", func(s *Server) http.HandlerFunc { return s.submit }},
	{http.MethodGet, "/api/v1/builds/{id}", func(s *Server) http.HandlerFunc { return s.bearer(s.getBuild) }},
	{http.MethodDelete, "/api/v1/builds/{id}", func(s *Server) http.HandlerFunc { return s.bearer(s.cancel) }},
	{http.MethodGet, "/api/v1/queues", func(s *Server) http.HandlerFunc { return s.bearer(s.queues) }},
	{http.MethodGet, "/api/v1/events", func(s *Server) http.HandlerFunc { return s.bearer(s.events) }},
	{http.MethodGet, "/api/v1/builders", func(s *Server) http.HandlerFunc { return s.bearer(s.builders) }},
	// The webhook checks its own signature (X-Hub-Signature-256).
	{http.MethodPost, "/webhook/github", func(s *Server) http.HandlerFunc { return s.webhook }},
}

// Handler routes the server's endpoints, logging every request.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	for _, r := range routes {
		mux.HandleFunc(r.method+" "+r.path, r.handler(s))
	}
	return s.logRequests(mux)
}

func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeText(w, http.StatusOK, "ok")
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	if !s.opts.Started() {
		writeText(w, http.StatusServiceUnavailable, "starting")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), ReadyTimeout)
	defer cancel()
	if err := s.opts.DB.Ping(ctx); err != nil {
		// The cause goes to the log only: the probe body is unauthenticated.
		s.opts.Log.Warn("readiness check failed", "err", err)
		writeText(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeText(w, http.StatusOK, "ok")
}

func (s *Server) webhook(w http.ResponseWriter, r *http.Request) {
	if s.opts.Webhook == nil {
		http.NotFound(w, r)
		return
	}
	s.opts.Webhook.ServeHTTP(w, r)
}

func writeText(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body + "\n"))
}

// Close ends the open event streams and refuses new ones; the other
// requests are still served, for a graceful shutdown.
func (s *Server) Close() { s.streams.close() }

// httpServer is the server Serve runs. Its requests' context is ctx without
// its cancellation, so SIGTERM does not cut short a request in flight; the
// event streams end when the shutdown starts (Close).
func (s *Server) httpServer(ctx context.Context) *http.Server {
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		BaseContext:       func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
	}
	srv.RegisterOnShutdown(s.Close)
	return srv
}

// Serve serves on ln until ctx is done (SIGTERM in main), then shuts down
// gracefully: it ends the event streams, stops accepting, lets in-flight
// requests finish within ShutdownTimeout and returns nil, or the shutdown
// error when requests outlast it. A listener failure is returned.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	srv := s.httpServer(ctx)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// streams counts the open event streams under max and ends them on close.
type streams struct {
	mu        sync.Mutex
	open, max int
	closing   chan struct{}
	closed    bool
}

// Why a stream is refused.
var (
	errTooManyStreams = errors.New("too many event streams")
	errShuttingDown   = errors.New("shutting down")
)

// enter admits a stream; leave must follow.
func (st *streams) enter() error {
	st.mu.Lock()
	defer st.mu.Unlock()
	switch {
	case st.closed:
		return errShuttingDown
	case st.open >= st.max:
		return errTooManyStreams
	}
	st.open++
	return nil
}

func (st *streams) leave() {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.open--
}

func (st *streams) close() {
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.closed {
		st.closed = true
		close(st.closing)
	}
}
