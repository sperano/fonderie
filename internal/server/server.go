// Package server is fonderie's HTTP server. This version serves only the
// probes: GET /healthz (the process is up) and GET /readyz (the scheduler
// has recovered its running builds and the database answers a query
// within ReadyTimeout).
package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"
)

const (
	// ReadyTimeout bounds the database check of /readyz.
	ReadyTimeout = 2 * time.Second
	// ShutdownTimeout bounds the wait for in-flight requests on shutdown.
	ShutdownTimeout = 10 * time.Second
	// readHeaderTimeout bounds a client sending its request headers.
	readHeaderTimeout = 10 * time.Second
	// readTimeout bounds reading a whole request; the probes have no body.
	readTimeout = 10 * time.Second
	// writeTimeout bounds a response; it outlasts ReadyTimeout.
	writeTimeout = 3 * ReadyTimeout
	// idleTimeout closes a keep-alive connection left unused.
	idleTimeout = 60 * time.Second
)

// Pinger checks the database: store.Store's Ping (SELECT 1).
type Pinger interface {
	Ping(ctx context.Context) error
}

// Server serves the probes.
type Server struct {
	db Pinger
	// started reports whether the scheduler recovered its running builds.
	started func() bool
	log     *slog.Logger
}

// New returns a server checking started, then db, for readiness.
func New(db Pinger, started func() bool, log *slog.Logger) *Server {
	return &Server{db: db, started: started, log: log}
}

// Handler routes the server's endpoints.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /readyz", s.readyz)
	return mux
}

func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeText(w, http.StatusOK, "ok")
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	if !s.started() {
		writeText(w, http.StatusServiceUnavailable, "starting")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), ReadyTimeout)
	defer cancel()
	if err := s.db.Ping(ctx); err != nil {
		// The cause goes to the log only: the probe body is unauthenticated.
		s.log.Warn("readiness check failed", "err", err)
		writeText(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeText(w, http.StatusOK, "ok")
}

func writeText(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body + "\n"))
}

// httpServer is the server Serve runs. Its requests' context is ctx without
// its cancellation, so SIGTERM does not cut short a request in flight.
func (s *Server) httpServer(ctx context.Context) *http.Server {
	return &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		BaseContext:       func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
	}
}

// Serve serves on ln until ctx is done (SIGTERM in main), then shuts down
// gracefully: it stops accepting, lets in-flight requests finish within
// ShutdownTimeout and returns nil, or the shutdown error when requests
// outlast it. A listener failure is returned.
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
