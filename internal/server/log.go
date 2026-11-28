package server

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/sperano/fonderie/internal/store"
)

// probePaths are logged at debug level: the kubelet calls them every few
// seconds.
var probePaths = map[string]bool{"/healthz": true, "/readyz": true}

type logFieldsKey struct{}

// logFields are what a handler adds to its request's log line.
type logFields struct {
	buildID string
}

// setBuildID names the build r is about in its log line; an id that is not
// a valid one (any length, any bytes) is left out.
func setBuildID(r *http.Request, id string) {
	if f, ok := r.Context().Value(logFieldsKey{}).(*logFields); ok && store.ValidID(id) {
		f.buildID = id
	}
}

// statusWriter records the status a handler answered with.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

// Unwrap lets http.ResponseController reach the connection (the event
// stream's flushes and deadlines).
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// logRequests logs one line per request when it ends: method, path,
// status, duration and the build id. Never a header, so never the token
// or the signature.
func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := s.opts.Now()
		fields := &logFields{}
		sw := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(sw, r.WithContext(context.WithValue(r.Context(), logFieldsKey{}, fields)))
		level := slog.LevelInfo
		if probePaths[r.URL.Path] {
			level = slog.LevelDebug
		}
		attrs := []slog.Attr{
			slog.String("method", r.Method), slog.String("path", r.URL.Path),
			slog.Int("status", statusOrOK(sw.status)),
			slog.Duration("duration", s.opts.Now().Sub(start)),
		}
		if fields.buildID != "" {
			attrs = append(attrs, slog.String("build", fields.buildID))
		}
		s.opts.Log.LogAttrs(r.Context(), level, "request", attrs...)
	})
}

// statusOrOK is the status of a handler that wrote nothing: 200.
func statusOrOK(status int) int {
	if status == 0 {
		return http.StatusOK
	}
	return status
}
