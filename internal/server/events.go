package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"
)

const (
	// KeepaliveInterval spaces the comments that keep an idle stream open.
	KeepaliveInterval = 15 * time.Second
	// DefaultMaxStreams caps the open event streams.
	DefaultMaxStreams = 64
	// frameWriteTimeout bounds the write of one frame to a stalled client.
	frameWriteTimeout = 10 * time.Second
	snapshotEvent     = "snapshot"
	keepaliveFrame    = ": keepalive\n\n"
)

// events streams a snapshot event at connect and after every change of the
// queues or of a builder's state, and a keepalive comment every
// KeepaliveInterval, until the client leaves, a write or a snapshot fails,
// or the server shuts down. A slow client gets the latest snapshot, never
// a backlog: the scheduler and the monitor hold one pending signal per
// subscriber.
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	if err := s.streams.enter(); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer s.streams.leave()
	// Subscribed before the first snapshot, so no change falls between.
	changed, unsubscribe := s.opts.Scheduler.Subscribe()
	defer unsubscribe()
	buildersChanged, unsubscribeBuilders := s.subscribeBuilders()
	defer unsubscribeBuilders()
	snap, err := s.snapshot(r)
	if err != nil {
		s.internalError(w, "reading the queues failed", err)
		return
	}
	keepalive, stop := s.opts.Tick(KeepaliveInterval)
	defer stop()

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	stream := frameWriter{w: w, rc: http.NewResponseController(w), now: s.wallNow}
	err = stream.snapshot(snap)
	for err == nil {
		select {
		case <-r.Context().Done():
			return
		case <-s.streams.closing:
			return
		case <-changed:
			err = s.resend(r, stream)
		case <-buildersChanged:
			err = s.resend(r, stream)
		case <-keepalive:
			err = stream.write([]byte(keepaliveFrame))
		}
	}
	if r.Context().Err() == nil {
		s.opts.Log.Warn("event stream ended", "err", err)
	}
}

// resend writes a new snapshot event.
func (s *Server) resend(r *http.Request, stream frameWriter) error {
	snap, err := s.snapshot(r)
	if err != nil {
		return err
	}
	return stream.snapshot(snap)
}

// frameWriter writes whole SSE frames, each under its own write deadline.
type frameWriter struct {
	w   http.ResponseWriter
	rc  *http.ResponseController
	now func() time.Time
}

func (f frameWriter) snapshot(snap snapshotJSON) error {
	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	return f.write(fmt.Appendf(nil, "event: %s\ndata: %s\n\n", snapshotEvent, data))
}

func (f frameWriter) write(frame []byte) error {
	err := f.rc.SetWriteDeadline(f.now().Add(frameWriteTimeout))
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if _, err := f.w.Write(frame); err != nil {
		return err
	}
	return f.rc.Flush()
}
