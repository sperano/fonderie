package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
)

const (
	// MaxBodyBytes bounds a request body (16 KiB); more is a 413.
	MaxBodyBytes = 16 << 10
	// MaxRefLength bounds a submitted ref, in characters.
	MaxRefLength = 200
	// MaxActorLength bounds requestedBy and X-Fonderie-Actor, in
	// characters.
	MaxActorLength = 100
	// ActorHeader names who cancels (vigie forwards the Authentik user).
	ActorHeader = "X-Fonderie-Actor"
)

// submitRequest is the body of POST /api/v1/builds; other fields are
// ignored.
type submitRequest struct {
	ID          string `json:"id"`
	Image       string `json:"image"`
	Environment string `json:"environment"`
	Ref         string `json:"ref"`
	RequestedBy string `json:"requestedBy"`
}

// submit queues a manual build: 201 for a new one, 200 for an id already
// known (a reconnect). Either the API token or the dispatch signature
// admits it.
func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body over %d bytes", MaxBodyBytes))
			return
		}
		writeError(w, http.StatusBadRequest, "request body unreadable")
		return
	}
	if !s.auth.bearerOK(r) {
		switch status := s.auth.signatureRefusal(r, body); status {
		case 0:
		case http.StatusUnauthorized:
			unauthorized(w)
			return
		default:
			writeError(w, status, "forbidden")
			return
		}
	}
	req, problems := s.parseSubmit(body)
	setBuildID(r, req.ID)
	if len(problems) > 0 {
		writeJSON(w, http.StatusBadRequest, problemsJSON{Problems: problems})
		return
	}
	b, outcome, err := s.opts.Scheduler.Submit(r.Context(), queue.Request{
		ID: req.ID, Image: req.Image, Environment: req.Environment, Kind: store.KindManual,
		Ref: req.Ref, RequestedBy: req.RequestedBy, Source: store.SourceAPI,
	})
	if err != nil {
		s.internalError(w, "submitting a build failed", err)
		return
	}
	status := http.StatusCreated
	if outcome == queue.OutcomeExisting {
		status = http.StatusOK
	}
	writeJSON(w, status, toBuildJSON(b, s.opts.Now(), s.opts.Links))
}

// parseSubmit decodes body and lists every bad field of it; a body that is
// not one JSON object, alone, is the single problem "body: ...".
func (s *Server) parseSubmit(body []byte) (submitRequest, []string) {
	var req submitRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&req); err != nil || !atEOF(dec) {
		return submitRequest{}, []string{"body: not a JSON object of strings id, image, environment, ref, requestedBy"}
	}
	var problems []string
	if !store.ValidID(req.ID) {
		problems = append(problems, "id: "+store.IDRule)
	}
	problems = append(problems, s.catalogProblems(req.Image, req.Environment)...)
	if msg := lineProblem(req.Ref, MaxRefLength); msg != "" {
		problems = append(problems, "ref: "+msg)
	}
	if msg := lineProblem(req.RequestedBy, MaxActorLength); msg != "" {
		problems = append(problems, "requestedBy: "+msg)
	}
	return req, problems
}

// atEOF reports whether dec holds nothing but whitespace: More alone misses
// a stray '}' or ']'.
func atEOF(dec *json.Decoder) bool {
	var rest json.RawMessage
	return errors.Is(dec.Decode(&rest), io.EOF)
}

func (s *Server) catalogProblems(image, environment string) []string {
	_, err := s.opts.Catalog.Lookup(image, environment)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, catalog.ErrUnknownImage):
		return []string{fmt.Sprintf("image: %q is not in the catalogue", image)}
	case errors.Is(err, catalog.ErrWrongEnvironment):
		return []string{fmt.Sprintf("environment: image %q is not built for %q", image, environment)}
	}
	return []string{"image: " + err.Error()}
}

// lineProblem says why v is not a single line of 1 to limit characters;
// empty when it is.
func lineProblem(v string, limit int) string {
	switch {
	case v == "":
		return "required"
	case !utf8.ValidString(v):
		return "not UTF-8"
	case utf8.RuneCountInString(v) > limit:
		return fmt.Sprintf("over %d characters", limit)
	case strings.ContainsFunc(v, unicode.IsControl):
		return "must be a single line, without control characters"
	}
	return ""
}

func (s *Server) getBuild(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	setBuildID(r, id)
	b, err := s.opts.Scheduler.Get(r.Context(), id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "build not found")
	case err != nil:
		s.internalError(w, "reading a build failed", err)
	default:
		writeJSON(w, http.StatusOK, toBuildJSON(b, s.opts.Now(), s.opts.Links))
	}
}

// cancel cancels a build, recording ActorHeader as who did.
func (s *Server) cancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	setBuildID(r, id)
	actor := r.Header.Get(ActorHeader)
	if actor != "" {
		if msg := lineProblem(actor, MaxActorLength); msg != "" {
			writeJSON(w, http.StatusBadRequest, problemsJSON{Problems: []string{ActorHeader + ": " + msg}})
			return
		}
	}
	b, err := s.opts.Scheduler.CancelBy(r.Context(), id, actor)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "build not found")
	case errors.Is(err, queue.ErrNotCancellable):
		s.notCancellable(w, r, id)
	case err != nil:
		s.internalError(w, "cancelling a build failed", err)
	default:
		writeJSON(w, http.StatusOK, toBuildJSON(b, s.opts.Now(), s.opts.Links))
	}
}

// notCancellable answers 409 with the state the finished build is in.
func (s *Server) notCancellable(w http.ResponseWriter, r *http.Request, id string) {
	b, err := s.opts.Scheduler.Get(r.Context(), id)
	if err != nil {
		s.internalError(w, "reading a build failed", err)
		return
	}
	writeJSON(w, http.StatusConflict, errorJSON{Error: "not cancellable", State: b.State})
}

func (s *Server) queues(w http.ResponseWriter, r *http.Request) {
	snap, err := s.snapshot(r)
	if err != nil {
		s.internalError(w, "reading the queues failed", err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) snapshot(r *http.Request) (snapshotJSON, error) {
	queues, err := s.snaps.get(r.Context())
	if err != nil {
		return snapshotJSON{}, err
	}
	snap := toSnapshotJSON(queues, s.opts.Now(), s.opts.Links)
	snap.Builders = s.buildersList()
	return snap, nil
}

// internalError logs err and answers 500 without it: the cause may name
// internals.
func (s *Server) internalError(w http.ResponseWriter, msg string, err error) {
	s.opts.Log.Error(msg, "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}
