package server

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/sperano/fonderie/internal/links"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
)

// jsonContentType is every API response's type but the event stream's.
const jsonContentType = "application/json; charset=utf-8"

// buildJSON is a build as the API shows it; the optional fields are left
// out when unset. Times are UTC, RFC 3339.
type buildJSON struct {
	ID          string       `json:"id"`
	Image       string       `json:"image"`
	Environment string       `json:"environment"`
	Kind        store.Kind   `json:"kind"`
	Ref         string       `json:"ref"`
	Branch      string       `json:"branch,omitempty"`
	SHA         string       `json:"sha,omitempty"`
	State       store.State  `json:"state"`
	Reason      string       `json:"reason,omitempty"`
	RequestedBy string       `json:"requestedBy"`
	Source      store.Source `json:"source"`
	Attempt     int          `json:"attempt"`
	// RateLimited is how many earlier attempts GitHub rate-limited (not
	// counted against maxAttempts).
	RateLimited int             `json:"rateLimitedAttempts,omitempty"`
	TaskName    string          `json:"taskName,omitempty"`
	CreatedAt   time.Time       `json:"createdAt"`
	NotBefore   *time.Time      `json:"notBefore,omitempty"`
	FirstSeenAt *time.Time      `json:"firstSeenAt,omitempty"`
	StartedAt   *time.Time      `json:"startedAt,omitempty"`
	FinishedAt  *time.Time      `json:"finishedAt,omitempty"`
	CancelledBy string          `json:"cancelledBy,omitempty"`
	MergedIDs   []string        `json:"mergedIds,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	Links       *linksJSON      `json:"links,omitempty"`
}

// linksJSON is a build's links into Lucarne and Sillage; each is left out
// when it cannot be made, and the object when neither can.
type linksJSON struct {
	Lucarne string `json:"lucarne,omitempty"`
	Sillage string `json:"sillage,omitempty"`
}

// toBuildJSON shows b at now, with queue.ShownReason as its reason and
// the links lc makes.
func toBuildJSON(b store.Build, now time.Time, lc links.Config) buildJSON {
	j := buildJSON{
		ID: b.ID, Image: b.Image, Environment: b.Environment, Kind: b.Kind, Ref: b.Ref,
		Branch: b.Branch, SHA: b.SHA, State: b.State, Reason: queue.ShownReason(b, now),
		RequestedBy: b.RequestedBy, Source: b.Source, Attempt: b.Attempt, TaskName: b.TaskName,
		RateLimited: b.RateLimitedAttempts,
		CreatedAt:   b.CreatedAt.UTC(), NotBefore: utc(b.NotBefore), FirstSeenAt: utc(b.FirstSeenAt),
		StartedAt: utc(b.StartedAt), FinishedAt: utc(b.FinishedAt), CancelledBy: b.CancelledBy,
		MergedIDs: b.MergedIDs, Result: b.Result,
	}
	if l := lc.For(b); l != (links.Links{}) {
		j.Links = &linksJSON{Lucarne: l.Lucarne, Sillage: l.Sillage}
	}
	return j
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := t.UTC()
	return &v
}

// queueJSON is one key's queue: running is null when the key is idle.
type queueJSON struct {
	Image       string      `json:"image"`
	Environment string      `json:"environment"`
	Running     *buildJSON  `json:"running"`
	Pending     []buildJSON `json:"pending"`
	Finished    []buildJSON `json:"finished"`
}

// snapshotJSON is GET /api/v1/queues and every event of the stream.
// Builders is nil, and left out, when the probes are off; [] before the
// first probes end.
type snapshotJSON struct {
	GeneratedAt time.Time     `json:"generatedAt"`
	Queues      []queueJSON   `json:"queues"`
	Builders    []builderJSON `json:"builders,omitzero"`
}

func toSnapshotJSON(queues []queue.Queue, now time.Time, lc links.Config) snapshotJSON {
	out := snapshotJSON{GeneratedAt: now.UTC(), Queues: make([]queueJSON, 0, len(queues))}
	for _, q := range queues {
		j := queueJSON{Image: q.Image, Environment: q.Environment,
			Pending: buildsJSON(q.Pending, now, lc), Finished: buildsJSON(q.Finished, now, lc)}
		if q.Running != nil {
			r := toBuildJSON(*q.Running, now, lc)
			j.Running = &r
		}
		out.Queues = append(out.Queues, j)
	}
	return out
}

// buildsJSON is never nil, so an empty list is [] rather than null.
func buildsJSON(bs []store.Build, now time.Time, lc links.Config) []buildJSON {
	out := make([]buildJSON, 0, len(bs))
	for _, b := range bs {
		out = append(out, toBuildJSON(b, now, lc))
	}
	return out
}

// errorJSON is the body of an error answer; State is set on a 409.
type errorJSON struct {
	Error string      `json:"error"`
	State store.State `json:"state,omitempty"`
}

// problemsJSON is the body of a 400: one line per bad field.
type problemsJSON struct {
	Problems []string `json:"problems"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		status, body = http.StatusInternalServerError, []byte(`{"error":"internal error"}`)
	}
	w.Header().Set("Content-Type", jsonContentType)
	w.WriteHeader(status)
	_, _ = w.Write(append(body, '\n'))
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorJSON{Error: msg})
}
