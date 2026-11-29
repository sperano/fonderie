package server

import (
	"net/http"
	"time"

	"github.com/sperano/fonderie/internal/builders"
)

// errBuildersOff is the 404 of GET /api/v1/builders without probes.
const errBuildersOff = "builder probes not configured"

// Builders is the part of *builders.Monitor the API shows.
type Builders interface {
	Snapshot() []builders.Status
	Subscribe() (<-chan struct{}, func())
}

// builderJSON is a builder's latest probe; error is left out when healthy.
type builderJSON struct {
	Platform  string         `json:"platform"`
	Address   string         `json:"address"`
	State     builders.State `json:"state"`
	Workers   int            `json:"workers"`
	CheckedAt time.Time      `json:"checkedAt"`
	Since     time.Time      `json:"since"`
	Error     string         `json:"error,omitempty"`
}

// buildersJSON is GET /api/v1/builders.
type buildersJSON struct {
	GeneratedAt time.Time     `json:"generatedAt"`
	Builders    []builderJSON `json:"builders"`
}

// buildersList is the latest probes, never nil (an empty list is []);
// nil when the probes are off.
func (s *Server) buildersList() []builderJSON {
	if s.opts.Builders == nil {
		return nil
	}
	sts := s.opts.Builders.Snapshot()
	out := make([]builderJSON, 0, len(sts))
	for _, st := range sts {
		out = append(out, builderJSON{Platform: st.Platform, Address: st.Address, State: st.State,
			Workers: st.Workers, CheckedAt: st.CheckedAt.UTC(), Since: st.Since.UTC(), Error: st.Error})
	}
	return out
}

func (s *Server) builders(w http.ResponseWriter, _ *http.Request) {
	if s.opts.Builders == nil {
		writeError(w, http.StatusNotFound, errBuildersOff)
		return
	}
	writeJSON(w, http.StatusOK, buildersJSON{GeneratedAt: s.opts.Now().UTC(), Builders: s.buildersList()})
}

// subscribeBuilders subscribes to the builders' state changes; without
// probes the channel is nil, so it never fires.
func (s *Server) subscribeBuilders() (<-chan struct{}, func()) {
	if s.opts.Builders == nil {
		return nil, func() {}
	}
	return s.opts.Builders.Subscribe()
}
