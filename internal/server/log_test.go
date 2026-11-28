package server

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
)

// logLines decodes the JSON log lines of buf.
func logLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.Lines(buf.String()) {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		delete(m, "time")
		out = append(out, m)
	}
	return out
}

func TestRequestsAreLoggedWithoutCredentials(t *testing.T) {
	h := newAPI(t, nil)
	body := submitBody("r1")
	signature := sign(testKey, body)
	h.call(t, http.MethodPost, buildsPath, body, SignatureHeader, signature)
	h.authed(t, http.MethodGet, buildsPath+"/r1")
	h.authed(t, http.MethodGet, buildsPath+"/Not_An_Id")
	h.authed(t, http.MethodGet, "/api/v1/queues")
	got := logLines(t, h.logs)
	line := func(method, path string, status int, build string) map[string]any {
		m := map[string]any{"level": "INFO", "msg": "request", "method": method, "path": path,
			"status": float64(status), "duration": float64(0)}
		if build != "" {
			m["build"] = build
		}
		return m
	}
	want := []map[string]any{
		line(http.MethodPost, buildsPath, http.StatusCreated, "r1"),
		line(http.MethodGet, buildsPath+"/r1", http.StatusOK, "r1"),
		line(http.MethodGet, buildsPath+"/Not_An_Id", http.StatusNotFound, ""),
		line(http.MethodGet, "/api/v1/queues", http.StatusOK, ""),
	}
	gotJSON, _ := json.Marshal(got)
	wantJSON, _ := json.Marshal(want)
	if !bytes.Equal(gotJSON, wantJSON) {
		t.Fatalf("log =\n%s\nwant\n%s", gotJSON, wantJSON)
	}
	for _, secret := range []string{testToken, signature[len("sha256="):]} {
		if strings.Contains(h.logs.String(), secret) {
			t.Fatalf("the log holds a credential: %s", h.logs)
		}
	}
}

func TestProbesAreLoggedAtDebugLevel(t *testing.T) {
	for _, tc := range []struct {
		level slog.Level
		lines int
	}{{slog.LevelInfo, 0}, {slog.LevelDebug, 2}} {
		var buf bytes.Buffer
		h := newAPI(t, func(o *Options) {
			o.Log = slog.New(slog.NewJSONHandler(syncWriter{w: &buf}, &slog.HandlerOptions{Level: tc.level}))
		})
		h.call(t, http.MethodGet, "/healthz", "")
		h.call(t, http.MethodGet, "/readyz", "")
		got := logLines(t, &buf)
		if len(got) != tc.lines {
			t.Fatalf("at %v: %d lines, want %d: %v", tc.level, len(got), tc.lines, got)
		}
		for _, l := range got {
			if l["level"] != "DEBUG" || l["status"] != float64(http.StatusOK) {
				t.Fatalf("probe line %v, want DEBUG status 200", l)
			}
		}
	}
}

func TestStatusOfAHandlerWritingNothing(t *testing.T) {
	if got := statusOrOK(0); got != http.StatusOK {
		t.Fatalf("statusOrOK(0) = %d", got)
	}
	if got := statusOrOK(http.StatusTeapot); got != http.StatusTeapot {
		t.Fatalf("statusOrOK(418) = %d", got)
	}
}
