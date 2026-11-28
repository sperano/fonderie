package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/sperano/fonderie/internal/config"
	"github.com/sperano/fonderie/internal/store"
	"github.com/sperano/fonderie/internal/store/storetest"
)

type env map[string]string

func (e env) get(name string) string { return e[name] }

func runWith(args []string, e env) (int, string) {
	var stderr bytes.Buffer
	code := run(context.Background(), args, e.get, &stderr, deps{kube: noKube})
	return code, stderr.String()
}

// loggedError returns the message and err attribute of the first JSON log
// line at level ERROR in out.
func loggedError(t *testing.T, out string) (msg, errText string) {
	t.Helper()
	for line := range strings.Lines(out) {
		var rec struct{ Level, Msg, Err string }
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if rec.Level == "ERROR" {
			return rec.Msg, rec.Err
		}
	}
	t.Fatalf("no ERROR line in %q", out)
	return "", ""
}

func TestRunUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"build"}, {"serve", "extra"}} {
		code, out := runWith(args, env{})
		if code != exitUsage || out != usage+"\n" {
			t.Errorf("run(%q) = %d %q, want %d and the usage", args, code, out, exitUsage)
		}
	}
}

func TestMigrateRequiresTheDatabaseURL(t *testing.T) {
	code, out := runWith([]string{"migrate"}, env{})
	msg, errText := loggedError(t, out)
	if code != exitFailure || msg != "migrate failed" || errText != "FONDERIE_DATABASE_URL is required" {
		t.Fatalf("migrate = %d %q %q", code, msg, errText)
	}
}

func TestServeRefusesAnInvalidConfiguration(t *testing.T) {
	code, out := runWith([]string{"serve"}, env{config.EnvListen: "nope"})
	_, errText := loggedError(t, out)
	want := "FONDERIE_DATABASE_URL is required\nFONDERIE_LISTEN: \"nope\" is not host:port\n" +
		"FONDERIE_CATALOG_FILE is required\nFONDERIE_TASK_TEMPLATE_FILE is required"
	if code != exitFailure || errText != want {
		t.Fatalf("serve = %d %q, want %d %q", code, errText, exitFailure, want)
	}
}

func TestServeRefusesABehindSchema(t *testing.T) {
	dbURL := storetest.Database(t)
	code, out := runWith([]string{"serve"}, serveEnv(dbURL))
	_, errText := loggedError(t, out)
	want := "database schema is behind: it is at version 0, this binary needs 3: run `fonderie migrate` first"
	if code != exitFailure || errText != want {
		t.Fatalf("serve = %d %q, want %d %q", code, errText, exitFailure, want)
	}
}

func TestMigrateAppliesTheSchemaOnce(t *testing.T) {
	dbURL := storetest.Database(t)
	e := env{config.EnvDatabaseURL: dbURL}
	for i := range 2 {
		if code, out := runWith([]string{"migrate"}, e); code != exitOK {
			t.Fatalf("migrate run %d = %d: %s", i+1, code, out)
		}
	}
	s, err := store.Open(context.Background(), dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.CheckSchema(context.Background()); err != nil {
		t.Fatalf("after migrate: %v", err)
	}
}
