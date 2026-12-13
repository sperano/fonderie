package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/store"
	"github.com/sperano/fonderie/internal/store/storetest"
)

func TestMigrateIsIdempotent(t *testing.T) {
	ctx := context.Background()
	s, _ := storetest.OpenEmpty(t)
	if n, err := s.Migrate(ctx); err != nil || n != store.LatestVersion() {
		t.Fatalf("first Migrate = %d, %v; want %d, nil", n, err, store.LatestVersion())
	}
	if n, err := s.Migrate(ctx); err != nil || n != 0 {
		t.Fatalf("second Migrate = %d, %v; want 0, nil", n, err)
	}
	if v, err := s.SchemaVersion(ctx); err != nil || v != store.LatestVersion() {
		t.Fatalf("SchemaVersion = %d, %v; want %d", v, err, store.LatestVersion())
	}
}

func TestCheckSchemaOnANeverMigratedDatabase(t *testing.T) {
	ctx := context.Background()
	s, _ := storetest.OpenEmpty(t)
	if v, err := s.SchemaVersion(ctx); err != nil || v != 0 {
		t.Fatalf("SchemaVersion = %d, %v; want 0, nil", v, err)
	}
	err := s.CheckSchema(ctx)
	if !errors.Is(err, store.ErrSchemaBehind) || !strings.Contains(err.Error(), "run `fonderie migrate` first") {
		t.Fatalf("CheckSchema = %v, want ErrSchemaBehind naming fonderie migrate", err)
	}
}

func TestCheckSchemaAcceptsCurrentAndNewer(t *testing.T) {
	ctx := context.Background()
	s, dbURL := storetest.Open(t)
	if err := s.CheckSchema(ctx); err != nil {
		t.Fatalf("current: %v", err)
	}
	storetest.Exec(t, dbURL, "INSERT INTO schema_migrations (version) VALUES ($1)", store.LatestVersion()+1)
	if err := s.CheckSchema(ctx); err != nil {
		t.Fatalf("ahead: %v", err)
	}
}

func TestPing(t *testing.T) {
	s, _ := storetest.Open(t)
	if err := s.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func minimal(id string) store.Build {
	return store.Build{ID: id, Image: "vigie", Environment: "hollingsworth", Kind: store.KindManual,
		Ref: "main", State: store.StateQueued, RequestedBy: "eric", Source: store.SourceAPI}
}

func TestInsertAndGetEveryField(t *testing.T) {
	ctx := context.Background()
	s, _ := storetest.Open(t)
	at := func(sec int) *time.Time {
		v := time.Date(2026, 11, 28, 12, 0, sec, 0, time.UTC)
		return &v
	}
	want := store.Build{
		ID: "req-42", Image: "puckdb", Environment: "hollingsworth", Kind: store.KindBranchHead,
		Ref: "main", Branch: "main", SHA: strings.Repeat("a", 40), State: store.StateFailed,
		RequestedBy: "push", Source: store.SourcePush, NotBefore: at(1), CreatedAt: *at(0),
		StartedAt: at(2), FinishedAt: at(3), TaskName: "img-puckdb-req-42", Attempt: 2,
		Result: json.RawMessage(`{"status": "failed"}`), Reason: "build step failed",
		FirstSeenAt: at(0), MergedIDs: []string{"req-43", "req-44"}, CancelledBy: "eric",
		TaskUID: "0b9a6c1e-3f4d-4a8e-9c2b-7d5e1f6a8b90", RateLimitedAttempts: 1,
	}
	if err := s.Insert(ctx, want); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, want.ID)
	if err != nil {
		t.Fatal(err)
	}
	normalizeTimes(&got)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Get =\n%+v\nwant\n%+v", got, want)
	}
}

// normalizeTimes puts the times Postgres returns in UTC, as the test
// writes them.
func normalizeTimes(b *store.Build) {
	b.CreatedAt = b.CreatedAt.UTC()
	for _, p := range []**time.Time{&b.NotBefore, &b.StartedAt, &b.FinishedAt, &b.FirstSeenAt} {
		if *p != nil {
			v := (**p).UTC()
			*p = &v
		}
	}
}

func TestInsertDefaults(t *testing.T) {
	ctx := context.Background()
	s, _ := storetest.Open(t)
	if err := s.Insert(ctx, minimal("r1")); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, "r1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Attempt != 1 || got.CreatedAt.IsZero() || got.Branch != "" || got.SHA != "" ||
		got.NotBefore != nil || got.StartedAt != nil || got.FinishedAt != nil ||
		got.TaskName != "" || got.Result != nil || got.Reason != "" ||
		got.FirstSeenAt != nil || got.MergedIDs != nil || got.CancelledBy != "" || got.TaskUID != "" ||
		got.RateLimitedAttempts != 0 {
		t.Fatalf("Get = %+v, want attempt 1, created_at set, the rest empty", got)
	}
}

func TestInsertRefusesADuplicateID(t *testing.T) {
	ctx := context.Background()
	s, _ := storetest.Open(t)
	if err := s.Insert(ctx, minimal("dup")); err != nil {
		t.Fatal(err)
	}
	if err := s.Insert(ctx, minimal("dup")); !errors.Is(err, store.ErrExists) {
		t.Fatalf("second Insert = %v, want ErrExists", err)
	}
}

func TestInsertRefusesAnInvalidBuild(t *testing.T) {
	s, _ := storetest.Open(t)
	b := minimal("bad")
	b.State = "paused"
	if err := s.Insert(context.Background(), b); !errors.Is(err, store.ErrInvalid) {
		t.Fatalf("Insert = %v, want ErrInvalid", err)
	}
}

func TestSchemaRefusesValuesOutsideTheVocabulary(t *testing.T) {
	_, dbURL := storetest.Open(t)
	const insert = `INSERT INTO builds (id, image, environment, kind, ref, state, requested_by, source)
		VALUES ($1, 'vigie', 'hollingsworth', $2, 'main', $3, 'eric', $4)`
	cases := [][]any{
		{"", "manual", "queued", "api"},
		{"a_b", "manual", "queued", "api"},
		{"Req-1", "manual", "queued", "api"},
		{strings.Repeat("a", store.MaxIDLength+1), "manual", "queued", "api"},
		{"k", "nightly", "queued", "api"},
		{"s", "manual", "paused", "api"},
		{"o", "manual", "queued", "cron"},
	}
	for _, args := range cases {
		if err := execErr(dbURL, insert, args...); err == nil || !strings.Contains(err.Error(), "SQLSTATE 23514") {
			t.Errorf("insert %v: err = %v, want a check violation", args, err)
		}
	}
}

func TestSchemaRefusesAnAttemptBelowOne(t *testing.T) {
	_, dbURL := storetest.Open(t)
	const insert = `INSERT INTO builds (id, image, environment, kind, ref, state, requested_by, source, attempt)
		VALUES ('a', 'vigie', 'hollingsworth', 'manual', 'main', 'queued', 'eric', 'api', 0)`
	if err := execErr(dbURL, insert); err == nil || !strings.Contains(err.Error(), "SQLSTATE 23514") {
		t.Fatalf("insert with attempt 0: err = %v, want a check violation", err)
	}
}

func TestGetUnknownID(t *testing.T) {
	s, _ := storetest.Open(t)
	if _, err := s.Get(context.Background(), "nope"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("Get = %v, want ErrNotFound", err)
	}
}

func TestListActiveReturnsUnfinishedBuildsOldestFirst(t *testing.T) {
	ctx := context.Background()
	s, _ := storetest.Open(t)
	base := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	rows := []struct {
		id    string
		state store.State
		min   int
	}{
		{"running", store.StateRunning, 2}, {"queued", store.StateQueued, 3},
		{"waiting", store.StateWaiting, 1}, {"done", store.StateSucceeded, 0},
		{"failed", store.StateFailed, 4}, {"superseded", store.StateSuperseded, 5},
		{"deferred", store.StateDeferred, 6}, {"cancelled", store.StateCancelled, 7},
	}
	for _, r := range rows {
		b := minimal(r.id)
		b.State, b.CreatedAt = r.state, base.Add(time.Duration(r.min)*time.Minute)
		if err := s.Insert(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.ListActive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, b := range got {
		ids = append(ids, b.ID)
	}
	if want := []string{"waiting", "running", "queued"}; !reflect.DeepEqual(ids, want) {
		t.Fatalf("ListActive ids = %v, want %v", ids, want)
	}
}

func TestListActiveEmpty(t *testing.T) {
	s, _ := storetest.Open(t)
	got, err := s.ListActive(context.Background())
	if err != nil || len(got) != 0 {
		t.Fatalf("ListActive = %v, %v; want none", got, err)
	}
}
