package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sperano/fonderie/internal/store"
	"github.com/sperano/fonderie/internal/store/storetest"
)

// execErr runs SQL on dbURL and returns its error, for tests expecting one.
func execErr(dbURL, sql string, args ...any) error {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, sql, args...)
	return err
}

func mustGet(t *testing.T, s *store.Store, id string) store.Build {
	t.Helper()
	b, err := s.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustUpdate(t *testing.T, s *store.Store, id string, state store.State, reason string) store.Build {
	t.Helper()
	if err := s.UpdateState(context.Background(), id, state, reason); err != nil {
		t.Fatalf("UpdateState(%s, %s): %v", id, state, err)
	}
	return mustGet(t, s, id)
}

func TestUpdateStateStampsStartAndFinishOnce(t *testing.T) {
	s, _ := storetest.Open(t)
	if err := s.Insert(context.Background(), minimal("b")); err != nil {
		t.Fatal(err)
	}
	waiting := mustUpdate(t, s, "b", store.StateWaiting, "check test is running")
	if waiting.State != store.StateWaiting || waiting.Reason != "check test is running" ||
		waiting.StartedAt != nil || waiting.FinishedAt != nil {
		t.Fatalf("waiting = %+v", waiting)
	}
	running := mustUpdate(t, s, "b", store.StateRunning, "")
	if running.Reason != "" || running.StartedAt == nil || running.FinishedAt != nil {
		t.Fatalf("running = %+v, want started_at set, reason cleared", running)
	}
	again := mustUpdate(t, s, "b", store.StateRunning, "")
	if !again.StartedAt.Equal(*running.StartedAt) {
		t.Fatalf("started_at moved from %v to %v", running.StartedAt, again.StartedAt)
	}
	done := mustUpdate(t, s, "b", store.StateSucceeded, "")
	if done.FinishedAt == nil || !done.StartedAt.Equal(*running.StartedAt) {
		t.Fatalf("succeeded = %+v, want finished_at set and started_at kept", done)
	}
	cancelled := mustUpdate(t, s, "b", store.StateCancelled, "by eric")
	if !cancelled.FinishedAt.Equal(*done.FinishedAt) || cancelled.Reason != "by eric" {
		t.Fatalf("cancelled = %+v, want finished_at kept", cancelled)
	}
}

func TestUpdateStateFinishedWithoutRunning(t *testing.T) {
	s, _ := storetest.Open(t)
	if err := s.Insert(context.Background(), minimal("q")); err != nil {
		t.Fatal(err)
	}
	b := mustUpdate(t, s, "q", store.StateCancelled, "")
	if b.StartedAt != nil || b.FinishedAt == nil {
		t.Fatalf("cancelled from queued = %+v, want finished_at only", b)
	}
}

func TestUpdateStateKeepsStampsInsertSet(t *testing.T) {
	ctx := context.Background()
	s, _ := storetest.Open(t)
	started := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	b := minimal("r")
	b.State, b.StartedAt = store.StateRunning, &started
	if err := s.Insert(ctx, b); err != nil {
		t.Fatal(err)
	}
	got := mustUpdate(t, s, "r", store.StateRunning, "")
	if !got.StartedAt.Equal(started) {
		t.Fatalf("started_at = %v, want %v", got.StartedAt, started)
	}
}

func TestUpdateStateErrors(t *testing.T) {
	ctx := context.Background()
	s, _ := storetest.Open(t)
	if err := s.UpdateState(ctx, "nope", store.StateRunning, ""); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown id: err = %v, want ErrNotFound", err)
	}
	if err := s.Insert(ctx, minimal("x")); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateState(ctx, "x", "paused", ""); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("unknown state: err = %v, want ErrInvalid", err)
	}
	if got := mustGet(t, s, "x"); got.State != store.StateQueued {
		t.Errorf("state = %s after a refused update, want queued", got.State)
	}
}
