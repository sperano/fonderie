package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/queue/queuetest"
	"github.com/sperano/fonderie/internal/store"
	"github.com/sperano/fonderie/internal/store/storetest"
)

// eachRawStore runs fn on an empty in-memory store and, with a test
// database, on Postgres: the contract the scheduler relies on.
func eachRawStore(t *testing.T, fn func(t *testing.T, st queue.Store)) {
	t.Helper()
	t.Run("memory", func(t *testing.T) { fn(t, queuetest.NewMemStore(func() time.Time { return t0 })) })
	t.Run("postgres", func(t *testing.T) {
		st, _ := storetest.Open(t)
		fn(t, st)
	})
}

func row(id, image string, state store.State, sec int) store.Build {
	return store.Build{ID: id, Image: image, Environment: "prod", Kind: store.KindManual, Ref: "main",
		State: state, RequestedBy: "eric", Source: store.SourceAPI, CreatedAt: t0.Add(time.Duration(sec) * time.Second)}
}

func headRow(id, branch string, state store.State) store.Build {
	b := row(id, "app", state, 0)
	b.Kind, b.Branch, b.SHA, b.Ref = store.KindBranchHead, branch, shaA, shaA
	return b
}

func mustInsert(t *testing.T, st queue.Store, bs ...store.Build) {
	t.Helper()
	for _, b := range bs {
		if err := st.Insert(context.Background(), b); err != nil {
			t.Fatalf("Insert(%s): %v", b.ID, err)
		}
	}
}

// utc puts a row's times in UTC, as the tests write them.
func utc(b store.Build) store.Build {
	b.CreatedAt = b.CreatedAt.UTC()
	for _, p := range []**time.Time{&b.NotBefore, &b.StartedAt, &b.FinishedAt, &b.FirstSeenAt} {
		if *p != nil {
			v := (**p).UTC()
			*p = &v
		}
	}
	return b
}

func TestStoreUpdateWritesTheMutableColumns(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		ctx := context.Background()
		mustInsert(t, st, headRow("p1", "main", store.StateQueued))
		at := func(sec int) *time.Time { v := t0.Add(time.Duration(sec) * time.Second); return &v }
		want := headRow("p1", "main", store.StateFailed)
		want.Ref, want.SHA, want.Branch = shaB, shaB, "dev"
		want.NotBefore, want.StartedAt, want.FinishedAt, want.FirstSeenAt = at(1), at(2), at(3), at(4)
		want.TaskName, want.Attempt, want.Reason = "task-p1", 3, "bake failed"
		want.Result, want.MergedIDs = json.RawMessage(`{"status": "failed"}`), []string{"p2", "p3"}
		want.CancelledBy, want.TaskUID, want.RateLimitedAttempts = "eric", "uid-p1", 2
		changed := want
		changed.Image, changed.RequestedBy, changed.Source = "other", "mallory", store.SourceReconcile
		changed.CreatedAt = t0.Add(time.Hour)
		if err := st.Update(ctx, changed); err != nil {
			t.Fatal(err)
		}
		got, err := st.FindRequest(ctx, "p1")
		if err != nil {
			t.Fatal(err)
		}
		if got = utc(got); !reflect.DeepEqual(got, want) {
			t.Fatalf("after Update =\n%+v\nwant\n%+v", got, want)
		}
		cleared := want
		cleared.MergedIDs, cleared.Result, cleared.NotBefore, cleared.TaskName = nil, nil, nil, ""
		cleared.Branch, cleared.SHA, cleared.Reason, cleared.CancelledBy = "", "", "", ""
		cleared.TaskUID, cleared.RateLimitedAttempts = "", 0
		cleared.StartedAt, cleared.FinishedAt, cleared.FirstSeenAt = nil, nil, nil
		if err := st.Update(ctx, cleared); err != nil {
			t.Fatal(err)
		}
		got, _ = st.FindRequest(ctx, "p1")
		if got = utc(got); !reflect.DeepEqual(got, cleared) {
			t.Fatalf("after clearing =\n%+v\nwant\n%+v", got, cleared)
		}
	})
}

func TestStoreUpdateErrors(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		ctx := context.Background()
		wantErr(t, st.Update(ctx, row("nope", "app", store.StateQueued, 0)), store.ErrNotFound)
		mustInsert(t, st, row("x", "app", store.StateQueued, 0))
		bad := row("x", "app", store.StateQueued, 0)
		bad.MergedIDs = []string{"Not_An_ID"}
		err := st.Update(ctx, bad)
		if !errors.Is(err, store.ErrInvalid) || err.Error() != `invalid build x: merged id "Not_An_ID" must be 1 to 30 of [a-z0-9-], starting and ending with a letter or digit` {
			t.Fatalf("invalid merged id: %v", err)
		}
	})
}

func TestStoreKeepsOneRunningBuildPerKey(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		ctx := context.Background()
		mustInsert(t, st, row("r1", "app", store.StateRunning, 0), row("q1", "app", store.StateQueued, 1),
			row("other", "tool", store.StateRunning, 2))
		wantErr(t, st.Insert(ctx, row("r2", "app", store.StateRunning, 3)), store.ErrConflict)
		wantErr(t, st.Update(ctx, row("q1", "app", store.StateRunning, 1)), store.ErrConflict)
		wantErr(t, st.Insert(ctx, row("r1", "app", store.StateQueued, 0)), store.ErrExists)
		if err := st.Update(ctx, row("r1", "app", store.StateSucceeded, 0)); err != nil {
			t.Fatal(err)
		}
		if err := st.Update(ctx, row("q1", "app", store.StateRunning, 1)); err != nil {
			t.Fatalf("once r1 finished: %v", err)
		}
		lab := row("r3", "app", store.StateRunning, 4)
		lab.Environment = "lab"
		if err := st.Insert(ctx, lab); err != nil {
			t.Fatalf("app/lab beside a running app/prod: %v", err)
		}
	})
}

func TestStoreKeepsOnePendingHeadPerBranch(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		ctx := context.Background()
		mustInsert(t, st, headRow("p1", "main", store.StateWaiting), headRow("d1", "dev", store.StateQueued),
			headRow("r1", "main", store.StateRunning), row("m1", "app", store.StateQueued, 0))
		wantErr(t, st.Insert(ctx, headRow("p2", "main", store.StateQueued)), store.ErrConflict)
		wantErr(t, st.Update(ctx, headRow("d1", "main", store.StateQueued)), store.ErrConflict)
		if err := st.Update(ctx, headRow("p1", "main", store.StateCancelled)); err != nil {
			t.Fatal(err)
		}
		mustInsert(t, st, headRow("p2", "main", store.StateQueued))
		lab := headRow("l1", "main", store.StateQueued)
		lab.Environment = "lab"
		if err := st.Insert(ctx, lab); err != nil {
			t.Fatalf("app/lab main beside a pending app/prod main: %v", err)
		}
	})
}

func TestStoreFindRequest(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		ctx := context.Background()
		merged := row("a", "app", store.StateSucceeded, 0)
		merged.MergedIDs = []string{"b", "c"}
		later := row("z", "tool", store.StateQueued, 5)
		later.MergedIDs = []string{"c"}
		mustInsert(t, st, merged, later, row("c", "plain", store.StateQueued, 9))
		for id, want := range map[string]string{"a": "a", "b": "a", "c": "c", "z": "z"} {
			got, err := st.FindRequest(ctx, id)
			if err != nil || got.ID != want {
				t.Errorf("FindRequest(%s) = %s, %v; want %s", id, got.ID, err, want)
			}
		}
		_, err := st.FindRequest(ctx, "nope")
		wantErr(t, err, store.ErrNotFound)
	})
}

func TestStoreFindRequestPrefersTheOldestMergingRow(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		older, newer := row("a", "app", store.StateFailed, 0), row("b", "tool", store.StateQueued, 1)
		older.MergedIDs, newer.MergedIDs = []string{"x"}, []string{"x"}
		// Same created_at: ids sort bytewise ("a-2" before "a1"), which a
		// locale collation would reverse.
		tiedA, tiedB := row("a1", "plain", store.StateFailed, 7), row("a-2", "plain", store.StateFailed, 7)
		tiedA.MergedIDs, tiedB.MergedIDs = []string{"y"}, []string{"y"}
		mustInsert(t, st, newer, older, tiedA, tiedB)
		got, err := st.FindRequest(context.Background(), "x")
		if err != nil || got.ID != "a" {
			t.Fatalf("FindRequest(x) = %s, %v; want a", got.ID, err)
		}
		got, err = st.FindRequest(context.Background(), "y")
		if err != nil || got.ID != "a-2" {
			t.Fatalf("FindRequest(y) = %s, %v; want a-2", got.ID, err)
		}
	})
}

func TestStoreListActiveOrder(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		mustInsert(t, st, row("b", "app", store.StateQueued, 1), row("a1", "x", store.StateQueued, 1),
			row("a-2", "tool", store.StateWaiting, 1), row("c", "plain", store.StateRunning, 0),
			row("d", "app", store.StateSucceeded, 0))
		got, err := st.ListActive(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		// "a-2" before "a1": bytewise, where a locale collation reverses them.
		if want := []string{"c", "a-2", "a1", "b"}; !reflect.DeepEqual(ids(got), want) {
			t.Fatalf("ListActive = %v, want %v", ids(got), want)
		}
	})
}

func TestStoreListRecentFinished(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		const perKey = 2
		finished := func(id, image string, sec int) store.Build {
			b := row(id, image, store.StateSucceeded, 0)
			at := t0.Add(time.Duration(sec) * time.Second)
			b.FinishedAt = &at
			return b
		}
		mustInsert(t, st, finished("t1", "tool", 1), finished("t3", "tool", 3), finished("t2", "tool", 2),
			finished("a1", "app", 5), finished("a-2", "app", 5), row("aq", "app", store.StateQueued, 9),
			row("an", "app-b", store.StateCancelled, 0), finished("ab", "app-b", 1))
		got, err := st.ListRecentFinished(context.Background(), perKey)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"a1", "a-2", "ab", "an", "t3", "t2"}
		if !reflect.DeepEqual(ids(got), want) {
			t.Fatalf("ListRecentFinished = %v, want %v", ids(got), want)
		}
		for i := range 3 {
			mustInsert(t, st, finished(fmt.Sprintf("x%d", i), "x", i))
		}
		all, err := st.ListRecentFinished(context.Background(), queue.FinishedPerKey)
		want = []string{"a1", "a-2", "ab", "an", "t3", "t2", "t1", "x2", "x1", "x0"}
		if err != nil || !reflect.DeepEqual(ids(all), want) {
			t.Fatalf("with a larger limit: %v, %v; want %v", ids(all), err, want)
		}
	})
}

func TestStoreCallsFailOnADoneContext(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		b := row("r1", "app", store.StateQueued, 0)
		mustInsert(t, st, b)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		calls := map[string]func() error{
			"Insert":             func() error { return st.Insert(ctx, row("r2", "app", store.StateQueued, 1)) },
			"Update":             func() error { return st.Update(ctx, b) },
			"FindRequest":        func() error { _, err := st.FindRequest(ctx, "r1"); return err },
			"ListActive":         func() error { _, err := st.ListActive(ctx); return err },
			"ListRecentFinished": func() error { _, err := st.ListRecentFinished(ctx, 1); return err },
			"LastBuilt":          func() error { _, err := st.LastBuilt(ctx, "app", "prod"); return err },
			"FindCancelled":      func() error { _, err := st.FindCancelled(ctx, "app", "prod", shaA); return err },
		}
		for name, call := range calls {
			if err := call(); !errors.Is(err, context.Canceled) {
				t.Errorf("%s = %v, want context.Canceled", name, err)
			}
		}
	})
}

func TestStoreLastBuilt(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		finished := func(id, image string, state store.State, sec int) store.Build {
			b := row(id, image, state, 0)
			at := t0.Add(time.Duration(sec) * time.Second)
			b.FinishedAt = &at
			return b
		}
		mustInsert(t, st, finished("s1", "app", store.StateSucceeded, 1),
			finished("p2", "app", store.StateSuperseded, 2), finished("p-2", "app", store.StateSuperseded, 2),
			finished("f3", "app", store.StateFailed, 3), finished("d4", "app", store.StateDeferred, 4),
			finished("c5", "app", store.StateCancelled, 5), row("r6", "app", store.StateRunning, 6),
			finished("t9", "tool", store.StateSucceeded, 9))
		got, err := st.LastBuilt(context.Background(), "app", "prod")
		if err != nil || got.ID != "p2" {
			t.Fatalf("LastBuilt = %s, %v; want p2 (newest built, then id descending)", got.ID, err)
		}
		_, err = st.LastBuilt(context.Background(), "app", "lab")
		if !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("LastBuilt of an unbuilt key: %v, want ErrNotFound", err)
		}
	})
}

func TestStoreFindCancelled(t *testing.T) {
	eachRawStore(t, func(t *testing.T, st queue.Store) {
		cancelled := func(id, sha string, state store.State, sec int) store.Build {
			b := headRow(id, "main", state)
			b.SHA, b.Ref = sha, sha
			at := t0.Add(time.Duration(sec) * time.Second)
			b.FinishedAt = &at
			return b
		}
		lab := cancelled("lab", shaA, store.StateCancelled, 9)
		lab.Environment = "lab"
		mustInsert(t, st, cancelled("c1", shaA, store.StateCancelled, 1),
			cancelled("c2", shaA, store.StateCancelled, 2), cancelled("c-2", shaA, store.StateCancelled, 2),
			cancelled("f3", shaA, store.StateFailed, 3), cancelled("cb", shaB, store.StateCancelled, 4), lab)
		got, err := st.FindCancelled(context.Background(), "app", "prod", shaA)
		if err != nil || got.ID != "c2" {
			t.Fatalf("FindCancelled = %s, %v; want c2 (newest cancelled of A, then id descending)", got.ID, err)
		}
		_, err = st.FindCancelled(context.Background(), "app", "prod", shaC)
		if !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("FindCancelled of an uncancelled sha: %v, want ErrNotFound", err)
		}
	})
}
