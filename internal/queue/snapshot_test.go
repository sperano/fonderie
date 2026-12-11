package queue_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
)

func TestSnapshotShowsEveryKey(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		// tool: more finished builds than a snapshot shows, one running,
		// two pending.
		for i := range queue.FinishedPerKey + 2 {
			id := fmt.Sprintf("f%02d", i)
			h.submit(t, manual(id, "tool", "lab"))
			h.tick(t)
			h.clock.Advance(time.Second)
			h.complete(t, id, queue.StatusSucceeded, "")
		}
		h.running(t, "run")
		h.clock.Advance(time.Second)
		h.submit(t, manual("q1", "tool", "lab"))
		h.clock.Advance(time.Second)
		h.submit(t, manual("q2", "tool", "lab"))
		// A key the catalogue no longer has, still in the store.
		h.insert(t, store.Build{ID: "old", Image: "gone", Environment: "prod", Kind: store.KindManual, Ref: "main",
			State: store.StateQueued, RequestedBy: "eric", Source: store.SourceAPI, CreatedAt: t0})

		got, err := h.s.Snapshot(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		type view struct {
			key, running      string
			pending, finished []string
		}
		var views []view
		for _, q := range got {
			v := view{key: q.Image + "/" + q.Environment, pending: ids(q.Pending), finished: ids(q.Finished)}
			if q.Running != nil {
				v.running = q.Running.ID
			}
			views = append(views, v)
		}
		want := []view{
			{key: "app/prod", pending: []string{}, finished: []string{}},
			{key: "extra/lab", pending: []string{}, finished: []string{}},
			{key: "gone/prod", pending: []string{"old"}, finished: []string{}},
			{key: "plain/prod", pending: []string{}, finished: []string{}},
			{key: "tool/lab", running: "run", pending: []string{"q1", "q2"},
				finished: []string{"f11", "f10", "f09", "f08", "f07", "f06", "f05", "f04", "f03", "f02"}},
		}
		if !reflect.DeepEqual(views, want) {
			t.Fatalf("snapshot =\n%+v\nwant\n%+v", views, want)
		}
		last := got[len(got)-1].Finished[0]
		wantState(t, last, store.StateSucceeded, "")
		wantTime(t, "finished_at", last.FinishedAt, t0.Add(12*time.Second))
		if last.TaskName == "" || last.StartedAt == nil || last.RequestedBy != "eric" {
			t.Fatalf("finished row lacks fields: %+v", last)
		}
	})
}

func TestGet(t *testing.T) {
	eachStore(t, func(t *testing.T, h *harness) {
		h.submit(t, push("p1", "main", shaA))
		h.submit(t, push("p2", "main", shaB))
		for _, id := range []string{"p1", "p2"} {
			if b := h.get(t, id); b.ID != "p1" || b.SHA != shaB {
				t.Fatalf("Get(%s) = %s at %s, want p1 at %s", id, b.ID, b.SHA, shaB)
			}
		}
		_, err := h.s.Get(context.Background(), "nope")
		wantErr(t, err, store.ErrNotFound)
	})
}
