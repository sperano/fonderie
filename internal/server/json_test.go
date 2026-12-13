package server

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/links"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
)

func TestBuildJSONShowsEveryFieldInUTC(t *testing.T) {
	// An hour east of UTC: the JSON shows the same instants in UTC.
	east := time.FixedZone("east", int(time.Hour/time.Second))
	at := func(hour int) *time.Time {
		v := time.Date(2026, 11, 28, hour, 0, 0, 0, east)
		return &v
	}
	b := store.Build{
		ID: "h1", Image: "tool", Environment: "lab", Kind: store.KindBranchHead, Ref: "main",
		Branch: "main", SHA: "abc123", State: store.StateCancelled, Reason: "cancelled",
		RequestedBy: "github", Source: store.SourcePush, Attempt: 2, TaskName: "tool-h1-2",
		RateLimitedAttempts: 1,
		CreatedAt:           *at(10), NotBefore: at(11), FirstSeenAt: at(9), StartedAt: at(12), FinishedAt: at(13),
		CancelledBy: "eric", MergedIDs: []string{"h0", "h1"}, Result: json.RawMessage(`{"status":"failed"}`),
	}
	got, err := json.Marshal(toBuildJSON(b, *at(14), links.Config{}))
	if err != nil {
		t.Fatal(err)
	}
	const wantJSON = `{"id": "h1", "image": "tool", "environment": "lab", "kind": "branch-head", "ref": "main",
		"branch": "main", "sha": "abc123", "state": "cancelled", "reason": "cancelled",
		"requestedBy": "github", "source": "push", "attempt": 2, "taskName": "tool-h1-2",
		"rateLimitedAttempts": 1, "createdAt": "2026-11-28T09:00:00Z", "notBefore": "2026-11-28T10:00:00Z",
		"firstSeenAt": "2026-11-28T08:00:00Z", "startedAt": "2026-11-28T11:00:00Z",
		"finishedAt": "2026-11-28T12:00:00Z", "cancelledBy": "eric", "mergedIds": ["h0", "h1"],
		"result": {"status": "failed"}}`
	if !jsonEqual(t, string(got), wantJSON) {
		t.Fatalf("JSON =\n%s\nwant\n%s", got, wantJSON)
	}
}

func TestSnapshotJSONShowsTheQuietWindowOfPendingRows(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	until := now.Add(time.Minute)
	q := queue.Queue{Image: "web", Environment: "prod",
		Pending: []store.Build{{ID: "p1", State: store.StateQueued, NotBefore: &until}}}
	got := toSnapshotJSON([]queue.Queue{q}, now, links.Config{})
	if r := got.Queues[0].Pending[0].Reason; r != "quiet window until 2026-11-28T12:01:00Z" {
		t.Fatalf("reason = %q", r)
	}
}

var testLinks = links.Config{
	LucarneURL: "https://lucarne.example", LucarneCluster: "homelab",
	SillageURL: "https://sillage.example", Namespace: "kelos-agents",
}

func TestBuildJSONLinksTheTask(t *testing.T) {
	b := store.Build{ID: "r1", State: store.StateRunning, TaskName: "img-tool-r1", TaskUID: "uid-r1"}
	got, err := json.Marshal(toBuildJSON(b, time.Time{}, testLinks).Links)
	if err != nil {
		t.Fatal(err)
	}
	const wantJSON = `{"lucarne": "https://lucarne.example/runs/homelab/kelos-agents/uid-r1",
		"sillage": "https://sillage.example/open?url=kelos-agents%2Fimg-tool-r1"}`
	if !jsonEqual(t, string(got), wantJSON) {
		t.Fatalf("links = %s, want %s", got, wantJSON)
	}
}

func TestBuildJSONLeavesOutTheLinksOfABuildWithoutATask(t *testing.T) {
	got, err := json.Marshal(toBuildJSON(store.Build{ID: "q1", State: store.StateQueued}, time.Time{}, testLinks))
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(got, &fields); err != nil {
		t.Fatal(err)
	}
	if l, ok := fields["links"]; ok {
		t.Fatalf("links = %s, want the field left out", l)
	}
}

func TestSnapshotJSONLinksEveryBuild(t *testing.T) {
	task := func(id string) store.Build { return store.Build{ID: id, TaskName: "img-" + id, TaskUID: "uid-" + id} }
	running := task("r1")
	q := queue.Queue{Image: "web", Environment: "prod", Running: &running,
		Pending: []store.Build{task("p1")}, Finished: []store.Build{task("f1")}}
	got := toSnapshotJSON([]queue.Queue{q}, time.Time{}, testLinks).Queues[0]
	for _, b := range []buildJSON{*got.Running, got.Pending[0], got.Finished[0]} {
		want := "https://lucarne.example/runs/homelab/kelos-agents/uid-" + b.ID
		if b.Links == nil || b.Links.Lucarne != want {
			t.Fatalf("%s links = %+v, want lucarne %s", b.ID, b.Links, want)
		}
	}
}
