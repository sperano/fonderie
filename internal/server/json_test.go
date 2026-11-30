package server

import (
	"encoding/json"
	"testing"
	"time"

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
		CreatedAt: *at(10), NotBefore: at(11), FirstSeenAt: at(9), StartedAt: at(12), FinishedAt: at(13),
		CancelledBy: "eric", MergedIDs: []string{"h0", "h1"}, Result: json.RawMessage(`{"status":"failed"}`),
	}
	got, err := json.Marshal(toBuildJSON(b, *at(14)))
	if err != nil {
		t.Fatal(err)
	}
	const wantJSON = `{"id": "h1", "image": "tool", "environment": "lab", "kind": "branch-head", "ref": "main",
		"branch": "main", "sha": "abc123", "state": "cancelled", "reason": "cancelled",
		"requestedBy": "github", "source": "push", "attempt": 2, "taskName": "tool-h1-2",
		"createdAt": "2026-11-28T09:00:00Z", "notBefore": "2026-11-28T10:00:00Z",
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
	got := toSnapshotJSON([]queue.Queue{q}, now)
	if r := got.Queues[0].Pending[0].Reason; r != "quiet window until 2026-11-28T12:01:00Z" {
		t.Fatalf("reason = %q", r)
	}
}
