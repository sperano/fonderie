package links

import (
	"testing"

	"github.com/sperano/fonderie/internal/store"
)

const (
	taskName = "img-puckdb-push-0123456789ab-26fb7bb1"
	taskUID  = "6f1c2a9e-0d4b-4e7a-8b3c-5a2d9e7f1b04"
)

var both = Config{
	LucarneURL: "https://lucarne.example", LucarneCluster: "homelab",
	SillageURL: "https://sillage.example", Namespace: "kelos-agents",
}

func TestForBuildsBothLinks(t *testing.T) {
	got := both.For(store.Build{TaskName: taskName, TaskUID: taskUID})
	want := Links{
		Lucarne: "https://lucarne.example/runs/homelab/kelos-agents/" + taskUID,
		Sillage: "https://sillage.example/open?url=kelos-agents%2F" + taskName,
	}
	if got != want {
		t.Fatalf("For = %+v, want %+v", got, want)
	}
}

func TestForWithoutATaskHasNoLinks(t *testing.T) {
	if got := both.For(store.Build{}); got != (Links{}) {
		t.Fatalf("For = %+v, want none", got)
	}
}

func TestForWithoutAUIDHasOnlySillage(t *testing.T) {
	got := both.For(store.Build{TaskName: taskName})
	want := Links{Sillage: "https://sillage.example/open?url=kelos-agents%2F" + taskName}
	if got != want {
		t.Fatalf("For = %+v, want %+v", got, want)
	}
}

func TestForWithoutBaseURLsHasNoLinks(t *testing.T) {
	c := Config{LucarneCluster: "homelab", Namespace: "kelos-agents"}
	if got := c.For(store.Build{TaskName: taskName, TaskUID: taskUID}); got != (Links{}) {
		t.Fatalf("For = %+v, want none", got)
	}
}

func TestForEscapesTheUID(t *testing.T) {
	got := both.For(store.Build{TaskName: taskName, TaskUID: "a/b c"}).Lucarne
	if want := "https://lucarne.example/runs/homelab/kelos-agents/a%2Fb%20c"; got != want {
		t.Fatalf("Lucarne = %q, want %q", got, want)
	}
}
