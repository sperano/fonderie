package queue

import (
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/store"
)

func TestShownReason(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	east := time.FixedZone("east", int(time.Hour/time.Second))
	later := now.Add(5 * time.Minute).In(east)
	earlier := now.Add(-time.Second)
	tests := []struct {
		name string
		b    store.Build
		want string
	}{
		{"queued inside the window", store.Build{State: store.StateQueued, NotBefore: &later},
			"quiet window until 2026-11-28T12:05:00Z"},
		{"window ends now", store.Build{State: store.StateQueued, NotBefore: &now}, ""},
		{"window ended", store.Build{State: store.StateQueued, NotBefore: &earlier}, ""},
		{"no window", store.Build{State: store.StateQueued}, ""},
		{"own reason wins", store.Build{State: store.StateQueued, NotBefore: &later, Reason: "start failed: boom"},
			"start failed: boom"},
		{"not queued", store.Build{State: store.StateCancelled, NotBefore: &later}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ShownReason(tt.b, now); got != tt.want {
				t.Fatalf("ShownReason = %q, want %q", got, tt.want)
			}
		})
	}
}
