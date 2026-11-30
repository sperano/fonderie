package queue

import (
	"fmt"
	"time"

	"github.com/sperano/fonderie/internal/store"
)

// QuietWindowReasonFormat is the reason shown, with notBefore in RFC 3339
// UTC, for a queued row still inside its quiet window.
const QuietWindowReasonFormat = "quiet window until %s"

// ShownReason is the reason b is shown with at now: its own when it has
// one, else, for a queued row whose notBefore is after now (a branch-head
// build in its quiet window), the QuietWindowReasonFormat one. It is
// computed when shown and never stored, so it ends with the window.
func ShownReason(b store.Build, now time.Time) string {
	if b.Reason != "" || b.State != store.StateQueued || b.NotBefore == nil || !b.NotBefore.After(now) {
		return b.Reason
	}
	return fmt.Sprintf(QuietWindowReasonFormat, b.NotBefore.UTC().Format(time.RFC3339))
}
