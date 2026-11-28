package queue

import "time"

// SetCleanupTimeout shortens the budget of the calls that follow a Start,
// so a test can exhaust it.
func SetCleanupTimeout(s *Scheduler, d time.Duration) { s.cleanupTimeout = d }
