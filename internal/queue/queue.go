// Package queue is fonderie's scheduler: one FIFO queue per key (image,
// environment) over the store, at most one running build per key,
// branch-head requests coalesced into one pending row per key and branch,
// gated by the catalogue's required checks and, behind another build of
// their key, by a quiet window. Across every key, at most a configured
// number of builds run at once (WithMaxRunning), so a merge touching many
// images does not flood the builders. It talks to
// neither Kubernetes nor GitHub: starting a build goes through a Runner,
// check runs through Heads. The store is the truth; the scheduler keeps no
// state of its own between calls. One mutex serializes its store reads and
// writes; the Runner and Heads calls run without it.
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/store"
)

// FinishedPerKey is how many finished builds a snapshot shows per key.
const FinishedPerKey = 10

// Store is the durable state the scheduler reads and writes; *store.Store
// implements it, and queuetest.MemStore in memory for tests.
type Store interface {
	// Insert stores a new build: store.ErrExists for a taken id,
	// store.ErrConflict for a broken queue invariant.
	Insert(ctx context.Context, b store.Build) error
	// Update writes every mutable column: store.ErrNotFound,
	// store.ErrConflict.
	Update(ctx context.Context, b store.Build) error
	// FindRequest returns the row with id, else the row that merged id.
	FindRequest(ctx context.Context, id string) (store.Build, error)
	// ListActive returns the queued, waiting and running builds, by
	// created_at then id.
	ListActive(ctx context.Context) ([]store.Build, error)
	// ListRecentFinished returns each key's perKey latest finished builds,
	// by key then newest first.
	ListRecentFinished(ctx context.Context, perKey int) ([]store.Build, error)
	// LastBuilt returns the key's latest finished build in
	// store.BuiltStates; store.ErrNotFound without one.
	LastBuilt(ctx context.Context, image, environment string) (store.Build, error)
	// FindCancelled returns the key's latest cancelled build of sha;
	// store.ErrNotFound without one.
	FindCancelled(ctx context.Context, image, environment, sha string) (store.Build, error)
}

// Runner starts and stops the Kelos Task of a build.
type Runner interface {
	// Start creates the build's Task and returns its name and UID.
	Start(ctx context.Context, b store.Build) (Task, error)
	// Stop deletes the Task (a cancel).
	Stop(ctx context.Context, taskName string) error
}

// CheckRun is the latest check run of one name on a commit.
type CheckRun struct {
	Name string
	// Status is GitHub's: queued, in_progress, completed, ...
	Status string
	// Conclusion is set once Status is completed: success, failure, ...
	Conclusion string
}

// Heads reads GitHub: the check runs on a commit, the latest per name.
type Heads interface {
	Checks(ctx context.Context, repository, sha string) ([]CheckRun, error)
}

// Clock gives the time every decision uses.
type Clock interface {
	Now() time.Time
}

// Catalog is the part of *catalog.Catalog the scheduler reads.
type Catalog interface {
	Lookup(image, environment string) (catalog.Image, error)
	Images() []catalog.Image
}

// Status is how a build's Task ended, as the runner reports it.
type Status string

const (
	StatusSucceeded  Status = "succeeded"
	StatusFailed     Status = "failed"
	StatusSuperseded Status = "superseded"
	StatusDeferred   Status = "deferred"
)

// finalStates maps a Task's end to the build's final state.
var finalStates = map[Status]store.State{
	StatusSucceeded:  store.StateSucceeded,
	StatusFailed:     store.StateFailed,
	StatusSuperseded: store.StateSuperseded,
	StatusDeferred:   store.StateDeferred,
}

// Result is what Completed is told when a Task ends.
type Result struct {
	Status Status
	// TaskName is the Task that ended; when set and not the build's
	// current Task (a retried build's earlier attempt), Completed refuses
	// it with ErrNotRunning.
	TaskName string
	// Reason is the one-line cause shown with the build.
	Reason string
	// Detail is the runner's result JSON, stored as the build's result.
	Detail json.RawMessage
	// FailureClass is the runner's failureClass of a failure: empty when
	// it gave none (or a malformed one); FailureRegistryRateLimited and
	// FailureGitHubRateLimited are the classes the scheduler knows.
	FailureClass string
	// RetryAfter is the delay the runner reported before a retry may work
	// (retryAfterSeconds); nil when it gave none (or a malformed one).
	RetryAfter *time.Duration
	// RateLimitResetAt is when the GitHub rate limit of a
	// FailureGitHubRateLimited failure resets (rateLimitResetAt); nil
	// when the runner gave none (or a malformed one).
	RateLimitResetAt *time.Time
}

// Task names a build's Task: its UID is empty when the API did not give
// one.
type Task struct {
	Name string
	UID  string
}

// TaskRef is a build Task found at start-up.
type TaskRef struct {
	BuildID  string
	TaskName string
	TaskUID  string
}

// Reasons the scheduler records.
const (
	ReasonRetryExhausted = "retry-exhausted"
	ReasonTaskLost       = "task lost"
	ReasonCancelled      = "cancelled"
)

var (
	// ErrInvalidRequest refuses a Submit the scheduler cannot queue.
	ErrInvalidRequest = errors.New("invalid build request")
	// ErrNotCancellable refuses to cancel a finished build.
	ErrNotCancellable = errors.New("build is finished, it cannot be cancelled")
	// ErrNotRunning refuses a Completed for a build (or a Task) not
	// running.
	ErrNotRunning = errors.New("build is not running")
)

// Scheduler owns the queues. Its methods are safe for concurrent use: one
// mutex serializes their store reads and writes, never held across a
// Runner or Heads call.
type Scheduler struct {
	mu      sync.Mutex
	store   Store
	runner  Runner
	heads   Heads
	catalog Catalog
	clock   Clock
	// cleanupTimeout is startCleanupTimeout; tests shorten it.
	cleanupTimeout time.Duration
	backoff        Backoff
	// maxRunning caps the builds running at once, across every key.
	maxRunning int
	changes    changes
}

// New returns a scheduler over st. Its writes to st signal the
// subscribers (Subscribe).
func New(st Store, runner Runner, heads Heads, cat Catalog, clock Clock, opts ...Option) *Scheduler {
	s := &Scheduler{runner: runner, heads: heads, catalog: cat, clock: clock,
		cleanupTimeout: startCleanupTimeout, backoff: DefaultBackoff,
		maxRunning: DefaultMaxRunning}
	for _, opt := range opts {
		opt(s)
	}
	s.store = notifyingStore{Store: st, changed: s.changes.publish}
	return s
}

// Get returns the build a request id names: its own row, or the row that
// merged it. store.ErrNotFound without one.
func (s *Scheduler) Get(ctx context.Context, id string) (store.Build, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.store.FindRequest(ctx, id)
}

// key is a queue's identity.
type key struct {
	image, environment string
}

func keyOf(b store.Build) key { return key{b.Image, b.Environment} }

func ptr(t time.Time) *time.Time { return &t }
