package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// MaxIDLength bounds a request id: the Kelos Task is named after it, so an
// id is lowercase, as Kubernetes object names are.
const MaxIDLength = 30

// uniqueViolation is Postgres' SQLSTATE for a duplicate key.
const uniqueViolation = "23505"

// idPattern is 1 to MaxIDLength of [a-z0-9-], starting and ending with a
// letter or digit, so the Task name ending in it is a DNS label.
var idPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,28}[a-z0-9])?$`)

// idRule describes idPattern in errors.
const idRule = "must be 1 to %d of [a-z0-9-], starting and ending with a letter or digit"

// IDRule says what a valid request id is, for the API's problems.
var IDRule = fmt.Sprintf(idRule, MaxIDLength)

// ValidID reports whether id is a valid request id (see IDRule).
func ValidID(id string) bool { return idPattern.MatchString(id) }

// Kind says how a build's ref is chosen.
type Kind string

const (
	// KindManual builds the ref it was asked for, never merged with another.
	KindManual Kind = "manual"
	// KindBranchHead builds the head of a branch; newer pushes coalesce.
	KindBranchHead Kind = "branch-head"
)

// Source says where a request came from.
type Source string

const (
	SourceAPI       Source = "api"
	SourcePush      Source = "push"
	SourceReconcile Source = "reconcile"
)

// State is where a build is in its life.
type State string

const (
	StateQueued     State = "queued"
	StateWaiting    State = "waiting"
	StateRunning    State = "running"
	StateSucceeded  State = "succeeded"
	StateFailed     State = "failed"
	StateSuperseded State = "superseded"
	StateDeferred   State = "deferred"
	StateCancelled  State = "cancelled"
)

// ActiveStates are the states of a build not finished yet.
var ActiveStates = []State{StateQueued, StateWaiting, StateRunning}

var (
	kinds   = []Kind{KindManual, KindBranchHead}
	sources = []Source{SourceAPI, SourcePush, SourceReconcile}
	states  = []State{StateQueued, StateWaiting, StateRunning, StateSucceeded,
		StateFailed, StateSuperseded, StateDeferred, StateCancelled}
)

// Finished reports whether s is a final state.
func (s State) Finished() bool {
	return slices.Contains(states, s) && !slices.Contains(ActiveStates, s)
}

// ErrNotFound refuses an id no build has.
var ErrNotFound = errors.New("build not found")

// ErrExists refuses an Insert whose id is taken.
var ErrExists = errors.New("build already exists")

// ErrInvalid refuses a build or a state outside the schema's vocabulary.
var ErrInvalid = errors.New("invalid build")

// ErrConflict refuses a write that would break a queue invariant: a second
// running build of a key, or a second pending branch-head row of a key and
// branch.
var ErrConflict = errors.New("build conflicts with another")

// pkeyConstraint is the primary key's name: a duplicate id, not a broken
// queue invariant.
const pkeyConstraint = "builds_pkey"

// Build is one row of the builds table. Empty strings and nil pointers are
// NULL in the optional columns.
type Build struct {
	ID          string
	Image       string
	Environment string
	Kind        Kind
	// Ref is the SHA or branch requested; SHA the commit resolved when
	// the build is claimed.
	Ref         string
	Branch      string
	SHA         string
	State       State
	RequestedBy string
	Source      Source
	NotBefore   *time.Time
	// CreatedAt is the database's now() when Insert gets it zero.
	CreatedAt  time.Time
	StartedAt  *time.Time
	FinishedAt *time.Time
	TaskName   string
	// TaskUID is the Kubernetes UID of the Task named TaskName; empty when
	// unknown (no Task yet, or one an earlier release started).
	TaskUID string
	// Attempt counts from 1; Insert stores 1 when it is zero.
	Attempt int
	// RateLimitedAttempts counts the attempts before Attempt that ended
	// on a GitHub rate limit and do not count against maxAttempts; below
	// Attempt (counted as at least 1).
	RateLimitedAttempts int
	Result              json.RawMessage
	Reason              string
	// FirstSeenAt is when a branch-head row's first request arrived; nil
	// for a manual build.
	FirstSeenAt *time.Time
	// MergedIDs are the request ids coalesced into this row, oldest
	// first; nil when none.
	MergedIDs []string
	// CancelledBy is who cancelled the build, when the cancel said.
	CancelledBy string
}

// Validate checks the fields the schema constrains.
func (b Build) Validate() error {
	switch {
	case !idPattern.MatchString(b.ID):
		return fmt.Errorf("%w: id %q "+idRule, ErrInvalid, b.ID, MaxIDLength)
	case b.Image == "" || b.Environment == "" || b.Ref == "" || b.RequestedBy == "":
		return fmt.Errorf("%w %s: image, environment, ref and requested_by are required", ErrInvalid, b.ID)
	case !slices.Contains(kinds, b.Kind):
		return fmt.Errorf("%w %s: unknown kind %q", ErrInvalid, b.ID, b.Kind)
	case !slices.Contains(sources, b.Source):
		return fmt.Errorf("%w %s: unknown source %q", ErrInvalid, b.ID, b.Source)
	case !slices.Contains(states, b.State):
		return fmt.Errorf("%w %s: unknown state %q", ErrInvalid, b.ID, b.State)
	case b.Attempt < 0:
		return fmt.Errorf("%w %s: attempt %d is negative", ErrInvalid, b.ID, b.Attempt)
	case b.RateLimitedAttempts < 0 || b.RateLimitedAttempts >= max(b.Attempt, 1):
		return fmt.Errorf("%w %s: rate-limited attempts %d not in [0, attempt %d)",
			ErrInvalid, b.ID, b.RateLimitedAttempts, max(b.Attempt, 1))
	case b.Result != nil && !json.Valid(b.Result):
		return fmt.Errorf("%w %s: result is not JSON", ErrInvalid, b.ID)
	}
	for _, m := range b.MergedIDs {
		if !idPattern.MatchString(m) {
			return fmt.Errorf("%w %s: merged id %q "+idRule, ErrInvalid, b.ID, m, MaxIDLength)
		}
	}
	return nil
}

const buildColumns = `id, image, environment, kind, ref, branch, sha, state, requested_by,
	source, not_before, created_at, started_at, finished_at, task_name, attempt, result, reason, first_seen_at, merged_ids,
	cancelled_by, task_uid, rate_limited_attempts`

// Insert stores a new build; ErrExists when its id is taken.
func (s *Store) Insert(ctx context.Context, b Build) error {
	if err := b.Validate(); err != nil {
		return err
	}
	attempt := max(b.Attempt, 1)
	var created *time.Time
	if !b.CreatedAt.IsZero() {
		created = &b.CreatedAt
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO builds (`+buildColumns+`)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, coalesce($12, now()),
			$13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23)`,
		b.ID, b.Image, b.Environment, b.Kind, b.Ref, null(b.Branch), null(b.SHA), b.State,
		b.RequestedBy, b.Source, b.NotBefore, created, b.StartedAt, b.FinishedAt,
		null(b.TaskName), attempt, nullJSON(b.Result), null(b.Reason), b.FirstSeenAt, ids(b.MergedIDs),
		null(b.CancelledBy), null(b.TaskUID), b.RateLimitedAttempts)
	return uniqueErr(err, b.ID)
}

// Get returns the build with id; ErrNotFound without one.
func (s *Store) Get(ctx context.Context, id string) (Build, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+buildColumns+` FROM builds WHERE id = $1`, id)
	if err != nil {
		return Build{}, err
	}
	b, err := pgx.CollectExactlyOneRow(rows, scanBuild)
	if errors.Is(err, pgx.ErrNoRows) {
		return Build{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return b, err
}

// ListActive returns the builds not finished yet (queued, waiting,
// running), oldest first.
func (s *Store) ListActive(ctx context.Context) ([]Build, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+buildColumns+` FROM builds
		WHERE state = ANY($1) ORDER BY created_at, id COLLATE "C"`, ActiveStates)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanBuild)
}

// UpdateState moves a build to state with reason (empty clears it). It
// stamps started_at the first time the build runs and finished_at when it
// reaches a final state, both from the database clock.
func (s *Store) UpdateState(ctx context.Context, id string, state State, reason string) error {
	if !slices.Contains(states, state) {
		return fmt.Errorf("%w %s: unknown state %q", ErrInvalid, id, state)
	}
	tag, err := s.pool.Exec(ctx, `UPDATE builds SET state = $2, reason = $3,
			started_at = CASE WHEN $2 = 'running' THEN coalesce(started_at, now()) ELSE started_at END,
			finished_at = CASE WHEN $4 THEN coalesce(finished_at, now()) ELSE finished_at END
		WHERE id = $1`, id, state, null(reason), state.Finished())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return nil
}

func scanBuild(row pgx.CollectableRow) (Build, error) {
	var b Build
	var branch, sha, taskName, reason, cancelledBy, taskUID *string
	var result []byte
	err := row.Scan(&b.ID, &b.Image, &b.Environment, &b.Kind, &b.Ref, &branch, &sha, &b.State,
		&b.RequestedBy, &b.Source, &b.NotBefore, &b.CreatedAt, &b.StartedAt, &b.FinishedAt,
		&taskName, &b.Attempt, &result, &reason, &b.FirstSeenAt, &b.MergedIDs, &cancelledBy, &taskUID,
		&b.RateLimitedAttempts)
	if len(b.MergedIDs) == 0 {
		b.MergedIDs = nil
	}
	b.Branch, b.SHA, b.TaskName, b.Reason = deref(branch), deref(sha), deref(taskName), deref(reason)
	b.CancelledBy, b.TaskUID = deref(cancelledBy), deref(taskUID)
	if result != nil {
		b.Result = json.RawMessage(result)
	}
	return b, err
}

// uniqueErr turns a duplicate id into ErrExists and a broken queue
// invariant (the unique indexes of migration 0002) into ErrConflict.
func uniqueErr(err error, id string) error {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	switch {
	case !ok || pgErr.Code != uniqueViolation:
		return err
	case pgErr.ConstraintName == pkeyConstraint:
		return fmt.Errorf("%w: %s", ErrExists, id)
	default:
		return fmt.Errorf("%w: %s (%s)", ErrConflict, id, pgErr.ConstraintName)
	}
}

// ids is merged_ids as the NOT NULL column wants it.
func ids(v []string) []string {
	if v == nil {
		return []string{}
	}
	return v
}

func null(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func nullJSON(r json.RawMessage) any {
	if r == nil {
		return nil
	}
	return string(r)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
