package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Update writes every mutable column of b (all but id, image, environment,
// kind, requested_by, source and created_at; cancelled_by, task_uid and
// rate_limited_attempts included) as given: the scheduler owns
// the timestamps. ErrNotFound when no row has b's id, ErrConflict when the
// write would break a queue invariant.
func (s *Store) Update(ctx context.Context, b Build) error {
	if err := b.Validate(); err != nil {
		return err
	}
	tag, err := s.pool.Exec(ctx, `UPDATE builds SET ref = $2, branch = $3, sha = $4, state = $5,
			not_before = $6, started_at = $7, finished_at = $8, task_name = $9, attempt = $10,
			result = $11, reason = $12, first_seen_at = $13, merged_ids = $14, cancelled_by = $15,
			task_uid = $16, rate_limited_attempts = $17
		WHERE id = $1`,
		b.ID, b.Ref, null(b.Branch), null(b.SHA), b.State, b.NotBefore, b.StartedAt, b.FinishedAt,
		null(b.TaskName), max(b.Attempt, 1), nullJSON(b.Result), null(b.Reason), b.FirstSeenAt,
		ids(b.MergedIDs), null(b.CancelledBy), null(b.TaskUID), b.RateLimitedAttempts)
	if err != nil {
		return uniqueErr(err, b.ID)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrNotFound, b.ID)
	}
	return nil
}

// FindRequest returns the build a request id names: the row with that id,
// else the oldest row that merged it. ErrNotFound when neither exists.
// The merged-id half is a containment (@>) so that builds_merged_ids, a
// GIN index, serves it.
func (s *Store) FindRequest(ctx context.Context, id string) (Build, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+buildColumns+` FROM (
			SELECT *, 0 AS merged FROM builds WHERE id = $1
			UNION ALL
			SELECT *, 1 FROM builds WHERE merged_ids @> ARRAY[$1]::text[]
		) found ORDER BY merged, created_at, id COLLATE "C" LIMIT 1`, id)
	if err != nil {
		return Build{}, err
	}
	b, err := pgx.CollectExactlyOneRow(rows, scanBuild)
	if errors.Is(err, pgx.ErrNoRows) {
		return Build{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return b, err
}

// ListRecentFinished returns, for every key, its perKey most recently
// finished builds; ordered by key (image, environment), then newest first
// (finished_at, then id, descending). Text sorts bytewise (COLLATE "C"),
// as Go compares strings.
func (s *Store) ListRecentFinished(ctx context.Context, perKey int) ([]Build, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+buildColumns+` FROM (
			SELECT *, row_number() OVER (PARTITION BY image, environment
				ORDER BY finished_at DESC NULLS LAST, id COLLATE "C" DESC) AS n
			FROM builds WHERE NOT (state = ANY($1))
		) recent WHERE n <= $2
		ORDER BY image COLLATE "C", environment COLLATE "C", finished_at DESC NULLS LAST,
			id COLLATE "C" DESC`, ActiveStates, perKey)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanBuild)
}

// BuiltStates are the final states of a build whose SHA needs no other
// build: it was published (or already pinned), or a newer head superseded
// it.
var BuiltStates = []State{StateSucceeded, StateSuperseded}

// LastBuilt returns the key's most recently finished build in BuiltStates
// (finished_at, then id, descending, as ListRecentFinished orders);
// ErrNotFound when the key has none.
func (s *Store) LastBuilt(ctx context.Context, image, environment string) (Build, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+buildColumns+` FROM builds
		WHERE image = $1 AND environment = $2 AND state = ANY($3)
		ORDER BY finished_at DESC NULLS LAST, id COLLATE "C" DESC LIMIT 1`,
		image, environment, BuiltStates)
	if err != nil {
		return Build{}, err
	}
	b, err := pgx.CollectExactlyOneRow(rows, scanBuild)
	if errors.Is(err, pgx.ErrNoRows) {
		return Build{}, fmt.Errorf("%w: no built build of %s/%s", ErrNotFound, image, environment)
	}
	return b, err
}

// FindCancelled returns the key's most recently finished cancelled build
// of sha (finished_at, then id, descending); ErrNotFound when it has none.
func (s *Store) FindCancelled(ctx context.Context, image, environment, sha string) (Build, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+buildColumns+` FROM builds
		WHERE image = $1 AND environment = $2 AND sha = $3 AND state = $4
		ORDER BY finished_at DESC NULLS LAST, id COLLATE "C" DESC LIMIT 1`,
		image, environment, sha, StateCancelled)
	if err != nil {
		return Build{}, err
	}
	b, err := pgx.CollectExactlyOneRow(rows, scanBuild)
	if errors.Is(err, pgx.ErrNoRows) {
		return Build{}, fmt.Errorf("%w: no cancelled build of %s/%s at %s", ErrNotFound, image, environment, sha)
	}
	return b, err
}
