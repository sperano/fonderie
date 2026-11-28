package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/store"
)

// Completed records the end of a running build's Task. A failed
// branch-head build is queued again for the same SHA with attempt+1, due
// at once, until its image's maxAttempts; the last failure is recorded
// failed with reason retry-exhausted. It is not retried when a newer head
// of its branch is already pending: that row builds instead. A manual
// build is never retried. ErrNotRunning when the build is not running or
// result names another Task than the build's.
func (s *Scheduler) Completed(ctx context.Context, buildID string, result Result) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, ok := finalStates[result.Status]
	if !ok {
		return fmt.Errorf("%w %s: unknown result status %q", ErrInvalidRequest, buildID, result.Status)
	}
	b, err := s.store.FindRequest(ctx, buildID)
	if err != nil {
		return err
	}
	if b.ID != buildID || b.State != store.StateRunning ||
		(result.TaskName != "" && result.TaskName != b.TaskName) {
		return fmt.Errorf("%w: %s (state %s, task %q)", ErrNotRunning, buildID, b.State, b.TaskName)
	}
	if state == store.StateFailed && b.Kind == store.KindBranchHead {
		return s.failHead(ctx, b, result)
	}
	return s.store.Update(ctx, finish(b, state, result.Reason, result.Detail, s.clock.Now()))
}

func (s *Scheduler) failHead(ctx context.Context, b store.Build, result Result) error {
	now := s.clock.Now()
	_, newer, err := s.pendingHead(ctx, keyOf(b), b.Branch)
	switch {
	case err != nil:
		return err
	case newer:
		return s.store.Update(ctx, finish(b, store.StateFailed, result.Reason, result.Detail, now))
	case b.Attempt >= s.maxAttempts(b):
		return s.store.Update(ctx, finish(b, store.StateFailed, ReasonRetryExhausted, result.Detail, now))
	}
	retry := b
	retry.State, retry.Attempt = store.StateQueued, b.Attempt+1
	retry.Reason = fmt.Sprintf("attempt %d failed: %s", b.Attempt, result.Reason)
	retry.StartedAt, retry.TaskName, retry.NotBefore, retry.Result = nil, "", nil, nil
	return s.store.Update(ctx, retry)
}

// maxAttempts is the image's onPush maxAttempts; the catalogue default
// when the image has left the catalogue or lost its push automation.
func (s *Scheduler) maxAttempts(b store.Build) int {
	img, err := s.catalog.Lookup(b.Image, b.Environment)
	if err != nil || img.OnPush == nil {
		return catalog.DefaultMaxAttempts
	}
	return img.OnPush.MaxAttempts
}

// Cancel stops a build: a queued or waiting one is cancelled at once, a
// running one has its Task stopped first (a Stop error leaves it running).
// Either way the key is free for the next tick. ErrNotCancellable for a
// finished build, store.ErrNotFound for an unknown id.
func (s *Scheduler) Cancel(ctx context.Context, id string) (store.Build, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.store.FindRequest(ctx, id)
	if err != nil {
		return store.Build{}, err
	}
	if b.State.Finished() {
		return store.Build{}, fmt.Errorf("%w: %s is %s", ErrNotCancellable, b.ID, b.State)
	}
	if b.State == store.StateRunning && b.TaskName != "" {
		if err := s.runner.Stop(ctx, b.TaskName); err != nil {
			return store.Build{}, fmt.Errorf("stop %s: %w", b.TaskName, err)
		}
	}
	b = finish(b, store.StateCancelled, ReasonCancelled, b.Result, s.clock.Now())
	if err := s.store.Update(ctx, b); err != nil {
		return store.Build{}, err
	}
	return b, nil
}

// Recover reconciles the running rows with the Tasks found at start-up: a
// row whose Task is in existing keeps running (adopting the Task's name
// when the row has none: a crash between Start and storing it), any other
// is failed with reason "task lost". Queued and waiting rows are left
// alone; the next tick starts them.
func (s *Scheduler) Recover(ctx context.Context, existing []TaskRef) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	active, err := s.store.ListActive(ctx)
	if err != nil {
		return err
	}
	now := s.clock.Now()
	var errs []error
	for _, b := range active {
		if b.State != store.StateRunning {
			continue
		}
		if err := s.recoverOne(ctx, b, existing, now); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (s *Scheduler) recoverOne(ctx context.Context, b store.Build, existing []TaskRef, now time.Time) error {
	i := slices.IndexFunc(existing, func(t TaskRef) bool {
		return t.BuildID == b.ID && (b.TaskName == "" || t.TaskName == b.TaskName)
	})
	switch {
	case i < 0:
		return s.store.Update(ctx, finish(b, store.StateFailed, ReasonTaskLost, b.Result, now))
	case b.TaskName == "":
		b.TaskName = existing[i].TaskName
		return s.store.Update(ctx, b)
	}
	return nil
}

// finish moves b to a final state at now.
func finish(b store.Build, state store.State, reason string, result json.RawMessage, now time.Time) store.Build {
	b.State, b.Reason, b.Result, b.FinishedAt = state, reason, result, ptr(now)
	return b
}
