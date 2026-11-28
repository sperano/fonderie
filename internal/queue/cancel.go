package queue

import (
	"context"
	"fmt"

	"github.com/sperano/fonderie/internal/store"
)

// Cancel stops a build: a queued or waiting one is cancelled at once, a
// running one has its Task stopped first (a Stop error leaves it running).
// A running build whose Task is still starting is cancelled at once; the
// start stops the Task when it finds the row cancelled. Either way the key
// is free for the next tick. ErrNotCancellable for a finished build,
// store.ErrNotFound for an unknown id.
//
// Stop runs without the mutex. When the build moved on meanwhile, Cancel
// answers for the row as it is then: ErrNotCancellable once it finished,
// and a cancel of its next attempt when it was retried.
func (s *Scheduler) Cancel(ctx context.Context, id string) (store.Build, error) {
	return s.CancelBy(ctx, id, "")
}

// CancelBy is Cancel recording who cancelled (cancelled_by); by may be
// empty.
func (s *Scheduler) CancelBy(ctx context.Context, id, by string) (store.Build, error) {
	b, stop, err := s.cancelNow(ctx, id, by)
	if err != nil || !stop {
		return b, err
	}
	if err := s.runner.Stop(ctx, b.TaskName); err != nil {
		return store.Build{}, fmt.Errorf("stop %s: %w", b.TaskName, err)
	}
	return s.cancelStopped(ctx, id, by, b)
}

// cancelNow cancels a build that has no Task to stop, or returns it with
// stop set when its Task must be stopped first.
func (s *Scheduler) cancelNow(ctx context.Context, id, by string) (store.Build, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.store.FindRequest(ctx, id)
	if err != nil {
		return store.Build{}, false, err
	}
	if b.State.Finished() {
		return store.Build{}, false, fmt.Errorf("%w: %s is %s", ErrNotCancellable, b.ID, b.State)
	}
	if b.State == store.StateRunning && b.TaskName != "" {
		return b, true, nil
	}
	b, err = s.cancelled(ctx, b, by)
	return b, false, err
}

// cancelStopped records the cancel of stopped, whose Task Stop deleted,
// when the row still runs that Task; otherwise it cancels the row as it is
// now.
func (s *Scheduler) cancelStopped(ctx context.Context, id, by string, stopped store.Build) (store.Build, error) {
	s.mu.Lock()
	cur, err := s.store.FindRequest(ctx, id)
	if err == nil && cur.State == store.StateRunning && cur.TaskName == stopped.TaskName {
		defer s.mu.Unlock()
		return s.cancelled(ctx, cur, by)
	}
	s.mu.Unlock()
	if err != nil {
		return store.Build{}, err
	}
	return s.CancelBy(ctx, id, by)
}

func (s *Scheduler) cancelled(ctx context.Context, b store.Build, by string) (store.Build, error) {
	b = finish(b, store.StateCancelled, ReasonCancelled, b.Result, s.clock.Now())
	b.CancelledBy = by
	if err := s.store.Update(ctx, b); err != nil {
		return store.Build{}, err
	}
	return b, nil
}
