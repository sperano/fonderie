package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/sperano/fonderie/internal/store"
)

// startCleanupTimeout bounds the store and Runner calls that record or
// undo a Start once it returned.
const startCleanupTimeout = 30 * time.Second

// start creates the Task of b, a row claimKey marked running, without
// holding the mutex. The row is claimed first, so a crash before the Task
// name is stored leaves a running row Recover marks lost rather than a
// Task no row knows. Once the Task exists, it is recorded on the row, or
// stopped when the row no longer waits for it: cancelled or ended while
// the Task started, or the name could not be stored. A Start error puts a
// row still waiting for its Task back to queued.
//
// What follows Start runs under its own context, detached from ctx's
// cancellation and bounded by startCleanupTimeout: a shutdown that cancels
// ctx while the Task starts must not leave the Task unrecorded and
// unstopped, nor the key claimed by a start that failed.
func (s *Scheduler) start(ctx context.Context, b store.Build) error {
	name, startErr := s.runner.Start(ctx, b)
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), startCleanupTimeout)
	defer cancel()
	orphan, err := s.recordStart(cleanup, b, name, startErr)
	if orphan != "" {
		if serr := s.runner.Stop(cleanup, orphan); serr != nil {
			err = errors.Join(err, fmt.Errorf("stop %s: %w", orphan, serr))
		}
	}
	return err
}

// recordStart stores the outcome of b's Start under the mutex and returns
// the name of a Task to stop, when no row owns it.
func (s *Scheduler) recordStart(ctx context.Context, b store.Build, name string, startErr error) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, err := s.store.FindRequest(ctx, b.ID)
	if err != nil {
		if startErr != nil {
			return "", errors.Join(fmt.Errorf("start %s: %w", b.ID, startErr), err)
		}
		return name, err
	}
	claimed := cur.ID == b.ID && cur.State == store.StateRunning &&
		cur.Attempt == b.Attempt && cur.TaskName == ""
	if startErr != nil {
		return "", s.unclaim(ctx, cur, claimed, startErr)
	}
	if !claimed {
		return name, nil
	}
	cur.TaskName = name
	if err := s.store.Update(ctx, cur); err != nil {
		return name, err
	}
	return "", nil
}

// unclaim puts a row whose Start failed back to queued, with the error as
// its reason, when it still waits for its Task.
func (s *Scheduler) unclaim(ctx context.Context, cur store.Build, claimed bool, startErr error) error {
	err := fmt.Errorf("start %s: %w", cur.ID, startErr)
	if !claimed {
		return err
	}
	cur.State, cur.Reason = store.StateQueued, fmt.Sprintf("start failed: %v", startErr)
	cur.StartedAt = nil
	if uerr := s.store.Update(ctx, cur); uerr != nil {
		return errors.Join(startErr, uerr)
	}
	return err
}
