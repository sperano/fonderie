package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/sperano/fonderie/internal/store"
)

// Tick starts what can start at now: for every key with no running build,
// the first of its due rows, in created_at order, that is ready. A due
// branch-head row whose required checks have not all passed is marked
// waiting with the reason and skipped, so it does not hold back the rows
// behind it; it is checked again on the next tick. A Start error leaves the
// row queued with the error as its reason and ends the key's turn until
// the next tick. Errors of one key do not stop the others; they are
// returned joined.
func (s *Scheduler) Tick(ctx context.Context, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	active, err := s.store.ListActive(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, pending := range idleQueues(active) {
		if err := s.tickKey(ctx, pending, now); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// idleQueues groups the pending rows of the keys with no running build,
// keeping ListActive's order (created_at, then id) and the order in which
// the keys first appear.
func idleQueues(active []store.Build) [][]store.Build {
	busy := map[key]bool{}
	for _, b := range active {
		if b.State == store.StateRunning {
			busy[keyOf(b)] = true
		}
	}
	index := map[key]int{}
	var queues [][]store.Build
	for _, b := range active {
		k := keyOf(b)
		if busy[k] || !isPending(b.State) {
			continue
		}
		i, ok := index[k]
		if !ok {
			i = len(queues)
			index[k] = i
			queues = append(queues, nil)
		}
		queues[i] = append(queues[i], b)
	}
	return queues
}

func (s *Scheduler) tickKey(ctx context.Context, pending []store.Build, now time.Time) error {
	for _, b := range pending {
		if !due(b, now) {
			continue
		}
		ready, reason, err := s.ready(ctx, b)
		if err != nil {
			return err
		}
		if !ready {
			if err := s.wait(ctx, b, reason); err != nil {
				return err
			}
			continue
		}
		return s.start(ctx, b, now)
	}
	return nil
}

// due: not_before is unset or not in the future.
func due(b store.Build, now time.Time) bool {
	return b.NotBefore == nil || !b.NotBefore.After(now)
}

// wait marks b waiting with reason, writing only when that changes it.
func (s *Scheduler) wait(ctx context.Context, b store.Build, reason string) error {
	if b.State == store.StateWaiting && b.Reason == reason {
		return nil
	}
	b.State, b.Reason = store.StateWaiting, reason
	return s.store.Update(ctx, b)
}

// start claims the key (state running) before creating the Task, so a
// crash between the two leaves a running row Recover marks lost rather
// than a Task no row knows. A Start error puts the row back to queued.
func (s *Scheduler) start(ctx context.Context, b store.Build, now time.Time) error {
	queued := b
	b.State, b.Reason, b.StartedAt = store.StateRunning, "", ptr(now)
	if err := s.store.Update(ctx, b); err != nil {
		return err
	}
	name, err := s.runner.Start(ctx, b)
	if err != nil {
		queued.State, queued.Reason = store.StateQueued, fmt.Sprintf("start failed: %v", err)
		if uerr := s.store.Update(ctx, queued); uerr != nil {
			return errors.Join(err, uerr)
		}
		return fmt.Errorf("start %s: %w", b.ID, err)
	}
	b.TaskName = name
	return s.store.Update(ctx, b)
}
