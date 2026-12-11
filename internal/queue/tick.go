package queue

import (
	"context"
	"errors"
	"time"

	"github.com/sperano/fonderie/internal/store"
)

// Tick starts what can start at now: for every key with no running build,
// the first of its due rows, in created_at order, that is ready, while
// fewer than the scheduler's maxRunning builds run in all (WithMaxRunning);
// the keys are visited by their oldest pending row, so the longest waiting
// key takes a free slot first. With no slot free, Tick reads no check runs
// and claims nothing, even when a build ends before its claim: the next
// tick, which reads the checks, fills that slot. A due
// branch-head row whose required checks have not all passed is marked
// waiting with the reason and skipped, so it does not hold back the rows
// behind it; it is checked again on the next tick. A Start error leaves the
// row queued with the error as its reason and ends the key's turn until
// the next tick. Errors of one key do not stop the others; they are
// returned joined.
//
// Tick holds the mutex only while it reads and writes the store: it reads
// the check runs before it claims the rows (a row whose SHA changed in
// between waits with ReasonChecksUnread), and it starts the claimed rows'
// Tasks after releasing it (see start).
func (s *Scheduler) Tick(ctx context.Context, now time.Time) error {
	commits, free, err := s.commitsToCheck(ctx, now)
	if err != nil || !free {
		return err
	}
	reads := s.readChecks(ctx, commits)
	claimed, errs := s.claimDue(ctx, now, reads)
	for _, b := range claimed {
		if err := s.start(ctx, b); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// commitsToCheck lists the commits whose check runs the due branch-head
// rows of the idle keys wait on, up to each key's first row that is ready
// without checks. free is false, and commits nil, when no slot is free.
func (s *Scheduler) commitsToCheck(ctx context.Context, now time.Time) (commits []commit, free bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	active, err := s.store.ListActive(ctx)
	if err != nil {
		return nil, false, err
	}
	if s.freeSlots(active) == 0 {
		return nil, false, nil
	}
	for _, pending := range idleQueues(active) {
		for _, b := range pending {
			if !due(b, now) {
				continue
			}
			img, gated, reason := s.gate(b)
			if gated {
				commits = append(commits, commit{img.Repository, b.SHA})
				continue
			}
			if reason == "" {
				break
			}
		}
	}
	return commits, true, nil
}

// claimDue marks running, for every idle key while a slot is free, the
// first due row that is ready, and returns the claimed rows.
func (s *Scheduler) claimDue(ctx context.Context, now time.Time, reads map[commit]checkRead) ([]store.Build, []error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	active, err := s.store.ListActive(ctx)
	if err != nil {
		return nil, []error{err}
	}
	var claimed []store.Build
	var errs []error
	free := s.freeSlots(active)
	for _, pending := range idleQueues(active) {
		if len(claimed) == free {
			break
		}
		b, ok, err := s.claimKey(ctx, pending, now, reads)
		switch {
		case err != nil:
			errs = append(errs, err)
		case ok:
			claimed = append(claimed, b)
		}
	}
	return claimed, errs
}

// freeSlots is how many more builds may run besides the running ones in
// active: none when maxRunning or more already run.
func (s *Scheduler) freeSlots(active []store.Build) int {
	running := 0
	for _, b := range active {
		if b.State == store.StateRunning {
			running++
		}
	}
	return max(s.maxRunning-running, 0)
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

func (s *Scheduler) claimKey(ctx context.Context, pending []store.Build, now time.Time, reads map[commit]checkRead) (store.Build, bool, error) {
	for _, b := range pending {
		if !due(b, now) {
			continue
		}
		if ready, reason := s.ready(b, reads); !ready {
			if err := s.wait(ctx, b, reason); err != nil {
				return store.Build{}, false, err
			}
			continue
		}
		b.State, b.Reason, b.StartedAt = store.StateRunning, "", ptr(now)
		if err := s.store.Update(ctx, b); err != nil {
			return store.Build{}, false, err
		}
		return b, true, nil
	}
	return store.Build{}, false, nil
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
