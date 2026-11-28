package queue

import (
	"cmp"
	"context"
	"slices"

	"github.com/sperano/fonderie/internal/store"
)

// Queue is one key's view: what runs, what waits in start order, and the
// last FinishedPerKey finished builds, newest first.
type Queue struct {
	Image       string
	Environment string
	// Running is nil when the key is idle.
	Running  *store.Build
	Pending  []store.Build
	Finished []store.Build
}

// Snapshot returns every key's queue, sorted by image then environment:
// each catalogued image's key, idle or not, and any other key the store
// still has rows for.
func (s *Scheduler) Snapshot(ctx context.Context) ([]Queue, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	active, err := s.store.ListActive(ctx)
	if err != nil {
		return nil, err
	}
	finished, err := s.store.ListRecentFinished(ctx, FinishedPerKey)
	if err != nil {
		return nil, err
	}
	queues := map[key]*Queue{}
	get := func(k key) *Queue {
		q, ok := queues[k]
		if !ok {
			q = &Queue{Image: k.image, Environment: k.environment}
			queues[k] = q
		}
		return q
	}
	for _, img := range s.catalog.Images() {
		get(key{img.Name, img.Environment})
	}
	for _, b := range active {
		q := get(keyOf(b))
		if b.State == store.StateRunning {
			q.Running = &b
		} else {
			q.Pending = append(q.Pending, b)
		}
	}
	for _, b := range finished {
		q := get(keyOf(b))
		q.Finished = append(q.Finished, b)
	}
	return sortedQueues(queues), nil
}

func sortedQueues(queues map[key]*Queue) []Queue {
	out := make([]Queue, 0, len(queues))
	for _, q := range queues {
		out = append(out, *q)
	}
	slices.SortFunc(out, func(a, b Queue) int {
		return cmp.Or(cmp.Compare(a.Image, b.Image), cmp.Compare(a.Environment, b.Environment))
	})
	return out
}
