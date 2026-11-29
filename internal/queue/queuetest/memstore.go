// Package queuetest has in-memory doubles for the scheduler's
// dependencies: a Store that behaves as the Postgres store does (the
// shared suite in internal/queue runs against both), a Runner, Heads and a
// Clock.
package queuetest

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/sperano/fonderie/internal/store"
)

// MemStore is the store in memory: the same validation, errors, order and
// queue invariants as *store.Store. Like the database, every call fails
// with the context's error once it is done.
type MemStore struct {
	mu     sync.Mutex
	builds map[string]store.Build
	// Now stamps created_at when Insert gets it zero, as the database's
	// now() does.
	Now func() time.Time
}

// NewMemStore returns an empty store stamping with now.
func NewMemStore(now func() time.Time) *MemStore {
	return &MemStore{builds: map[string]store.Build{}, Now: now}
}

// Insert stores a new build.
func (m *MemStore) Insert(ctx context.Context, b store.Build) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := b.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.builds[b.ID]; ok {
		return fmt.Errorf("%w: %s", store.ErrExists, b.ID)
	}
	b.Attempt = max(b.Attempt, 1)
	if b.CreatedAt.IsZero() {
		b.CreatedAt = m.Now()
	}
	if err := m.checkInvariants(b); err != nil {
		return err
	}
	m.builds[b.ID] = clone(b)
	return nil
}

// Update writes b's mutable columns.
func (m *MemStore) Update(ctx context.Context, b store.Build) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := b.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.builds[b.ID]
	if !ok {
		return fmt.Errorf("%w: %s", store.ErrNotFound, b.ID)
	}
	b.Image, b.Environment, b.Kind = old.Image, old.Environment, old.Kind
	b.RequestedBy, b.Source, b.CreatedAt = old.RequestedBy, old.Source, old.CreatedAt
	b.Attempt = max(b.Attempt, 1)
	if err := m.checkInvariants(b); err != nil {
		return err
	}
	m.builds[b.ID] = clone(b)
	return nil
}

// checkInvariants refuses what migration 0002's unique indexes refuse.
func (m *MemStore) checkInvariants(b store.Build) error {
	for _, o := range m.builds {
		if o.ID == b.ID || o.Image != b.Image || o.Environment != b.Environment {
			continue
		}
		if b.State == store.StateRunning && o.State == store.StateRunning {
			return fmt.Errorf("%w: %s (builds_one_running)", store.ErrConflict, b.ID)
		}
		if pendingHead(b) && pendingHead(o) && b.Branch == o.Branch {
			return fmt.Errorf("%w: %s (builds_one_pending_head)", store.ErrConflict, b.ID)
		}
	}
	return nil
}

// pendingHead: in builds_one_pending_head, where a NULL branch is never
// equal to another.
func pendingHead(b store.Build) bool {
	return b.Kind == store.KindBranchHead && b.Branch != "" &&
		(b.State == store.StateQueued || b.State == store.StateWaiting)
}

// FindRequest returns the row with id, else the oldest row that merged it.
func (m *MemStore) FindRequest(ctx context.Context, id string) (store.Build, error) {
	if err := ctx.Err(); err != nil {
		return store.Build{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if b, ok := m.builds[id]; ok {
		return clone(b), nil
	}
	var found []store.Build
	for _, b := range m.builds {
		if slices.Contains(b.MergedIDs, id) {
			found = append(found, b)
		}
	}
	if len(found) == 0 {
		return store.Build{}, fmt.Errorf("%w: %s", store.ErrNotFound, id)
	}
	slices.SortFunc(found, byCreated)
	return clone(found[0]), nil
}

// ListActive returns the unfinished builds by created_at, then id.
func (m *MemStore) ListActive(ctx context.Context) ([]store.Build, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []store.Build
	for _, b := range m.builds {
		if slices.Contains(store.ActiveStates, b.State) {
			out = append(out, clone(b))
		}
	}
	slices.SortFunc(out, byCreated)
	return out, nil
}

// ListRecentFinished returns each key's perKey latest finished builds.
func (m *MemStore) ListRecentFinished(ctx context.Context, perKey int) ([]store.Build, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var all []store.Build
	for _, b := range m.builds {
		if !slices.Contains(store.ActiveStates, b.State) {
			all = append(all, clone(b))
		}
	}
	slices.SortFunc(all, byKeyNewest)
	var out []store.Build
	count := map[[2]string]int{}
	for _, b := range all {
		k := [2]string{b.Image, b.Environment}
		if count[k] < perKey {
			count[k]++
			out = append(out, b)
		}
	}
	return out, nil
}

// LastBuilt returns the key's latest finished build in store.BuiltStates.
func (m *MemStore) LastBuilt(ctx context.Context, image, environment string) (store.Build, error) {
	if err := ctx.Err(); err != nil {
		return store.Build{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var built []store.Build
	for _, b := range m.builds {
		if b.Image == image && b.Environment == environment && slices.Contains(store.BuiltStates, b.State) {
			built = append(built, b)
		}
	}
	if len(built) == 0 {
		return store.Build{}, fmt.Errorf("%w: no built build of %s/%s", store.ErrNotFound, image, environment)
	}
	slices.SortFunc(built, byKeyNewest)
	return clone(built[0]), nil
}

// FindCancelled returns the key's latest cancelled build of sha.
func (m *MemStore) FindCancelled(ctx context.Context, image, environment, sha string) (store.Build, error) {
	if err := ctx.Err(); err != nil {
		return store.Build{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var cancelled []store.Build
	for _, b := range m.builds {
		if b.Image == image && b.Environment == environment && b.SHA == sha && b.State == store.StateCancelled {
			cancelled = append(cancelled, b)
		}
	}
	if len(cancelled) == 0 {
		return store.Build{}, fmt.Errorf("%w: no cancelled build of %s/%s at %s", store.ErrNotFound, image, environment, sha)
	}
	slices.SortFunc(cancelled, byKeyNewest)
	return clone(cancelled[0]), nil
}

func byCreated(a, b store.Build) int {
	return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
}

// byKeyNewest: key, then finished_at descending with NULL last, then id
// descending.
func byKeyNewest(a, b store.Build) int {
	return cmp.Or(cmp.Compare(a.Image, b.Image), cmp.Compare(a.Environment, b.Environment),
		compareFinished(a.FinishedAt, b.FinishedAt), cmp.Compare(b.ID, a.ID))
}

func compareFinished(a, b *time.Time) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return 1
	case b == nil:
		return -1
	}
	return b.Compare(*a)
}

// clone copies b so no caller shares its pointers or slices with the store.
func clone(b store.Build) store.Build {
	for _, p := range []**time.Time{&b.NotBefore, &b.StartedAt, &b.FinishedAt, &b.FirstSeenAt} {
		if *p != nil {
			v := **p
			*p = &v
		}
	}
	b.MergedIDs = slices.Clone(b.MergedIDs)
	if b.Result != nil {
		b.Result = bytes.Clone(b.Result)
	}
	return b
}
