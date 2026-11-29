package queue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/store"
)

// Request asks for a build.
type Request struct {
	// ID is the request id, chosen by the requester; resubmitting it
	// returns the build it already names.
	ID          string
	Image       string
	Environment string
	Kind        store.Kind
	// Ref is what a manual build builds; a branch-head build builds SHA,
	// so its Ref is empty or SHA.
	Ref string
	// Branch and SHA name the head a branch-head request builds.
	Branch      string
	SHA         string
	RequestedBy string
	Source      store.Source
}

// Outcome says what Submit did with a request.
type Outcome string

const (
	// OutcomeCreated: the request is a new row.
	OutcomeCreated Outcome = "created"
	// OutcomeMerged: the request updated the pending row of its branch
	// (or repeated its SHA) and its id is in that row's merged_ids.
	OutcomeMerged Outcome = "merged"
	// OutcomeExisting: the id was already known; nothing changed.
	OutcomeExisting Outcome = "existing"
)

// Submit queues r and returns the row that carries it. An id already known
// (a row's id or one of its merged ids) returns that row unchanged with
// OutcomeExisting. A manual request is always its own row, due at once. A
// branch-head request updates the key's pending row of the same branch
// when there is one (OutcomeMerged), else adds a row due after the quiet
// window.
func (s *Scheduler) Submit(ctx context.Context, r Request) (store.Build, Outcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.submit(ctx, r)
}

// submit is Submit under the mutex.
func (s *Scheduler) submit(ctx context.Context, r Request) (store.Build, Outcome, error) {
	existing, err := s.store.FindRequest(ctx, r.ID)
	switch {
	case err == nil:
		return existing, OutcomeExisting, nil
	case !errors.Is(err, store.ErrNotFound):
		return store.Build{}, "", err
	}
	img, err := s.catalog.Lookup(r.Image, r.Environment)
	if err != nil {
		return store.Build{}, "", err
	}
	now := s.clock.Now()
	switch r.Kind {
	case store.KindManual:
		return s.submitManual(ctx, r, now)
	case store.KindBranchHead:
		return s.submitBranchHead(ctx, r, img, now)
	}
	return store.Build{}, "", fmt.Errorf("%w %s: unknown kind %q", ErrInvalidRequest, r.ID, r.Kind)
}

func (s *Scheduler) submitManual(ctx context.Context, r Request, now time.Time) (store.Build, Outcome, error) {
	if r.Ref == "" {
		return store.Build{}, "", fmt.Errorf("%w %s: a manual build needs a ref", ErrInvalidRequest, r.ID)
	}
	b := newBuild(r, now)
	if err := s.store.Insert(ctx, b); err != nil {
		return store.Build{}, "", err
	}
	return b, OutcomeCreated, nil
}

func (s *Scheduler) submitBranchHead(ctx context.Context, r Request, img catalog.Image, now time.Time) (store.Build, Outcome, error) {
	if err := validateBranchHead(r, img); err != nil {
		return store.Build{}, "", err
	}
	pending, found, err := s.pendingHead(ctx, key{r.Image, r.Environment}, r.Branch)
	if err != nil {
		return store.Build{}, "", err
	}
	if found {
		merged := mergeHead(pending, r, img.OnPush, now)
		if err := s.store.Update(ctx, merged); err != nil {
			return store.Build{}, "", err
		}
		return merged, OutcomeMerged, nil
	}
	b := newBuild(r, now)
	b.Ref, b.FirstSeenAt = r.SHA, ptr(now)
	b.NotBefore = ptr(quietUntil(now, now, img.OnPush))
	if err := s.store.Insert(ctx, b); err != nil {
		return store.Build{}, "", err
	}
	return b, OutcomeCreated, nil
}

func validateBranchHead(r Request, img catalog.Image) error {
	switch {
	case r.Branch == "" || r.SHA == "":
		return fmt.Errorf("%w %s: a branch-head build needs a branch and a sha", ErrInvalidRequest, r.ID)
	case r.Ref != "" && r.Ref != r.SHA:
		return fmt.Errorf("%w %s: a branch-head build's ref is its sha", ErrInvalidRequest, r.ID)
	case img.OnPush == nil:
		return fmt.Errorf("%w %s: image %q has no push automation", ErrInvalidRequest, r.ID, img.Name)
	case !slices.Contains(img.OnPush.Branches, r.Branch):
		return fmt.Errorf("%w %s: branch %q is not one of image %q's onPush branches",
			ErrInvalidRequest, r.ID, r.Branch, img.Name)
	}
	return nil
}

// pendingHead finds the key's queued or waiting branch-head row of branch.
func (s *Scheduler) pendingHead(ctx context.Context, k key, branch string) (store.Build, bool, error) {
	active, err := s.store.ListActive(ctx)
	if err != nil {
		return store.Build{}, false, err
	}
	for _, b := range active {
		if keyOf(b) == k && b.Kind == store.KindBranchHead && b.Branch == branch && isPending(b.State) {
			return b, true, nil
		}
	}
	return store.Build{}, false, nil
}

// mergeHead folds r into the pending row b. The id is always recorded; a
// SHA the row already has changes nothing else. A newer head (the later
// arrival) replaces the SHA, goes back to queued at attempt 1 (a retry's
// failures were the old SHA's) and restarts the quiet window, capped at
// first_seen_at + maxWaitSeconds.
func mergeHead(b store.Build, r Request, onPush *catalog.OnPush, now time.Time) store.Build {
	b.MergedIDs = append(slices.Clone(b.MergedIDs), r.ID)
	if r.SHA == b.SHA {
		return b
	}
	firstSeen := now
	if b.FirstSeenAt != nil {
		firstSeen = *b.FirstSeenAt
	}
	b.Ref, b.SHA = r.SHA, r.SHA
	b.State, b.Reason, b.Attempt = store.StateQueued, "", 1
	b.NotBefore = ptr(quietUntil(now, firstSeen, onPush))
	return b
}

// quietUntil is now + quietSeconds, never later than firstSeen +
// maxWaitSeconds.
func quietUntil(now, firstSeen time.Time, onPush *catalog.OnPush) time.Time {
	quiet := now.Add(time.Duration(onPush.QuietSeconds) * time.Second)
	limit := firstSeen.Add(time.Duration(onPush.MaxWaitSeconds) * time.Second)
	if quiet.After(limit) {
		return limit
	}
	return quiet
}

func newBuild(r Request, now time.Time) store.Build {
	return store.Build{
		ID: r.ID, Image: r.Image, Environment: r.Environment, Kind: r.Kind,
		Ref: r.Ref, Branch: r.Branch, SHA: r.SHA, State: store.StateQueued,
		RequestedBy: r.RequestedBy, Source: r.Source, CreatedAt: now, Attempt: 1,
	}
}

func isPending(s store.State) bool {
	return s == store.StateQueued || s == store.StateWaiting
}
