package queue

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"github.com/sperano/fonderie/internal/store"
)

// OutcomeKnown: SubmitNewHead found the request's SHA already pending,
// running or last built for its key; nothing was queued.
const OutcomeKnown Outcome = "known"

// LastBuilt returns the key's latest finished build that needs no
// rebuild (store.BuiltStates: succeeded, already pinned, superseded);
// found is false when the key has none.
func (s *Scheduler) LastBuilt(ctx context.Context, image, environment string) (b store.Build, found bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastBuilt(ctx, image, environment)
}

func (s *Scheduler) lastBuilt(ctx context.Context, image, environment string) (store.Build, bool, error) {
	b, err := s.store.LastBuilt(ctx, image, environment)
	switch {
	case errors.Is(err, store.ErrNotFound):
		return store.Build{}, false, nil
	case err != nil:
		return store.Build{}, false, err
	}
	return b, true, nil
}

// SubmitNewHead is Submit for a branch-head request the reconcile ticker
// makes: unless its key already has a pending or running row of r.SHA, or
// its last built build (LastBuilt) is of r.SHA, in which case it returns
// that row with OutcomeKnown. The check and the submit hold the mutex
// together, so a build finishing in between cannot be missed.
func (s *Scheduler) SubmitNewHead(ctx context.Context, r Request) (store.Build, Outcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	known, found, err := s.knownHead(ctx, key{r.Image, r.Environment}, r.SHA)
	if err != nil || found {
		return known, OutcomeKnown, err
	}
	return s.submit(ctx, r)
}

// knownHead finds a pending or running row of k with sha, else k's last
// built build when it is of sha.
func (s *Scheduler) knownHead(ctx context.Context, k key, sha string) (store.Build, bool, error) {
	active, err := s.store.ListActive(ctx)
	if err != nil {
		return store.Build{}, false, err
	}
	for _, b := range active {
		if keyOf(b) == k && b.SHA == sha {
			return b, true, nil
		}
	}
	last, found, err := s.lastBuilt(ctx, k.image, k.environment)
	if err != nil || !found || last.SHA != sha {
		return store.Build{}, false, err
	}
	return last, true, nil
}

// headIDSHALength is how much of the SHA a branch-head request id keeps;
// headIDKeyLength how many hex digits of the key's hash follow it.
const (
	headIDSHALength = 12
	headIDKeyLength = 6
)

// HeadRequestID is the id of the branch-head request prefix (push,
// reconcile) makes for sha on the key (image, environment):
// "<prefix>-<first 12 of sha>-<first 6 hex of SHA-256(image NUL
// environment)>". One push can build several images, and ids are global,
// so the key's hash keeps them apart; a redelivery of the same push gets
// the same id, which Submit answers with the row it already made.
func HeadRequestID(prefix, image, environment, sha string) string {
	sum := sha256.Sum256([]byte(image + "\x00" + environment))
	return prefix + "-" + sha[:min(len(sha), headIDSHALength)] + "-" + hex.EncodeToString(sum[:])[:headIDKeyLength]
}
