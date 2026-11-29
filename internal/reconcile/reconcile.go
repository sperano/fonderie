// Package reconcile is fonderie's reconcile ticker: at start and every
// FONDERIE_RECONCILE_INTERVAL it reads the head of every onPush branch of
// every coalescing image through GitHub and queues it as a branch-head
// build unless the key already has it pending, running, last built or
// cancelled, or has a pending build of the branch (queue.SubmitNewHead).
// It catches what a lost push delivery missed, and the head that moved
// while a build ran. It does not apply onPush.filePatterns: every new head
// is built.
package reconcile

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
)

const (
	// IDPrefix starts the request id of a reconcile request.
	IDPrefix = "reconcile"
	// RequestedBy is the requester of every reconcile request.
	RequestedBy = "fonderie:reconcile"
)

// Heads reads a branch's head SHA: *github.Heads.
type Heads interface {
	BranchHead(ctx context.Context, repository, branch string) (string, error)
}

// Scheduler queues a head unless its key knows it: *queue.Scheduler.
type Scheduler interface {
	SubmitNewHead(ctx context.Context, r queue.Request) (store.Build, queue.Outcome, error)
}

// Images lists the catalogue: *catalog.Catalog.
type Images interface {
	Images() []catalog.Image
}

// Reconciler queues the branch heads the queues lack.
type Reconciler struct {
	Heads   Heads
	Queue   Scheduler
	Catalog Images
	Log     *slog.Logger
}

// Run reconciles once at once, then at every tick until ctx is done.
// Errors are logged; the next tick tries again.
func (r *Reconciler) Run(ctx context.Context, tick <-chan time.Time) {
	for {
		if err := r.Once(ctx); err != nil && ctx.Err() == nil {
			r.Log.Error("reconciling the branch heads failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick:
		}
	}
}

// Once reconciles every onPush branch of every image with onPush.coalesce,
// in the catalogue's order. One branch's error does not stop the others;
// they are returned joined.
func (r *Reconciler) Once(ctx context.Context) error {
	var errs []error
	for _, img := range r.Catalog.Images() {
		if img.OnPush == nil || !img.OnPush.Coalesce {
			continue
		}
		for _, branch := range img.OnPush.Branches {
			if err := r.branch(ctx, img, branch); err != nil {
				errs = append(errs, fmt.Errorf("%s %s: %w", img.Name, branch, err))
			}
		}
	}
	return errors.Join(errs...)
}

func (r *Reconciler) branch(ctx context.Context, img catalog.Image, branch string) error {
	sha, err := r.Heads.BranchHead(ctx, img.Repository, branch)
	if err != nil {
		return err
	}
	b, outcome, err := r.Queue.SubmitNewHead(ctx, queue.Request{
		ID:    queue.HeadRequestID(IDPrefix, img.Name, img.Environment, sha),
		Image: img.Name, Environment: img.Environment, Kind: store.KindBranchHead,
		Branch: branch, SHA: sha, RequestedBy: RequestedBy, Source: store.SourceReconcile,
	})
	if err != nil {
		return err
	}
	if outcome == queue.OutcomeCreated || outcome == queue.OutcomeMerged {
		r.Log.Info("queued a branch head", "image", img.Name, "branch", branch, "sha", sha,
			"build", b.ID, "outcome", string(outcome))
	}
	return nil
}
