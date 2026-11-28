package kelos

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"

	"github.com/sperano/fonderie/internal/queue"
)

// TaskGrace is how long past the template's activeDeadlineSeconds a Task
// may still run (the pod's own deadline, then Kelos reporting it) before
// the Observer fails its build with ReasonDeadline and deletes it.
const TaskGrace = 10 * time.Minute

// resyncPeriod replays every cached Task to the handlers, so a Completed
// that failed (a store error) or came before the build recorded its Task
// is tried again.
const resyncPeriod = time.Minute

// Completer is the part of queue.Scheduler the Observer reports to.
type Completer interface {
	Completed(ctx context.Context, buildID string, result queue.Result) error
}

// Clock gives the time the deadline check uses.
type Clock interface {
	Now() time.Time
}

// Observer watches the Tasks carrying LabelBuild (list, then watch from
// the list's resourceVersion, relisting as client-go's informer does) and
// reports each end to the scheduler: a Task that reached a terminal phase
// with its parsed result, one deleted before that and not by Stop as
// failed with ReasonTaskDeleted.
type Observer struct {
	client    *Client
	completer Completer
	clock     Clock
	log       *slog.Logger
	informer  cache.SharedIndexInformer
	// ctx is Run's, for the handlers' Completed calls.
	ctx context.Context
}

// NewObserver returns an observer of c's Tasks reporting to completer.
func (c *Client) NewObserver(completer Completer, clock Clock, log *slog.Logger) *Observer {
	inf := cache.NewSharedIndexInformer(cache.ToListWatcherWithWatchListSemantics(c.ownedListWatch(), c.dyn), &unstructured.Unstructured{}, resyncPeriod, cache.Indexers{})
	return &Observer{client: c, completer: completer, clock: clock, log: log, informer: inf}
}

// ownedListWatch lists and watches the Tasks carrying LabelBuild. Each list
// is bounded by apiCallTimeout; the watch is long-lived and is not.
func (c *Client) ownedListWatch() *cache.ListWatch {
	return &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			ctx, cancel := context.WithTimeout(ctx, apiCallTimeout)
			defer cancel()
			opts.LabelSelector = LabelBuild
			return c.tasks.List(ctx, opts)
		},
		WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			opts.LabelSelector = LabelBuild
			return c.tasks.Watch(ctx, opts)
		},
	}
}

// Run watches until ctx is done, then returns once the informer and its
// handlers have stopped, so no Completed call outlives it. ready, when not
// nil, is closed once the first list is in the cache.
func (o *Observer) Run(ctx context.Context, ready chan<- struct{}) error {
	o.ctx = ctx
	_, err := o.informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { o.changed(obj) },
		UpdateFunc: func(_, obj any) { o.changed(obj) },
		DeleteFunc: o.deleted,
	})
	if err != nil {
		return err
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		o.informer.RunWithContext(ctx)
	}()
	defer func() { <-stopped }()
	if !cache.WaitForCacheSync(ctx.Done(), o.informer.HasSynced) {
		return ctx.Err()
	}
	if ready != nil {
		close(ready)
	}
	<-ctx.Done()
	return nil
}

func (o *Observer) changed(obj any) {
	t, ok := obj.(*unstructured.Unstructured)
	if !ok || !Terminal(t) {
		return
	}
	if id, ok := buildID(t); ok {
		o.complete(o.ctx, id, ParseResult(t))
	}
}

func (o *Observer) deleted(obj any) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	t, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	id, owned := buildID(t)
	stopped := o.client.stopped(t.GetName())
	switch {
	case !owned:
	case Terminal(t):
		// Its end, if the update was missed (a no-op once reported).
		o.complete(o.ctx, id, ParseResult(t))
	case !stopped:
		o.complete(o.ctx, id, queue.Result{Status: queue.StatusFailed, TaskName: t.GetName(), Reason: ReasonTaskDeleted})
	}
}

// complete reports result; a build no longer running that Task (already
// reported, cancelled, retried) is not an error.
func (o *Observer) complete(ctx context.Context, id string, result queue.Result) {
	err := o.completer.Completed(ctx, id, result)
	if err != nil && !errors.Is(err, queue.ErrNotRunning) {
		o.log.Error("recording a task's end failed", "build", id, "task", result.TaskName, "err", err)
	}
}

// CheckDeadlines fails, with ReasonDeadline, the build of every Task not
// ended past its creation plus the template's deadline plus TaskGrace,
// then deletes the Task. Errors are returned joined.
func (o *Observer) CheckDeadlines(ctx context.Context) error {
	limit := o.client.template.Deadline + TaskGrace
	now := o.clock.Now()
	var errs []error
	for _, obj := range o.informer.GetStore().List() {
		t, ok := obj.(*unstructured.Unstructured)
		if !ok || Terminal(t) || now.Sub(t.GetCreationTimestamp().Time) <= limit {
			continue
		}
		id, owned := buildID(t)
		if !owned {
			continue
		}
		err := o.completer.Completed(ctx, id, queue.Result{Status: queue.StatusFailed, TaskName: t.GetName(), Reason: ReasonDeadline})
		if err != nil && !errors.Is(err, queue.ErrNotRunning) {
			errs = append(errs, fmt.Errorf("build %s: %w", id, err))
			continue
		}
		if err := o.client.Stop(ctx, t.GetName()); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
