package kelos

import (
	"context"
	"fmt"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
)

// apiCallTimeout bounds each Kubernetes call the Client makes, so a stalled
// API server cannot hold the tick loop: the in-cluster client sets none.
const apiCallTimeout = 30 * time.Second

// TaskResource is the Task collection.
var TaskResource = schema.GroupVersionResource{Group: Group, Version: Version, Resource: Resource}

// Client creates, deletes and lists the build Tasks in one namespace: the
// scheduler's queue.Runner. Its Observer watches the same Tasks.
type Client struct {
	// dyn is kept for the informer: it tells whether the client supports
	// watch-list semantics (the fake does not).
	dyn       dynamic.Interface
	tasks     dynamic.ResourceInterface
	namespace string
	template  *Template
	// stopping holds the Tasks Stop is deleting, so the Observer does not
	// report their deletion as a failure.
	mu       sync.Mutex
	stopping map[string]bool
}

// New returns a client for the Tasks of namespace, rendered from tmpl.
func New(dyn dynamic.Interface, namespace string, tmpl *Template) *Client {
	return &Client{dyn: dyn, tasks: dyn.Resource(TaskResource).Namespace(namespace), namespace: namespace,
		template: tmpl, stopping: map[string]bool{}}
}

// Start creates b's Task and returns its name and UID. A Task of that name already
// there for the same build and attempt (an earlier Start whose answer was
// lost) is success; one of another build is an error.
func (c *Client) Start(ctx context.Context, b store.Build) (queue.Task, error) {
	obj, err := c.template.Render(b)
	if err != nil {
		return queue.Task{}, err
	}
	callCtx, cancel := context.WithTimeout(ctx, apiCallTimeout)
	defer cancel()
	created, err := c.tasks.Create(callCtx, obj, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return c.adopt(ctx, obj)
	}
	if err != nil {
		return queue.Task{}, fmt.Errorf("create task %s: %w", obj.GetName(), err)
	}
	return queue.Task{Name: obj.GetName(), UID: string(created.GetUID())}, nil
}

// adopt checks that the existing Task named like want is want's build and
// attempt.
func (c *Client) adopt(ctx context.Context, want *unstructured.Unstructured) (queue.Task, error) {
	name := want.GetName()
	ctx, cancel := context.WithTimeout(ctx, apiCallTimeout)
	defer cancel()
	got, err := c.tasks.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return queue.Task{}, fmt.Errorf("task %s exists, reading it: %w", name, err)
	}
	wl, gl := want.GetLabels(), got.GetLabels()
	if gl[LabelBuild] != wl[LabelBuild] || gl[LabelAttempt] != wl[LabelAttempt] {
		return queue.Task{}, fmt.Errorf("task %s exists for build %q attempt %q, not %q attempt %q",
			name, gl[LabelBuild], gl[LabelAttempt], wl[LabelBuild], wl[LabelAttempt])
	}
	return queue.Task{Name: name, UID: string(got.GetUID())}, nil
}

// Stop deletes the Task with its Job and pods (propagationPolicy
// Background); a Task already gone is success.
func (c *Client) Stop(ctx context.Context, taskName string) error {
	c.setStopping(taskName, true)
	policy := metav1.DeletePropagationBackground
	ctx, cancel := context.WithTimeout(ctx, apiCallTimeout)
	defer cancel()
	err := c.tasks.Delete(ctx, taskName, metav1.DeleteOptions{PropagationPolicy: &policy})
	switch {
	case apierrors.IsNotFound(err):
		// No deletion to watch for.
		c.setStopping(taskName, false)
		return nil
	case err != nil:
		c.setStopping(taskName, false)
		return fmt.Errorf("delete task %s: %w", taskName, err)
	}
	return nil
}

func (c *Client) setStopping(name string, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if on {
		c.stopping[name] = true
	} else {
		delete(c.stopping, name)
	}
}

// stopped reports, and forgets, a Task Stop deleted.
func (c *Client) stopped(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	ok := c.stopping[name]
	delete(c.stopping, name)
	return ok
}

// ListOwned lists the Tasks carrying LabelBuild, for Scheduler.Recover.
func (c *Client) ListOwned(ctx context.Context) ([]queue.TaskRef, error) {
	ctx, cancel := context.WithTimeout(ctx, apiCallTimeout)
	defer cancel()
	list, err := c.tasks.List(ctx, metav1.ListOptions{LabelSelector: LabelBuild})
	if err != nil {
		return nil, fmt.Errorf("list tasks: %w", err)
	}
	var refs []queue.TaskRef
	for _, t := range list.Items {
		if id, ok := buildID(&t); ok {
			refs = append(refs, queue.TaskRef{BuildID: id, TaskName: t.GetName(), TaskUID: string(t.GetUID())})
		}
	}
	return refs, nil
}

// buildID is the Task's LabelBuild, false without one.
func buildID(t *unstructured.Unstructured) (string, bool) {
	id := t.GetLabels()[LabelBuild]
	return id, id != ""
}
