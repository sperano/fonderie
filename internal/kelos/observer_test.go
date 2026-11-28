package kelos

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/queue/queuetest"
)

// waitTimeout bounds a wait for an event the test caused.
const waitTimeout = 10 * time.Second

var epoch = time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

type completion struct {
	id     string
	result queue.Result
}

// completer records every Completed call; err, read before the call is
// recorded, answers it.
type completer struct {
	mu   sync.Mutex
	err  error
	seen chan completion
	// block, when not nil, holds every Completed call until it is closed.
	block chan struct{}
}

func newCompleter() *completer { return &completer{seen: make(chan completion, 100)} }

func (c *completer) Completed(_ context.Context, id string, r queue.Result) error {
	c.mu.Lock()
	err, block := c.err, c.block
	c.mu.Unlock()
	c.seen <- completion{id, r}
	if block != nil {
		<-block
	}
	return err
}

func (c *completer) setErr(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.err = err
}

func (c *completer) next(t *testing.T) completion {
	t.Helper()
	select {
	case got := <-c.seen:
		return got
	case <-time.After(waitTimeout):
		t.Fatal("no Completed call")
		return completion{}
	}
}

type observed struct {
	client *Client
	fake   *dynamicfake.FakeDynamicClient
	obs    *Observer
	done   *completer
	clock  *queuetest.Clock
	logs   chan string
}

// observe runs an Observer over objs until the test ends.
func observe(t *testing.T, objs ...runtime.Object) *observed {
	t.Helper()
	c, fake := newTestClient(t, objs...)
	done := newCompleter()
	clock := queuetest.NewClock(epoch)
	logs := make(chan string, 100)
	log := slog.New(slog.NewTextHandler(lineWriter(logs), nil))
	o := c.NewObserver(done, clock, log)
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	ran := make(chan error, 1)
	go func() { ran <- o.Run(ctx, ready) }()
	t.Cleanup(func() {
		cancel()
		if err := <-ran; err != nil {
			t.Errorf("Run = %v", err)
		}
	})
	select {
	case <-ready:
	case <-time.After(waitTimeout):
		t.Fatal("the observer never synced")
	}
	return &observed{client: c, fake: fake, obs: o, done: done, clock: clock, logs: logs}
}

// lineWriter sends each log record to its channel.
type lineWriter chan string

func (w lineWriter) Write(p []byte) (int, error) {
	w <- string(p)
	return len(p), nil
}

func (o *observed) tasks() interface {
	Create(context.Context, *unstructured.Unstructured, metav1.CreateOptions, ...string) (*unstructured.Unstructured, error)
	Update(context.Context, *unstructured.Unstructured, metav1.UpdateOptions, ...string) (*unstructured.Unstructured, error)
	Delete(context.Context, string, metav1.DeleteOptions, ...string) error
} {
	return o.fake.Resource(TaskResource).Namespace(testNamespace)
}

// finish moves Task name of build id to phase with result.
func (o *observed) finish(t *testing.T, name, id, phase, result string) {
	t.Helper()
	task := ownedTask(name, id, phase)
	if result != "" {
		task.Object["status"].(map[string]any)["results"] = map[string]any{resultKey: result}
	}
	if _, err := o.tasks().Update(context.Background(), task, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func (o *observed) create(t *testing.T, task *unstructured.Unstructured) {
	t.Helper()
	if _, err := o.tasks().Create(context.Background(), task, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func (o *observed) delete(t *testing.T, name string) {
	t.Helper()
	if err := o.tasks().Delete(context.Background(), name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
}

func assertCompletion(t *testing.T, got completion, id string, status queue.Status, task, reason string) {
	t.Helper()
	if got.id != id || got.result.Status != status || got.result.TaskName != task || got.result.Reason != reason {
		t.Fatalf("Completed(%s, %+v), want %s %s task %s reason %q", got.id, got.result, id, status, task, reason)
	}
}

func TestObserverReportsASucceededTask(t *testing.T) {
	o := observe(t, ownedTask("t1", "b1", "Running"))
	o.finish(t, "t1", "b1", PhaseSucceeded, succeededResult)
	got := o.done.next(t)
	assertCompletion(t, got, "b1", queue.StatusSucceeded, "t1", "pinned")
	if string(got.result.Detail) != succeededResult {
		t.Fatalf("Detail = %s, want the runner's result", got.result.Detail)
	}
}

func TestObserverReportsAFailedTask(t *testing.T) {
	o := observe(t, ownedTask("t1", "b1", "Running"))
	raw := `{"status":"failed","step":"source","error":"clone timed out","log":"..."}`
	o.finish(t, "t1", "b1", PhaseFailed, raw)
	got := o.done.next(t)
	assertCompletion(t, got, "b1", queue.StatusFailed, "t1", "source: clone timed out")
	if string(got.result.Detail) != raw {
		t.Fatalf("Detail = %s", got.result.Detail)
	}
}

func TestObserverReportsAResultlessTaskAsFailed(t *testing.T) {
	o := observe(t, ownedTask("t1", "b1", "Running"))
	o.finish(t, "t1", "b1", PhaseFailed, "")
	got := o.done.next(t)
	assertCompletion(t, got, "b1", queue.StatusFailed, "t1", ReasonNoResult)
	if got.result.Detail != nil {
		t.Fatalf("Detail = %s, want none", got.result.Detail)
	}
}

func TestObserverReportsATaskThatEndedBeforeItStarted(t *testing.T) {
	ended := ownedTask("t1", "b1", PhaseSucceeded)
	ended.Object["status"].(map[string]any)["results"] = map[string]any{resultKey: `{"status":"deferred","reason":"wait"}`}
	o := observe(t, ended)
	assertCompletion(t, o.done.next(t), "b1", queue.StatusDeferred, "t1", "wait")
}

func TestObserverReportsARunningTaskDeletedByOthers(t *testing.T) {
	o := observe(t, ownedTask("t1", "b1", "Running"))
	o.delete(t, "t1")
	assertCompletion(t, o.done.next(t), "b1", queue.StatusFailed, "t1", ReasonTaskDeleted)
}

func TestObserverIgnoresATaskStopDeleted(t *testing.T) {
	o := observe(t, ownedTask("t1", "b1", "Running"), ownedTask("t2", "b2", "Running"))
	if err := o.client.Stop(context.Background(), "t1"); err != nil {
		t.Fatal(err)
	}
	// Events come in order: t2's report shows t1's deletion was handled
	// and not reported.
	o.delete(t, "t2")
	assertCompletion(t, o.done.next(t), "b2", queue.StatusFailed, "t2", ReasonTaskDeleted)
	if o.client.stopped("t1") {
		t.Fatal("t1 is still marked stopping after its deletion was seen")
	}
}

func TestObserverIgnoresTasksWithoutTheLabel(t *testing.T) {
	o := observe(t, ownedTask("t2", "b2", "Running"))
	o.create(t, endedTask("foreign", PhaseFailed, ""))
	o.finish(t, "t2", "b2", PhaseFailed, "")
	assertCompletion(t, o.done.next(t), "b2", queue.StatusFailed, "t2", ReasonNoResult)
}

func TestObserverIgnoresRunningUpdates(t *testing.T) {
	o := observe(t, ownedTask("t1", "b1", "Pending"), ownedTask("t2", "b2", "Running"))
	o.finish(t, "t1", "b1", "Running", "")
	o.finish(t, "t2", "b2", PhaseFailed, "")
	assertCompletion(t, o.done.next(t), "b2", queue.StatusFailed, "t2", ReasonNoResult)
}

func TestObserverLogsAFailedReportButNotANotRunning(t *testing.T) {
	o := observe(t, ownedTask("t1", "b1", "Running"), ownedTask("t2", "b2", "Running"))
	o.done.setErr(queue.ErrNotRunning)
	o.finish(t, "t1", "b1", PhaseFailed, "")
	o.done.next(t)
	// b1's answer was read before its call was recorded.
	o.done.setErr(errors.New("store down"))
	o.finish(t, "t2", "b2", PhaseFailed, "")
	o.done.next(t)
	// Handlers run in order: a log of b1 would come before b2's.
	select {
	case line := <-o.logs:
		if !strings.Contains(line, "build=b2") || !strings.Contains(line, "err=\"store down\"") {
			t.Fatalf("log = %q, want b2's store error", line)
		}
	case <-time.After(waitTimeout):
		t.Fatal("no log of b2's failed report")
	}
}

// TestObserverRunWaitsForItsHandlers runs in a synctest bubble:
// synctest.Wait lets Run return, were it not waiting for its handler.
func TestObserverRunWaitsForItsHandlers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, fake := newTestClient(t, ownedTask("t1", "b1", "Running"))
		release := make(chan struct{})
		inCompleted := make(chan struct{})
		var handled atomic.Bool
		o := c.NewObserver(completerFunc(func(context.Context, string, queue.Result) error {
			close(inCompleted)
			<-release
			handled.Store(true)
			return nil
		}), queuetest.NewClock(epoch), slog.New(slog.DiscardHandler))
		ctx, cancel := context.WithCancel(context.Background())
		ready := make(chan struct{})
		ran := make(chan error, 1)
		go func() { ran <- o.Run(ctx, ready) }()
		<-ready
		task := ownedTask("t1", "b1", PhaseFailed)
		if _, err := fake.Resource(TaskResource).Namespace(testNamespace).Update(ctx, task, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		<-inCompleted
		cancel()
		synctest.Wait()
		select {
		case <-ran:
			t.Error("Run returned while its handler was in Completed")
			close(release) // lets the informer's goroutines end
			synctest.Wait()
			return
		default:
		}
		close(release)
		if err := <-ran; err != nil {
			t.Fatalf("Run = %v", err)
		}
		if !handled.Load() {
			t.Fatal("Run returned before its handler finished")
		}
	})
}

type completerFunc func(context.Context, string, queue.Result) error

func (f completerFunc) Completed(ctx context.Context, id string, r queue.Result) error {
	return f(ctx, id, r)
}

func createdAt(task *unstructured.Unstructured, at time.Time) *unstructured.Unstructured {
	task.SetCreationTimestamp(metav1.NewTime(at))
	return task
}

func TestCheckDeadlinesFailsAndDeletesAnOverdueTask(t *testing.T) {
	limit := templateDeadline + TaskGrace
	overdue := createdAt(ownedTask("old", "b1", "Running"), epoch.Add(-limit-time.Second))
	onTime := createdAt(ownedTask("young", "b2", "Running"), epoch.Add(-limit))
	ended := createdAt(ownedTask("ended", "b3", PhaseFailed), epoch.Add(-2*limit))
	o := observe(t, overdue, onTime, ended)
	assertCompletion(t, o.done.next(t), "b3", queue.StatusFailed, "ended", ReasonNoResult)
	if err := o.obs.CheckDeadlines(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertCompletion(t, o.done.next(t), "b1", queue.StatusFailed, "old", ReasonDeadline)
	if _, err := getTask(t, o.fake, "old"); !apierrors.IsNotFound(err) {
		t.Fatalf("Get old = %v, want NotFound", err)
	}
	for _, name := range []string{"young", "ended"} {
		if _, err := getTask(t, o.fake, name); err != nil {
			t.Fatalf("Get %s = %v, want it kept", name, err)
		}
	}
}

func TestCheckDeadlinesKeepsTheTaskWhenTheReportFails(t *testing.T) {
	overdue := createdAt(ownedTask("old", "b1", "Running"), epoch.Add(-templateDeadline-TaskGrace-time.Second))
	o := observe(t, overdue)
	o.done.setErr(errors.New("store down"))
	err := o.obs.CheckDeadlines(context.Background())
	if err == nil || err.Error() != "build b1: store down" {
		t.Fatalf("CheckDeadlines = %v", err)
	}
	if _, err := getTask(t, o.fake, "old"); err != nil {
		t.Fatalf("Get old = %v, want it kept for the next check", err)
	}
}

func TestCheckDeadlinesStopsATaskWhoseBuildEndedAlready(t *testing.T) {
	overdue := createdAt(ownedTask("old", "b1", "Running"), epoch.Add(-templateDeadline-TaskGrace-time.Second))
	o := observe(t, overdue)
	o.done.setErr(queue.ErrNotRunning)
	if err := o.obs.CheckDeadlines(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := getTask(t, o.fake, "old"); !apierrors.IsNotFound(err) {
		t.Fatalf("Get old = %v, want NotFound", err)
	}
}
