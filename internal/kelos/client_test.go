package kelos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/sperano/fonderie/internal/queue"
)

func newFake(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{TaskResource: "TaskList"}, objs...)
}

func newTestClient(t *testing.T, objs ...runtime.Object) (*Client, *dynamicfake.FakeDynamicClient) {
	t.Helper()
	fake := newFake(objs...)
	return New(fake, testNamespace, loadTestTemplate(t)), fake
}

// createdUID is the UID assignUIDs gives a created Task, as the API
// server would (the fake gives none).
const createdUID = "6f1c2a9e-0d4b-4e7a-8b3c-5a2d9e7f1b04"

// assignUIDs makes fake give every Task it creates createdUID.
func assignUIDs(fake *dynamicfake.FakeDynamicClient) {
	fake.PrependReactor("create", Resource, func(a k8stesting.Action) (bool, runtime.Object, error) {
		if obj, ok := a.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured); ok {
			obj.SetUID(createdUID)
		}
		return false, nil, nil
	})
}

// ownedTask is a Task of build id with phase, created by fonderie.
func ownedTask(name, id, phase string) *unstructured.Unstructured {
	t := endedTask(name, phase, "")
	t.SetLabels(map[string]string{LabelBuild: id, LabelImage: "puckdb", LabelAttempt: "1"})
	return t
}

func getTask(t *testing.T, fake *dynamicfake.FakeDynamicClient, name string) (*unstructured.Unstructured, error) {
	t.Helper()
	return fake.Resource(TaskResource).Namespace(testNamespace).Get(context.Background(), name, metav1.GetOptions{})
}

func TestStartCreatesTheRenderedTask(t *testing.T) {
	c, fake := newTestClient(t)
	task, err := c.Start(context.Background(), sampleBuild())
	if err != nil || task.Name != "img-puckdb-push-0123456789ab-26fb7bb1" {
		t.Fatalf("Start = %+v, %v", task, err)
	}
	got, err := getTask(t, fake, task.Name)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.MarshalIndent(got.Object, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(goldenFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(append(data, '\n'), want) {
		t.Fatalf("created Task differs from %s:\n%s", goldenFile, data)
	}
}

func TestStartReturnsTheCreatedTasksUID(t *testing.T) {
	c, fake := newTestClient(t)
	assignUIDs(fake)
	task, err := c.Start(context.Background(), sampleBuild())
	want := queue.Task{Name: "img-puckdb-push-0123456789ab-26fb7bb1", UID: createdUID}
	if err != nil || task != want {
		t.Fatalf("Start = %+v, %v, want %+v", task, err, want)
	}
}

func TestStartAdoptsTheSameBuildsTask(t *testing.T) {
	c, fake := newTestClient(t)
	assignUIDs(fake)
	ctx := context.Background()
	if _, err := c.Start(ctx, sampleBuild()); err != nil {
		t.Fatal(err)
	}
	task, err := c.Start(ctx, sampleBuild())
	want := queue.Task{Name: "img-puckdb-push-0123456789ab-26fb7bb1", UID: createdUID}
	if err != nil || task != want {
		t.Fatalf("second Start = %+v, %v, want %+v (the existing Task's UID) and no error", task, err, want)
	}
}

func TestStartRefusesAnotherBuildsTask(t *testing.T) {
	other := ownedTask("img-puckdb-push-0123456789ab-26fb7bb1", "other", "")
	c, _ := newTestClient(t, other)
	_, err := c.Start(context.Background(), sampleBuild())
	want := `task img-puckdb-push-0123456789ab-26fb7bb1 exists for build "other" attempt "1", not "push-0123456789ab" attempt "1"`
	if err == nil || err.Error() != want {
		t.Fatalf("err = %v, want %q", err, want)
	}
}

func TestStartRefusesTheSameBuildsTaskOfAnotherAttempt(t *testing.T) {
	retried := ownedTask("img-puckdb-push-0123456789ab-26fb7bb1", "push-0123456789ab", "")
	retried.SetLabels(map[string]string{LabelBuild: "push-0123456789ab", LabelAttempt: "2"})
	c, _ := newTestClient(t, retried)
	_, err := c.Start(context.Background(), sampleBuild())
	want := `task img-puckdb-push-0123456789ab-26fb7bb1 exists for build "push-0123456789ab" attempt "2", not "push-0123456789ab" attempt "1"`
	if err == nil || err.Error() != want {
		t.Fatalf("err = %v, want %q", err, want)
	}
}

// deadlines records whether each Task call's context had a deadline
// within apiCallTimeout.
type deadlines struct {
	dynamic.ResourceInterface
	calls map[string]bool
}

func (d *deadlines) record(ctx context.Context, verb string) {
	dl, ok := ctx.Deadline()
	d.calls[verb] = ok && time.Until(dl) <= apiCallTimeout
}

func (d *deadlines) Create(ctx context.Context, obj *unstructured.Unstructured, o metav1.CreateOptions, sub ...string) (*unstructured.Unstructured, error) {
	d.record(ctx, "create")
	return d.ResourceInterface.Create(ctx, obj, o, sub...)
}

func (d *deadlines) Get(ctx context.Context, name string, o metav1.GetOptions, sub ...string) (*unstructured.Unstructured, error) {
	d.record(ctx, "get")
	return d.ResourceInterface.Get(ctx, name, o, sub...)
}

func (d *deadlines) Delete(ctx context.Context, name string, o metav1.DeleteOptions, sub ...string) error {
	d.record(ctx, "delete")
	return d.ResourceInterface.Delete(ctx, name, o, sub...)
}

func (d *deadlines) List(ctx context.Context, o metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	d.record(ctx, "list")
	return d.ResourceInterface.List(ctx, o)
}

func TestEveryClientTaskCallIsBoundedByTheCallTimeout(t *testing.T) {
	c, _ := newTestClient(t)
	d := &deadlines{ResourceInterface: c.tasks, calls: map[string]bool{}}
	c.tasks = d
	ctx := context.Background()
	for range 2 { // the second Start adopts: a create, then a get
		if _, err := c.Start(ctx, sampleBuild()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.ListOwned(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(ctx, "img-puckdb-push-0123456789ab-26fb7bb1"); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"create": true, "get": true, "delete": true, "list": true}
	if !maps.Equal(d.calls, want) {
		t.Fatalf("calls with a bounded deadline = %v, want %v", d.calls, want)
	}
}

func TestObserverListIsBoundedByTheCallTimeout(t *testing.T) {
	c, _ := newTestClient(t)
	d := &deadlines{ResourceInterface: c.tasks, calls: map[string]bool{}}
	c.tasks = d
	if _, err := c.ownedListWatch().ListWithContext(context.Background(), metav1.ListOptions{}); err != nil {
		t.Fatal(err)
	}
	if want := map[string]bool{"list": true}; !maps.Equal(d.calls, want) {
		t.Fatalf("calls with a bounded deadline = %v, want %v", d.calls, want)
	}
}

func TestStartReturnsACreateError(t *testing.T) {
	c, fake := newTestClient(t)
	fake.PrependReactor("create", Resource, func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(TaskResource.GroupResource(), "x", errors.New("denied by policy"))
	})
	_, err := c.Start(context.Background(), sampleBuild())
	if !apierrors.IsForbidden(err) || !strings.HasPrefix(err.Error(), "create task img-puckdb-push-0123456789ab-26fb7bb1: ") {
		t.Fatalf("err = %v, want the Forbidden create error", err)
	}
}

func TestStartRefusesABuildWithNoValidName(t *testing.T) {
	c, fake := newTestClient(t)
	b := sampleBuild()
	b.Image = "a_b"
	if _, err := c.Start(context.Background(), b); err == nil || !strings.Contains(err.Error(), "is not a DNS label") {
		t.Fatalf("err = %v", err)
	}
	if n := len(fake.Actions()); n != 0 {
		t.Fatalf("%d API calls, want none", n)
	}
}

func TestStopDeletesInTheBackground(t *testing.T) {
	c, fake := newTestClient(t, ownedTask("t1", "b1", "Running"))
	if err := c.Stop(context.Background(), "t1"); err != nil {
		t.Fatal(err)
	}
	if _, err := getTask(t, fake, "t1"); !apierrors.IsNotFound(err) {
		t.Fatalf("Get after Stop: %v, want NotFound", err)
	}
	i := slices.IndexFunc(fake.Actions(), func(a k8stesting.Action) bool { return a.GetVerb() == "delete" })
	del, ok := fake.Actions()[i].(k8stesting.DeleteActionImpl)
	if !ok || del.DeleteOptions.PropagationPolicy == nil || *del.DeleteOptions.PropagationPolicy != metav1.DeletePropagationBackground {
		t.Fatalf("delete action %+v, want propagationPolicy Background", fake.Actions()[i])
	}
}

func TestStopOnAMissingTaskSucceeds(t *testing.T) {
	c, _ := newTestClient(t)
	if err := c.Stop(context.Background(), "gone"); err != nil {
		t.Fatalf("Stop = %v, want nil", err)
	}
	if c.stopped("gone") {
		t.Fatal("a Task Stop found missing is still marked stopping")
	}
}

func TestStopReturnsADeleteError(t *testing.T) {
	c, fake := newTestClient(t, ownedTask("t1", "b1", "Running"))
	fake.PrependReactor("delete", Resource, func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(errors.New("etcd down"))
	})
	err := c.Stop(context.Background(), "t1")
	if !apierrors.IsInternalError(err) || !strings.HasPrefix(err.Error(), "delete task t1: ") {
		t.Fatalf("err = %v", err)
	}
	if c.stopped("t1") {
		t.Fatal("a failed Stop left t1 marked stopping")
	}
}

func TestListOwnedIgnoresUnlabelledTasks(t *testing.T) {
	foreign := endedTask("gordon-task", "Running", "")
	foreign.SetLabels(map[string]string{"kelos.spe.quebec/profile": "image-build-runner"})
	emptyLabel := endedTask("empty", "Running", "")
	emptyLabel.SetLabels(map[string]string{LabelBuild: ""})
	t1 := ownedTask("t1", "b1", "Running")
	t1.SetUID("uid-t1")
	c, _ := newTestClient(t, t1, foreign, emptyLabel, ownedTask("t2", "b2", PhaseSucceeded))
	got, err := c.ListOwned(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(got, func(a, b queue.TaskRef) int { return strings.Compare(a.TaskName, b.TaskName) })
	want := []queue.TaskRef{{BuildID: "b1", TaskName: "t1", TaskUID: "uid-t1"}, {BuildID: "b2", TaskName: "t2"}}
	if !slices.Equal(got, want) {
		t.Fatalf("ListOwned = %v, want %v", got, want)
	}
}

func TestListOwnedSelectsTheBuildLabel(t *testing.T) {
	c, fake := newTestClient(t)
	if _, err := c.ListOwned(context.Background()); err != nil {
		t.Fatal(err)
	}
	list, ok := fake.Actions()[0].(k8stesting.ListActionImpl)
	if !ok || list.GetListRestrictions().Labels.String() != LabelBuild || list.GetNamespace() != testNamespace {
		t.Fatalf("action %+v, want a list of %s in %s", fake.Actions()[0], LabelBuild, testNamespace)
	}
}

func TestListOwnedReturnsAListError(t *testing.T) {
	c, fake := newTestClient(t)
	fake.PrependReactor("list", Resource, func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(TaskResource.GroupResource(), "", errors.New("no"))
	})
	if _, err := c.ListOwned(context.Background()); !apierrors.IsForbidden(err) {
		t.Fatalf("err = %v, want Forbidden", err)
	}
}
