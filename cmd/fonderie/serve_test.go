package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/sperano/fonderie/internal/config"
	"github.com/sperano/fonderie/internal/kelos"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/store"
	"github.com/sperano/fonderie/internal/store/storetest"
)

const (
	catalogFile  = "../../internal/catalog/testdata/catalog.json"
	templateFile = "../../internal/kelos/testdata/task-template.json"
	// testTick keeps the serve test's ticks quick.
	testTick = "10ms"
	// waitTimeout bounds a wait for something the test caused.
	waitTimeout = 10 * time.Second
)

var errNoKube = errors.New("no cluster in this test")

func noKube() (dynamic.Interface, error) { return nil, errNoKube }

// serveEnv is a valid serve environment on dbURL.
func serveEnv(dbURL string) env {
	return env{
		config.EnvDatabaseURL:      dbURL,
		config.EnvListen:           "127.0.0.1:0",
		config.EnvCatalogFile:      catalogFile,
		config.EnvTaskTemplateFile: templateFile,
		config.EnvTickInterval:     testTick,
	}
}

func serveError(t *testing.T, e env) string {
	t.Helper()
	code, out := runWith([]string{"serve"}, e)
	msg, errText := loggedError(t, out)
	if code != exitFailure || msg != "serve failed" {
		t.Fatalf("serve = %d %q, want %d serve failed", code, msg, exitFailure)
	}
	return errText
}

func TestServeRefusesAnInvalidCatalog(t *testing.T) {
	e := serveEnv("postgres://unused")
	e[config.EnvCatalogFile] = templateFile
	if got := serveError(t, e); !strings.HasPrefix(got, "FONDERIE_CATALOG_FILE: ") {
		t.Fatalf("err = %q, want a catalogue error", got)
	}
}

func TestServeRefusesAnInvalidTemplate(t *testing.T) {
	bad := filepath.Join(t.TempDir(), "task.json")
	if err := os.WriteFile(bad, []byte(`{"apiVersion": "v1", "kind": "Pod"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	e := serveEnv("postgres://unused")
	e[config.EnvTaskTemplateFile] = bad
	want := "FONDERIE_TASK_TEMPLATE_FILE: invalid task template: it renders a v1 Pod, not a kelos.dev/v1alpha2 Task"
	if got := serveError(t, e); got != want {
		t.Fatalf("err = %q, want %q", got, want)
	}
}

func TestServeRefusesWithoutAKubernetesClient(t *testing.T) {
	_, dbURL := storetest.Open(t)
	want := "kubernetes client: " + errNoKube.Error()
	if got := serveError(t, serveEnv(dbURL)); got != want {
		t.Fatalf("err = %q, want %q", got, want)
	}
}

// cluster is a fake Kubernetes whose Task lists wait for release and
// whose creates are told on created.
type cluster struct {
	fake    *dynamicfake.FakeDynamicClient
	release chan struct{}
	created chan string
}

func newCluster() *cluster {
	c := &cluster{release: make(chan struct{}), created: make(chan string, 10)}
	c.fake = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{kelos.TaskResource: "TaskList"})
	c.fake.PrependReactor("list", kelos.Resource, func(k8stesting.Action) (bool, runtime.Object, error) {
		<-c.release
		return false, nil, nil
	})
	c.fake.PrependReactor("create", kelos.Resource, func(a k8stesting.Action) (bool, runtime.Object, error) {
		if obj, ok := a.(k8stesting.CreateAction).GetObject().(interface{ GetName() string }); ok {
			c.created <- obj.GetName()
		}
		return false, nil, nil
	})
	return c
}

func readyz(t *testing.T, addr net.Addr) (int, string) {
	t.Helper()
	resp, err := http.Get("http://" + addr.String() + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

func insertBuilds(t *testing.T, s *store.Store) {
	t.Helper()
	ctx := context.Background()
	started := time.Now().Add(-time.Minute)
	lost := store.Build{ID: "lost1", Image: "gordon", Environment: "hollingsworth", Kind: store.KindManual,
		Ref: "0123456789abcdef0123456789abcdef01234567", State: store.StateRunning, RequestedBy: "test",
		Source: store.SourceAPI, StartedAt: &started, TaskName: "image-build-gordon-lost1"}
	queued := lost
	queued.ID, queued.State, queued.StartedAt, queued.TaskName = "q1", store.StateQueued, nil, ""
	for _, b := range []store.Build{lost, queued} {
		if err := s.Insert(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
}

// TestServeRecoversThenStartsBuilds runs serve on a fake cluster: readyz
// says starting until Recover ran, the running build without a Task is
// failed as lost, and the next build of its key gets its Task.
func TestServeRecoversThenStartsBuilds(t *testing.T) {
	s, dbURL := storetest.Open(t)
	insertBuilds(t, s)
	c := newCluster()
	listening := make(chan net.Addr, 1)
	d := deps{kube: func() (dynamic.Interface, error) { return c.fake, nil },
		listening: func(a net.Addr) { listening <- a }}
	ctx, cancel := context.WithCancel(context.Background())
	var stderr bytes.Buffer
	exited := make(chan int, 1)
	go func() { exited <- run(ctx, []string{"serve"}, serveEnv(dbURL).get, &stderr, d) }()
	addr := <-listening
	if code, body := readyz(t, addr); code != http.StatusServiceUnavailable || body != "starting\n" {
		t.Fatalf("readyz before Recover = %d %q", code, body)
	}
	close(c.release)
	select {
	case name := <-c.created:
		if name != "image-build-gordon-q1" {
			t.Fatalf("created %s, want image-build-gordon-q1", name)
		}
	case <-time.After(waitTimeout):
		t.Fatal("no Task created")
	}
	if code, body := readyz(t, addr); code != http.StatusOK || body != "ok\n" {
		t.Fatalf("readyz after Recover = %d %q", code, body)
	}
	cancel()
	if code := <-exited; code != exitOK {
		t.Fatalf("serve = %d: %s", code, stderr.String())
	}
	assertBuild(t, s, "lost1", store.StateFailed, queue.ReasonTaskLost, "image-build-gordon-lost1")
	assertBuild(t, s, "q1", store.StateRunning, "", "image-build-gordon-q1")
}

func assertBuild(t *testing.T, s *store.Store, id string, state store.State, reason, task string) {
	t.Helper()
	b, err := s.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if b.State != state || b.Reason != reason || b.TaskName != task {
		t.Fatalf("%s = %s %q task %q, want %s %q task %q", id, b.State, b.Reason, b.TaskName, state, reason, task)
	}
}
