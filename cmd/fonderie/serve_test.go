package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/sperano/fonderie/internal/builders/builderstest"
	"github.com/sperano/fonderie/internal/config"
	"github.com/sperano/fonderie/internal/kelos"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/server"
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
	// maxEventBytes bounds one line of the event stream the test reads.
	maxEventBytes = 1 << 20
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
	// The template's keys, sorted, are read as images: apiVersion first.
	want := `FONDERIE_CATALOG_FILE: catalogue: image "apiVersion": name must be [a-z0-9-], at most 20 characters, not starting or ending with -`
	if got := serveError(t, e); got != want {
		t.Fatalf("err = %q, want %q", got, want)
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

// cluster is a fake Kubernetes whose Task lists wait for release, are
// recorded by resourceVersion in lists, and whose creates get their
// creationTimestamp, as the API server sets it, and are told on created.
type cluster struct {
	fake    *dynamicfake.FakeDynamicClient
	release chan struct{}
	created chan string
	mu      sync.Mutex
	lists   []string
}

func newCluster() *cluster {
	c := &cluster{release: make(chan struct{}), created: make(chan string, 10)}
	c.fake = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{kelos.TaskResource: "TaskList"})
	c.fake.PrependReactor("list", kelos.Resource, func(a k8stesting.Action) (bool, runtime.Object, error) {
		if l, ok := a.(k8stesting.ListActionImpl); ok {
			c.mu.Lock()
			c.lists = append(c.lists, l.ListOptions.ResourceVersion)
			c.mu.Unlock()
		}
		<-c.release
		return false, nil, nil
	})
	c.fake.PrependReactor("create", kelos.Resource, func(a k8stesting.Action) (bool, runtime.Object, error) {
		if obj, ok := a.(k8stesting.CreateAction).GetObject().(metav1.Object); ok {
			obj.SetCreationTimestamp(metav1.Now())
			c.created <- obj.GetName()
		}
		return false, nil, nil
	})
	return c
}

// probeClient bounds a probe request the test makes.
var probeClient = &http.Client{Timeout: waitTimeout}

func readyz(t *testing.T, addr net.Addr) (int, string) {
	t.Helper()
	resp, err := probeClient.Get("http://" + addr.String() + "/readyz")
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

const (
	apiToken    = "serve-test-token"
	dispatchKey = "serve-test-key"
)

func writeSecret(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// assertAPIServes checks serve wired the API to its scheduler and to the
// two credential files: a signed submit is queued behind q1, which reads
// back running.
func assertAPIServes(t *testing.T, addr net.Addr) {
	t.Helper()
	body := `{"id": "api1", "image": "gordon", "environment": "hollingsworth", "ref": "main", "requestedBy": "test"}`
	mac := hmac.New(sha256.New, []byte(dispatchKey))
	mac.Write([]byte(body))
	post, _ := http.NewRequest(http.MethodPost, "http://"+addr.String()+"/api/v1/builds", strings.NewReader(body))
	post.Header.Set(server.SignatureHeader, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	if code, b := apiCall(t, post); code != http.StatusCreated || b.State != store.StateQueued {
		t.Fatalf("signed submit = %d %+v, want 201 queued", code, b)
	}
	get, _ := http.NewRequest(http.MethodGet, "http://"+addr.String()+"/api/v1/builds/q1", nil)
	get.Header.Set("Authorization", "Bearer "+apiToken)
	if code, b := apiCall(t, get); code != http.StatusOK || b.State != store.StateRunning {
		t.Fatalf("GET q1 = %d %+v, want 200 running", code, b)
	}
}

func apiCall(t *testing.T, req *http.Request) (int, struct{ State store.State }) {
	t.Helper()
	var b struct{ State store.State }
	resp, err := probeClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&b); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, b
}

func insertBuilds(t *testing.T, s *store.Store) {
	t.Helper()
	ctx := context.Background()
	started := time.Now().Add(-time.Minute)
	lost := store.Build{ID: "lost1", Image: "gordon", Environment: "hollingsworth", Kind: store.KindManual,
		Ref: "0123456789abcdef0123456789abcdef01234567", State: store.StateRunning, RequestedBy: "test",
		Source: store.SourceAPI, StartedAt: &started, TaskName: "img-gordon-lost1"}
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
	d := deps{kube: func() (dynamic.Interface, error) { return c.fake, nil }}
	e := serveEnv(dbURL)
	dir := t.TempDir()
	e[config.EnvAPITokenFile] = writeSecret(t, dir, "token", apiToken)
	e[config.EnvDispatchKeyFile] = writeSecret(t, dir, "key", dispatchKey)
	addr, stop := startServe(t, e, d)
	if code, body := readyz(t, addr); code != http.StatusServiceUnavailable || body != "starting\n" {
		t.Fatalf("readyz before Recover = %d %q", code, body)
	}
	close(c.release)
	select {
	case name := <-c.created:
		if name != "img-gordon-q1-622925f9" {
			t.Fatalf("created %s, want img-gordon-q1-622925f9", name)
		}
	case <-time.After(waitTimeout):
		t.Fatal("no Task created")
	}
	if code, body := readyz(t, addr); code != http.StatusOK || body != "ok\n" {
		t.Fatalf("readyz after Recover = %d %q", code, body)
	}
	assertAPIServes(t, addr)
	stderr := stop()
	// Without a GitHub App the reconcile is off, and says so.
	if !strings.Contains(stderr, `"msg":"branch-head reconcile is off: no GitHub App is configured"`) {
		t.Fatalf("serve without an App did not log the reconcile off: %s", stderr)
	}
	if !strings.Contains(stderr, `"msg":"builder probes are off: no BuildKit servers are configured"`) {
		t.Fatalf("serve without BuildKit servers did not log the probes off: %s", stderr)
	}
	assertBuild(t, s, "lost1", store.StateFailed, queue.ReasonTaskLost, "img-gordon-lost1")
	assertBuild(t, s, "q1", store.StateRunning, "", "img-gordon-q1-622925f9")
	// The observer's list (from resourceVersion 0) came before Recover's.
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.lists) < 2 || c.lists[0] != "0" || c.lists[1] != "" {
		t.Fatalf("list resourceVersions = %q, want the observer's \"0\" then Recover's \"\"", c.lists)
	}
}

// TestServeAppliesTheMaxRunningBuilds runs serve with a limit of one and
// two queued builds of different images: the tick that starts one leaves
// the other queued, which the default limit would have claimed with it.
func TestServeAppliesTheMaxRunningBuilds(t *testing.T) {
	s, dbURL := storetest.Open(t)
	ctx := context.Background()
	for _, img := range []string{"gordon", "vigie"} {
		b := store.Build{ID: img + "1", Image: img, Environment: "hollingsworth", Kind: store.KindManual,
			Ref: "main", State: store.StateQueued, RequestedBy: "test", Source: store.SourceAPI}
		if err := s.Insert(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	c := newCluster()
	close(c.release)
	e := serveEnv(dbURL)
	e[config.EnvMaxRunningBuilds] = "1"
	startServe(t, e, deps{kube: func() (dynamic.Interface, error) { return c.fake, nil }})
	var started string
	select {
	case started = <-c.created:
	case <-time.After(waitTimeout):
		t.Fatal("no Task created")
	}
	// Tick claims every row it starts before creating the first Task.
	other := map[string]string{"img-gordon-gordon1": "vigie1", "img-vigie-vigie1": "gordon1"}
	for prefix, id := range other {
		if strings.HasPrefix(started, prefix) {
			assertBuild(t, s, id, store.StateQueued, "", "")
			return
		}
	}
	t.Fatalf("created %s, want a Task of gordon1 or vigie1", started)
}

// TestServeProbesTheBuilders runs serve with a builder on a closed port:
// the stream's snapshots then GET /api/v1/builders show it unreachable,
// probed by the real client.
func TestServeProbesTheBuilders(t *testing.T) {
	_, dbURL := storetest.Open(t)
	c := newCluster()
	close(c.release)
	d := deps{kube: func() (dynamic.Interface, error) { return c.fake, nil }}
	e := serveEnv(dbURL)
	e[config.EnvAPITokenFile] = writeSecret(t, t.TempDir(), "token", apiToken)
	address := "tcp://" + closedPort(t)
	e[config.EnvBuildKitServers] = `{"linux/amd64": "` + address + `"}`
	e[config.EnvBuildKitCertDir] = builderstest.WriteClientCerts(t)
	addr, _ := startServe(t, e, d)
	waitForBuilderEvent(t, addr)
	req, _ := http.NewRequest(http.MethodGet, "http://"+addr.String()+"/api/v1/builders", nil)
	req.Header.Set("Authorization", "Bearer "+apiToken)
	resp, err := probeClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body struct {
		Builders []struct{ Platform, Address, State, Error string }
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || len(body.Builders) != 1 {
		t.Fatalf("GET builders = %d %+v, want 200 and one builder", resp.StatusCode, body)
	}
	b := body.Builders[0]
	if b.Platform != "linux/amd64" || b.Address != address || b.State != "unreachable" ||
		!strings.Contains(b.Error, "connection refused") {
		t.Fatalf("builder = %+v, want linux/amd64 %s unreachable on connection refused", b, address)
	}
}

// closedPort is a local host:port nothing listens on.
func closedPort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// waitForBuilderEvent reads the event stream until a snapshot shows a
// builder, which comes once the first probes end.
func waitForBuilderEvent(t *testing.T, addr net.Addr) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, "http://"+addr.String()+"/api/v1/events", nil)
	req.Header.Set("Authorization", "Bearer "+apiToken)
	resp, err := probeClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(nil, maxEventBytes)
	for lines.Scan() {
		data, ok := strings.CutPrefix(lines.Text(), "data: ")
		if !ok {
			continue
		}
		var snap struct{ Builders []json.RawMessage }
		if err := json.Unmarshal([]byte(data), &snap); err != nil {
			t.Fatal(err)
		}
		if len(snap.Builders) > 0 {
			return
		}
	}
	t.Fatalf("the stream ended without a builder: %v", lines.Err())
}

// startServe runs serve on e and d in the background and returns its
// address once it listens, and stop, which cancels serve, fails the test
// unless it exits with exitOK within waitTimeout, and returns its stderr.
// A serve that exits or does not listen within waitTimeout fails the
// test; the test's end stops serve on every path.
func startServe(t *testing.T, e env, d deps) (net.Addr, func() string) {
	t.Helper()
	listening := make(chan net.Addr, 1)
	d.listening = func(a net.Addr) { listening <- a }
	ctx, cancel := context.WithCancel(context.Background())
	var stderr bytes.Buffer
	var code int
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		code = run(ctx, []string{"serve"}, e.get, &stderr, d)
	}()
	stop := sync.OnceValue(func() string {
		cancel()
		select {
		case <-exited:
		case <-time.After(waitTimeout):
			t.Error("serve did not stop")
			return ""
		}
		if code != exitOK {
			t.Errorf("serve = %d: %s", code, stderr.String())
		}
		return stderr.String()
	})
	t.Cleanup(func() { stop() })
	select {
	case addr := <-listening:
		return addr, stop
	case <-exited:
		t.Fatalf("serve exited %d before listening: %s", code, stderr.String())
	case <-time.After(waitTimeout):
		t.Fatal("serve did not listen")
	}
	return nil, nil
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

// errHTTP and errSchedule stand for a listener and a scheduler failure.
var (
	errHTTP     = errors.New("listener closed")
	errSchedule = errors.New("observer failed")
)

func TestRunBothStopsHTTPWhenScheduleFails(t *testing.T) {
	err := runBoth(context.Background(),
		func(ctx context.Context) error { <-ctx.Done(); return nil },
		func(context.Context) error { return errSchedule })
	if !errors.Is(err, errSchedule) || err.Error() != errSchedule.Error() {
		t.Fatalf("runBoth = %v, want %v alone", err, errSchedule)
	}
}

func TestRunBothStopsScheduleWhenHTTPFails(t *testing.T) {
	err := runBoth(context.Background(),
		func(context.Context) error { return errHTTP },
		func(ctx context.Context) error { <-ctx.Done(); return nil })
	if !errors.Is(err, errHTTP) || err.Error() != errHTTP.Error() {
		t.Fatalf("runBoth = %v, want %v alone", err, errHTTP)
	}
}

func TestRunBothStopsHTTPAfterSchedule(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var scheduleEnded atomic.Bool
	httpSawScheduleEnded := make(chan bool, 1)
	scheduling := make(chan struct{})
	go func() { <-scheduling; cancel() }()
	err := runBoth(ctx,
		func(ctx context.Context) error {
			<-ctx.Done()
			httpSawScheduleEnded <- scheduleEnded.Load()
			return nil
		},
		func(ctx context.Context) error {
			close(scheduling)
			<-ctx.Done()
			scheduleEnded.Store(true)
			return nil
		})
	if err != nil {
		t.Fatalf("runBoth = %v", err)
	}
	if !<-httpSawScheduleEnded {
		t.Fatal("HTTP was stopped before schedule returned")
	}
}
