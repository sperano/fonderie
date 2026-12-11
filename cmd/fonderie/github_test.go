package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/client-go/dynamic"

	"github.com/sperano/fonderie/internal/config"
	"github.com/sperano/fonderie/internal/github"
	"github.com/sperano/fonderie/internal/signature"
	"github.com/sperano/fonderie/internal/store"
	"github.com/sperano/fonderie/internal/store/storetest"
)

const (
	// testKeyBits is the test App key's size: GitHub's App keys are 2048
	// bits.
	testKeyBits   = 2048
	webhookSecret = "serve-test-webhook"
	puckdbHead    = "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	vigieHead     = "b1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	gordonPush    = "c1b2c3d4e5f60718293a4b5c6d7e8f9012345678"
	// The ids reconcile and the push get, worked out by hand:
	// <prefix>-<12 of the SHA>-<6 hex of SHA-256("<image>\0hollingsworth")>.
	puckdbReconcileID = "reconcile-a1b2c3d4e5f6-b4ee78"
	vigieReconcileID  = "reconcile-b1b2c3d4e5f6-635609"
	gordonPushID      = "push-c1b2c3d4e5f6-b486f0"
)

func TestServeRefusesAHalfSetGitHubApp(t *testing.T) {
	e := serveEnv("postgres://unused")
	e[config.EnvGitHubAppID] = "12"
	want := "FONDERIE_GITHUB_APP_ID set without FONDERIE_GITHUB_APP_INSTALLATION_ID, " +
		"FONDERIE_GITHUB_APP_PRIVATE_KEY_FILE: set them together or not at all"
	if got := serveError(t, e); got != want {
		t.Fatalf("err = %q, want %q", got, want)
	}
}

func TestServeRefusesAGitHubAppKeyThatIsNotPEM(t *testing.T) {
	e := serveEnv("postgres://unused")
	key := writeSecret(t, t.TempDir(), "app.pem", "s3cret")
	e[config.EnvGitHubAppID], e[config.EnvGitHubAppInstallationID] = "12", "34"
	e[config.EnvGitHubAppPrivateKeyFile] = key
	if got, want := serveError(t, e), "github app: "+key+": not PEM"; got != want {
		t.Fatalf("err = %q, want %q", got, want)
	}
}

// vigieChecksPath is the check runs of vigie's head, which the fake
// answers with "check" passed and "web" still running.
const vigieChecksPath = "/repos/sperano/vigie/commits/" + vigieHead + "/check-runs"

// vigieWaitReason is the reason vigie's reconciled build waits with on
// those check runs.
const vigieWaitReason = "unfinished required checks: web"

// fakeGitHub mints installation tokens, answers the branch heads of
// puckdb and vigie and vigie's head check runs, recording what it was
// asked.
type fakeGitHub struct {
	mu   sync.Mutex
	asks []string
}

func (g *fakeGitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	g.asks = append(g.asks, r.Method+" "+r.URL.Path+" "+r.Header.Get("Authorization"))
	g.mu.Unlock()
	heads := map[string]string{
		"/repos/sperano/puckdb/branches/main": puckdbHead, "/repos/sperano/vigie/branches/main": vigieHead,
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/app/installations/34/access_tokens":
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"token": "ghs_serve", "expires_at": time.Now().Add(time.Hour),
			"permissions": github.ReadOnlyPermissions})
	case r.Method == http.MethodGet && heads[r.URL.Path] != "":
		_ = json.NewEncoder(w).Encode(map[string]any{"commit": map[string]string{"sha": heads[r.URL.Path]}})
	case r.Method == http.MethodGet && r.URL.Path == vigieChecksPath:
		_ = json.NewEncoder(w).Encode(map[string]any{"check_runs": []map[string]any{
			{"id": 1, "name": "check", "status": "completed", "conclusion": "success"},
			{"id": 2, "name": "web", "status": "in_progress"},
		}})
	default:
		http.NotFound(w, r)
	}
}

func (g *fakeGitHub) requests() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.asks)
}

func appKeyFile(t *testing.T, dir string) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, testKeyBits)
	if err != nil {
		t.Fatal(err)
	}
	return writeSecret(t, dir, "app.pem",
		string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})))
}

// streamBuild is a build as the event stream shows it.
type streamBuild struct{ ID, State, Reason string }

// streamSnapshot is an event of the stream, its queues' builds only.
type streamSnapshot struct {
	Queues []struct {
		Running *streamBuild
		Pending []streamBuild
	}
}

// find is the build id holds in s, running or pending.
func (s streamSnapshot) find(id string) (streamBuild, bool) {
	for _, q := range s.Queues {
		if q.Running != nil && q.Running.ID == id {
			return *q.Running, true
		}
		if i := slices.IndexFunc(q.Pending, func(b streamBuild) bool { return b.ID == id }); i >= 0 {
			return q.Pending[i], true
		}
	}
	return streamBuild{}, false
}

// waitForBuilds reads the event stream until a snapshot shows every build
// of want, by id, or fails after waitTimeout naming the last snapshot's.
func waitForBuilds(t *testing.T, addr net.Addr, want ...streamBuild) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr.String()+"/api/v1/events", nil)
	req.Header.Set("Authorization", "Bearer "+apiToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(nil, 1<<20)
	var last []streamBuild
	for lines.Scan() {
		data, ok := strings.CutPrefix(lines.Text(), "data: ")
		if !ok {
			continue
		}
		var snap streamSnapshot
		if err := json.Unmarshal([]byte(data), &snap); err != nil {
			t.Fatal(err)
		}
		last = last[:0]
		for _, w := range want {
			got, _ := snap.find(w.ID)
			last = append(last, got)
		}
		if slices.Equal(last, want) {
			return
		}
	}
	t.Fatalf("the stream ended showing %+v, want %+v: %v", last, want, lines.Err())
}

// TestServeReconcilesAndServesTheWebhook runs serve with a GitHub App on a
// fake GitHub: once the builds are recovered the reconcile round queues
// the coalescing images' heads, read with the minted token. Each is first
// in its queue, so due at once: puckdb, with no required checks, starts,
// and vigie waits for its unfinished one. A signed push is then queued
// through the webhook.
func TestServeReconcilesAndServesTheWebhook(t *testing.T) {
	_, dbURL := storetest.Open(t)
	gh := &fakeGitHub{}
	api := httptest.NewServer(gh)
	t.Cleanup(api.Close)
	c := newCluster()
	close(c.release)
	d := deps{kube: func() (dynamic.Interface, error) { return c.fake, nil }, githubAPI: api.URL}
	dir := t.TempDir()
	e := serveEnv(dbURL)
	e[config.EnvAPITokenFile] = writeSecret(t, dir, "token", apiToken)
	e[config.EnvWebhookSecretFile] = writeSecret(t, dir, "webhook", webhookSecret)
	e[config.EnvGitHubAppID], e[config.EnvGitHubAppInstallationID] = "12", "34"
	e[config.EnvGitHubAppPrivateKeyFile] = appKeyFile(t, dir)
	addr, stop := startServe(t, e, d)
	waitForBuilds(t, addr,
		streamBuild{ID: puckdbReconcileID, State: string(store.StateRunning)},
		streamBuild{ID: vigieReconcileID, State: string(store.StateWaiting), Reason: vigieWaitReason})
	assertPushQueued(t, addr)
	stop()
	want := []string{
		"POST /app/installations/34/access_tokens " + "Bearer ",
		"GET /repos/sperano/puckdb/branches/main Bearer ghs_serve",
		"GET /repos/sperano/vigie/branches/main Bearer ghs_serve",
		"GET " + vigieChecksPath + " Bearer ghs_serve",
	}
	got := gh.requests()
	if len(got) < len(want) || !strings.HasPrefix(got[0], want[0]) || !slices.Equal(got[1:len(want)], want[1:]) {
		t.Fatalf("GitHub was asked %q, want a mint (with a JWT) then %q", got, want[1:])
	}
}

func assertPushQueued(t *testing.T, addr net.Addr) {
	t.Helper()
	body := []byte(`{"ref": "refs/heads/main", "after": "` + gordonPush + `",
		"repository": {"full_name": "sperano/gordon"}, "pusher": {"name": "sperano"},
		"commits": [{"modified": ["main.go"]}]}`)
	req, _ := http.NewRequest(http.MethodPost, "http://"+addr.String()+"/webhook/github", bytes.NewReader(body))
	req.Header.Set(github.EventHeader, "push")
	req.Header.Set(github.SignatureHeader, signature.Prefix+signature.Sign([]byte(webhookSecret), body))
	resp, err := probeClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got struct{ Builds []struct{ ID, Image string } }
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusAccepted || len(got.Builds) != 1 || got.Builds[0].ID != gordonPushID {
		t.Fatalf("push = %d %+v, want 202 with %s", resp.StatusCode, got, gordonPushID)
	}
}

func TestWithoutAnAppCheckRunsAreNotRead(t *testing.T) {
	runs, err := queueHeads(nil).Checks(context.Background(), "sperano/vigie", vigieHead)
	if runs != nil || !errors.Is(err, errNoGitHubApp) || err.Error() != "no GitHub App is configured: check runs are not read" {
		t.Fatalf("Checks = %v, %v; want errNoGitHubApp", runs, err)
	}
}

func TestWithoutAnAppChangedFilesAreNotRead(t *testing.T) {
	files, err := noHeads{}.ChangedFiles(context.Background(), "sperano/hollingsworth", vigieHead, vigieHead)
	if files != nil || !errors.Is(err, errNoGitHubAppFiles) || err.Error() != "no GitHub App is configured: changed files are not read" {
		t.Fatalf("ChangedFiles = %v, %v; want errNoGitHubAppFiles", files, err)
	}
}

func TestTheWebhookComparesWithTheApp(t *testing.T) {
	heads := github.NewHeads(nil)
	if got := (&service{heads: heads}).webhook().Files; got != github.Comparer(heads) {
		t.Fatalf("Files = %v, want the App's heads", got)
	}
	if got := (&service{}).webhook().Files; got != github.Comparer(noHeads{}) {
		t.Fatalf("Files = %v without an App, want noHeads", got)
	}
}
