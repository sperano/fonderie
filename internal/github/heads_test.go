package github

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"

	"github.com/sperano/fonderie/internal/queue"
)

const (
	testToken = "ghs_test"
	testSHA   = "0123456789abcdef0123456789abcdef01234567"
)

// apiServer is a fake REST API answering each path with its status and
// body, recording the requests.
type apiServer struct {
	answers map[string]answer
	mu      sync.Mutex
	got     []*http.Request
}

type answer struct {
	status int
	body   string
}

func (s *apiServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.got = append(s.got, r)
	s.mu.Unlock()
	a, ok := s.answers[r.URL.EscapedPath()]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"message":"Not Found"}`))
		return
	}
	w.WriteHeader(a.status)
	_, _ = w.Write([]byte(a.body))
}

func (s *apiServer) requests() []*http.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*http.Request(nil), s.got...)
}

func newHeads(t *testing.T, s *apiServer, token TokenFunc) *Heads {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return NewHeads(NewClient(srv.URL, srv.Client(), token))
}

func staticToken(context.Context) (string, error) { return testToken, nil }

func wantRequest(t *testing.T, r *http.Request, path, query string) {
	t.Helper()
	if r.Method != http.MethodGet || r.URL.EscapedPath() != path || r.URL.RawQuery != query {
		t.Fatalf("request = %s %s?%s, want GET %s?%s", r.Method, r.URL.EscapedPath(), r.URL.RawQuery, path, query)
	}
	if got := r.Header.Get("Authorization"); got != "Bearer "+testToken {
		t.Fatalf("Authorization = %q, want the installation token", got)
	}
	if r.Header.Get("Accept") != mediaType || r.Header.Get("X-GitHub-Api-Version") != apiVersion {
		t.Fatalf("Accept %q, version %q", r.Header.Get("Accept"), r.Header.Get("X-GitHub-Api-Version"))
	}
}

func TestBranchHead(t *testing.T) {
	s := &apiServer{answers: map[string]answer{
		"/repos/sperano/puckdb/branches/main": {http.StatusOK, `{"name": "main", "commit": {"sha": "` + testSHA + `"}}`},
	}}
	sha, err := newHeads(t, s, staticToken).BranchHead(context.Background(), "sperano/puckdb", "main")
	if err != nil || sha != testSHA {
		t.Fatalf("BranchHead = %q, %v; want %s", sha, err, testSHA)
	}
	wantRequest(t, s.requests()[0], "/repos/sperano/puckdb/branches/main", "")
}

func TestBranchHeadEscapesTheBranch(t *testing.T) {
	s := &apiServer{answers: map[string]answer{
		"/repos/sperano/app/branches/release%2F1": {http.StatusOK, `{"commit": {"sha": "` + testSHA + `"}}`},
	}}
	if sha, err := newHeads(t, s, staticToken).BranchHead(context.Background(), "sperano/app", "release/1"); err != nil || sha != testSHA {
		t.Fatalf("BranchHead = %q, %v; want %s", sha, err, testSHA)
	}
}

func TestBranchHeadErrors(t *testing.T) {
	const path = "/repos/sperano/app/branches/main"
	tests := []struct {
		name string
		a    answer
		want string
	}{
		{"not found", answer{http.StatusNotFound, `{"message": "Branch not found"}`}, "github: GET " + path + ": 404 Not Found: Branch not found"},
		{"server error", answer{http.StatusBadGateway, "<html>"}, "github: GET " + path + ": 502 Bad Gateway"},
		{"no sha", answer{http.StatusOK, `{"commit": {}}`}, "github: GET " + path + `: commit.sha "" is not a commit SHA`},
		{"short sha", answer{http.StatusOK, `{"commit": {"sha": "abc"}}`}, "github: GET " + path + `: commit.sha "abc" is not a commit SHA`},
		{"not JSON", answer{http.StatusOK, `nope`}, "github: GET " + path + ": decoding the response: invalid character 'o' in literal null (expecting 'u')"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &apiServer{answers: map[string]answer{path: tt.a}}
			sha, err := newHeads(t, s, staticToken).BranchHead(context.Background(), "sperano/app", "main")
			if sha != "" || errText(err) != tt.want {
				t.Fatalf("BranchHead = %q, %v; want %q", sha, err, tt.want)
			}
		})
	}
}

func TestATokenErrorSendsNothing(t *testing.T) {
	errMint := errors.New("mint refused")
	s := &apiServer{}
	_, err := newHeads(t, s, func(context.Context) (string, error) { return "", errMint }).
		BranchHead(context.Background(), "sperano/app", "main")
	if !errors.Is(err, errMint) || len(s.requests()) != 0 {
		t.Fatalf("err = %v after %d requests, want the mint error and none", err, len(s.requests()))
	}
}

func TestChecksKeepsTheLatestRunPerName(t *testing.T) {
	path := "/repos/sperano/vigie/commits/" + testSHA + "/check-runs"
	// "check" ran twice: the re-run (the higher id) failed after the first
	// passed; "web" is listed newest first. A nameless run is dropped.
	s := &apiServer{answers: map[string]answer{path: {http.StatusOK, `{"total_count": 5, "check_runs": [
		{"id": 10, "name": "check", "status": "completed", "conclusion": "success"},
		{"id": 31, "name": "web", "status": "in_progress", "conclusion": null},
		{"id": 30, "name": "web", "status": "completed", "conclusion": "success"},
		{"id": 12, "name": "check", "status": "completed", "conclusion": "failure"},
		{"id": 40, "name": "", "status": "completed", "conclusion": "success"}]}`}}}
	runs, err := newHeads(t, s, staticToken).Checks(context.Background(), "sperano/vigie", testSHA)
	if err != nil {
		t.Fatal(err)
	}
	want := []queue.CheckRun{
		{Name: "check", Status: "completed", Conclusion: "failure"},
		{Name: "web", Status: "in_progress"},
	}
	if !reflect.DeepEqual(runs, want) {
		t.Fatalf("Checks = %+v, want %+v", runs, want)
	}
	wantRequest(t, s.requests()[0], path, "per_page=100")
}

func TestChecksError(t *testing.T) {
	path := "/repos/sperano/vigie/commits/" + testSHA + "/check-runs"
	s := &apiServer{answers: map[string]answer{path: {http.StatusForbidden, `{"message": "Resource not accessible by integration"}`}}}
	runs, err := newHeads(t, s, staticToken).Checks(context.Background(), "sperano/vigie", testSHA)
	want := "github: GET " + path + ": 403 Forbidden: Resource not accessible by integration"
	if runs != nil || errText(err) != want {
		t.Fatalf("Checks = %v, %v; want %q", runs, err, want)
	}
}

func TestValidSHA(t *testing.T) {
	for s, want := range map[string]bool{
		testSHA: true, "0123456789ABCDEF0123456789abcdef01234567": false,
		testSHA[:39]: false, testSHA + "0": false, "": false,
	} {
		if got := ValidSHA(s); got != want {
			t.Errorf("ValidSHA(%q) = %v, want %v", s, got, want)
		}
	}
}
