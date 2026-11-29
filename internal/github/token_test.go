package github

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	testAppID          = 12
	testInstallationID = 34
	testMintPath       = "/app/installations/34/access_tokens"
	// testTokenLifetime is how long GitHub's installation tokens last.
	testTokenLifetime = time.Hour
)

// mintedRequest is what the fake GitHub was sent by one mint.
type mintedRequest struct {
	method, path, auth, accept, version string
	body                                []byte
}

// mintServer stands for GitHub's access-token endpoint. Unless status is
// set it answers 201 with token "ghs_<n>" for the nth mint, expiring
// testTokenLifetime after now(), and granting perms (the asked ones when
// nil). With release set, each request first sends on arrived, then
// waits for release to be closed.
type mintServer struct {
	now     func() time.Time
	status  int
	body    string
	perms   map[string]string
	arrived chan struct{}
	release chan struct{}

	mu       sync.Mutex
	requests []mintedRequest
}

func (s *mintServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	s.requests = append(s.requests, mintedRequest{
		method: r.Method, path: r.URL.Path, auth: r.Header.Get("Authorization"),
		accept: r.Header.Get("Accept"), version: r.Header.Get("X-GitHub-Api-Version"), body: body,
	})
	n, status, perms := len(s.requests), s.status, s.perms
	s.mu.Unlock()
	if s.release != nil {
		s.arrived <- struct{}{}
		<-s.release
	}
	if status != 0 {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(s.body))
		return
	}
	if perms == nil {
		perms = ReadOnlyPermissions
	}
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"token": fmt.Sprintf("ghs_%d", n), "expires_at": s.now().Add(testTokenLifetime), "permissions": perms,
	})
}

func (s *mintServer) sent() []mintedRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]mintedRequest(nil), s.requests...)
}

func newMinter(t *testing.T, s *mintServer, now func() time.Time) *Tokens {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return NewTokens(srv.URL, testApp(), srv.Client(), now)
}

// verifyJWT checks the RS256 signature of jwt with the test key and
// returns its decoded header and claims.
func verifyJWT(t *testing.T, jwt string) (header map[string]string, claims jwtClaims) {
	t.Helper()
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		t.Fatalf("JWT has %d parts, want 3", len(parts))
	}
	enc := base64.RawURLEncoding
	sig, err := enc.DecodeString(parts[2])
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(&testRSAKey().PublicKey, crypto.SHA256, digest[:], sig); err != nil {
		t.Fatalf("JWT signature: %v", err)
	}
	for i, out := range []any{&header, &claims} {
		raw, err := enc.DecodeString(parts[i])
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatal(err)
		}
	}
	return header, claims
}

func TestMintRequest(t *testing.T) {
	s := &mintServer{now: fixedNow}
	token, err := newMinter(t, s, fixedNow).Token(context.Background())
	if err != nil || token != "ghs_1" {
		t.Fatalf("token = %q err=%v, want ghs_1", token, err)
	}
	reqs := s.sent()
	if len(reqs) != 1 {
		t.Fatalf("sent %d requests, want 1", len(reqs))
	}
	req := reqs[0]
	if req.method != http.MethodPost || req.path != testMintPath {
		t.Errorf("request = %s %s, want POST %s", req.method, req.path, testMintPath)
	}
	if req.accept != "application/vnd.github+json" || req.version != "2022-11-28" {
		t.Errorf("Accept = %q, X-GitHub-Api-Version = %q", req.accept, req.version)
	}
	var body struct {
		Permissions map[string]string `json:"permissions"`
	}
	if err := json.Unmarshal(req.body, &body); err != nil {
		t.Fatalf("body %s: %v", req.body, err)
	}
	want := map[string]string{"checks": "read", "contents": "read", "metadata": "read"}
	if !maps.Equal(body.Permissions, want) {
		t.Errorf("permissions = %v, want %v", body.Permissions, want)
	}
	jwt, ok := strings.CutPrefix(req.auth, "Bearer ")
	if !ok {
		t.Fatalf("Authorization = %q, want a Bearer JWT", req.auth)
	}
	header, claims := verifyJWT(t, jwt)
	if header["alg"] != "RS256" || header["typ"] != "JWT" {
		t.Errorf("JWT header = %v", header)
	}
	wantClaims := jwtClaims{
		IssuedAt:  testNow.Add(-time.Minute).Unix(),
		ExpiresAt: testNow.Add(9 * time.Minute).Unix(),
		Issuer:    "12",
	}
	if claims != wantClaims {
		t.Errorf("claims = %+v, want %+v", claims, wantClaims)
	}
}

func TestInstallationTokenRenewal(t *testing.T) {
	tests := []struct {
		name      string
		elapsed   time.Duration
		wantToken string
	}{
		{"fresh token reused", time.Minute, "ghs_1"},
		{"reused just outside the margin", testTokenLifetime - 5*time.Minute - time.Second, "ghs_1"},
		{"renewed at the margin", testTokenLifetime - 5*time.Minute, "ghs_2"},
		{"renewed once expired", testTokenLifetime + time.Minute, "ghs_2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &clock{t: testNow}
			s := &mintServer{now: c.now}
			m := newMinter(t, s, c.now)
			if got, err := m.Token(context.Background()); err != nil || got != "ghs_1" {
				t.Fatalf("first token = %q err=%v", got, err)
			}
			c.advance(tt.elapsed)
			got, err := m.Token(context.Background())
			if err != nil || got != tt.wantToken {
				t.Errorf("token = %q err=%v, want %q", got, err, tt.wantToken)
			}
		})
	}
}

func TestInstallationTokenMintsOnceForConcurrentCallers(t *testing.T) {
	const callers = 8
	s := &mintServer{now: fixedNow}
	m := newMinter(t, s, fixedNow)
	var wg sync.WaitGroup
	tokens := make([]string, callers)
	for i := range callers {
		wg.Go(func() { tokens[i], _ = m.Token(context.Background()) })
	}
	wg.Wait()
	for i, token := range tokens {
		if token != "ghs_1" {
			t.Errorf("caller %d got %q, want ghs_1", i, token)
		}
	}
	if n := len(s.sent()); n != 1 {
		t.Errorf("minted %d times, want 1", n)
	}
}

func TestMintErrors(t *testing.T) {
	prefix := "github app: POST " + testMintPath + ": "
	tests := []struct {
		name    string
		status  int
		body    string
		perms   map[string]string
		wantErr string
	}{
		{"refused, quoting GitHub", http.StatusUnauthorized, `{"message":"A JSON web token could not be decoded"}`, nil,
			"401 Unauthorized: A JSON web token could not be decoded"},
		{"refused, no message", http.StatusUnprocessableEntity, "nope", nil, "422 Unprocessable Entity"},
		{"200 is not a mint", http.StatusOK, `{"token":"ghs_x"}`, nil, "200 OK"},
		{"not JSON", http.StatusCreated, "ghs_leaked", nil, "decoding the response"},
		{"no token", http.StatusCreated, `{"expires_at":"2026-10-05T13:00:00Z"}`, nil, "the response has no token or expiry"},
		{"no expiry", http.StatusCreated, `{"token":"ghs_leaked"}`, nil, "the response has no token or expiry"},
		{"write permission granted", 0, "", map[string]string{"checks": "read", "contents": "write", "metadata": "read"},
			`the token grants contents "write", more than asked`},
		{"extra permission granted", 0, "", map[string]string{"checks": "read", "contents": "read", "issues": "read", "metadata": "read"},
			`the token grants issues "read", more than asked`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &mintServer{now: fixedNow, status: tt.status, body: tt.body, perms: tt.perms}
			token, err := newMinter(t, s, fixedNow).Token(context.Background())
			if token != "" || errText(err) != prefix+tt.wantErr {
				t.Errorf("token = %q err=%v, want %q", token, err, prefix+tt.wantErr)
			}
		})
	}
}

func TestMintAcceptsFewerPermissions(t *testing.T) {
	s := &mintServer{now: fixedNow, perms: map[string]string{"metadata": "read"}}
	if token, err := newMinter(t, s, fixedNow).Token(context.Background()); err != nil || token != "ghs_1" {
		t.Fatalf("token = %q err=%v, want ghs_1: a narrower grant is not more", token, err)
	}
}

func TestMintRetriesOnlyAfterTheBackoff(t *testing.T) {
	const want502 = "github app: POST " + testMintPath + ": 502 Bad Gateway"
	c := &clock{t: testNow}
	s := &mintServer{now: c.now, status: http.StatusBadGateway}
	m := newMinter(t, s, c.now)
	if _, err := m.Token(context.Background()); errText(err) != want502 {
		t.Fatalf("first mint err = %v, want 502", err)
	}
	s.mu.Lock()
	s.status = 0
	s.mu.Unlock()
	c.advance(MintFailureBackoff - time.Second)
	if got, err := m.Token(context.Background()); got != "" || errText(err) != want502 {
		t.Fatalf("within the backoff: token = %q err=%v, want the 502 again", got, err)
	}
	if n := len(s.sent()); n != 1 {
		t.Fatalf("minted %d times within the backoff, want 1", n)
	}
	c.advance(time.Second)
	if got, err := m.Token(context.Background()); err != nil || got != "ghs_2" {
		t.Errorf("after the backoff: token = %q err=%v, want ghs_2", got, err)
	}
}

// blockedMinter returns a minter whose server holds every mint until the
// returned release is called (also at cleanup).
func blockedMinter(t *testing.T) (*Tokens, *mintServer, func()) {
	t.Helper()
	s := &mintServer{now: fixedNow, arrived: make(chan struct{}, 1), release: make(chan struct{})}
	m := newMinter(t, s, fixedNow)
	release := sync.OnceFunc(func() { close(s.release) })
	t.Cleanup(release)
	return m, s, release
}

func TestTokenWaiterGivesUpOnItsContext(t *testing.T) {
	m, s, release := blockedMinter(t)
	first := make(chan string)
	go func() {
		token, _ := m.Token(context.Background())
		first <- token
	}()
	<-s.arrived
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got, err := m.Token(ctx); got != "" || !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter: token = %q err=%v, want context.Canceled while the mint runs", got, err)
	}
	release()
	if got := <-first; got != "ghs_1" {
		t.Fatalf("minting caller got %q, want ghs_1", got)
	}
	if n := len(s.sent()); n != 1 {
		t.Errorf("minted %d times, want 1: the waiter must not mint", n)
	}
}

func TestCancelledMintIsNotBackedOff(t *testing.T) {
	m, s, release := blockedMinter(t)
	ctx, cancel := context.WithCancel(context.Background())
	failed := make(chan error)
	go func() {
		_, err := m.Token(ctx)
		failed <- err
	}()
	<-s.arrived
	cancel()
	if err := <-failed; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled mint err = %v, want context.Canceled", err)
	}
	release()
	if got, err := m.Token(context.Background()); err != nil || got != "ghs_2" {
		t.Errorf("next token = %q err=%v, want ghs_2 minted at once", got, err)
	}
}

// doneWatchCtx is a context that closes waiting the first time its Done
// is called: a Token waiter calls it only once it waits for a mint.
type doneWatchCtx struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *doneWatchCtx) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestTokenWaiterGetsTheFailedMintsError(t *testing.T) {
	const want502 = "github app: POST " + testMintPath + ": 502 Bad Gateway"
	m, s, release := blockedMinter(t)
	s.status = http.StatusBadGateway
	first := make(chan error)
	go func() {
		_, err := m.Token(context.Background())
		first <- err
	}()
	<-s.arrived
	ctx := &doneWatchCtx{Context: context.Background(), waiting: make(chan struct{})}
	waiter := make(chan error)
	go func() {
		token, err := m.Token(ctx)
		if token != "" {
			err = fmt.Errorf("token %q, %w", token, err)
		}
		waiter <- err
	}()
	<-ctx.waiting
	release()
	if err := <-first; errText(err) != want502 {
		t.Fatalf("minting caller err = %v, want the 502", err)
	}
	if err := <-waiter; errText(err) != want502 {
		t.Fatalf("waiter err = %v, want the 502 of the mint it waited for", err)
	}
	if n := len(s.sent()); n != 1 {
		t.Errorf("minted %d times, want 1: the waiter must not mint again within the backoff", n)
	}
}
