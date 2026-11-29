package github

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"
)

const (
	// jwtBackdate is how far before now a JWT's iat is set, against clock
	// drift between this host and GitHub.
	jwtBackdate = 60 * time.Second
	// jwtLifetime is how long after now a JWT expires; GitHub's maximum is
	// ten minutes.
	jwtLifetime = 9 * time.Minute
	// jwtHeader is the fixed header of the JWTs: RS256.
	jwtHeader = `{"alg":"RS256","typ":"JWT"}`
	// TokenRefreshMargin is how long before an installation token expires
	// a new one is minted.
	TokenRefreshMargin = 5 * time.Minute
	// maxMintResponse bounds the body read from a mint's response.
	maxMintResponse = 64 << 10
	// permissionRead is the only access level fonderie asks for or accepts.
	permissionRead = "read"
	// MintFailureBackoff is how long a failed mint's error is returned to
	// every caller before the next mint is tried.
	MintFailureBackoff = 30 * time.Second
)

// ReadOnlyPermissions are the permissions asked of every installation
// token, and the most a token may grant: the App can write, so a leaked
// token must not.
var ReadOnlyPermissions = map[string]string{
	"checks":   permissionRead,
	"contents": permissionRead,
	"metadata": permissionRead,
}

// Tokens mints read-only installation tokens for one App installation and
// caches the current one. It is safe for concurrent use: one mint runs at
// a time, outside the lock, and the callers waiting for it give up when
// their own context ends. A failed mint is not retried for
// MintFailureBackoff.
type Tokens struct {
	url    string
	path   string
	appID  string
	app    App
	client *http.Client
	now    func() time.Time

	mu       sync.Mutex
	token    string
	expireAt time.Time
	// minting is closed when the running mint ends; nil when none runs.
	minting chan struct{}
	// mintErr is the last mint's error, returned until retryAt.
	mintErr error
	retryAt time.Time
}

// NewTokens returns the minter of app's tokens from the REST API at apiURL
// (no trailing slash).
func NewTokens(apiURL string, app App, client *http.Client, now func() time.Time) *Tokens {
	path := "/app/installations/" + strconv.FormatInt(app.InstallationID, 10) + "/access_tokens"
	return &Tokens{
		url: apiURL + path, path: path, appID: strconv.FormatInt(app.ID, 10),
		app: app, client: client, now: now,
	}
}

// Token returns the cached installation token, minted again first when
// it is missing or expires within TokenRefreshMargin. While another
// caller mints, it waits for that mint or for ctx; within
// MintFailureBackoff of a failed mint it returns that mint's error.
func (m *Tokens) Token(ctx context.Context) (string, error) {
	for {
		m.mu.Lock()
		if token, ok, err := m.cached(); ok {
			m.mu.Unlock()
			return token, err
		}
		if m.minting == nil {
			m.minting = make(chan struct{})
			m.mu.Unlock()
			return m.mintAndStore(ctx)
		}
		wait := m.minting
		m.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

// cached is the fresh token, or the error of a mint failed within
// MintFailureBackoff; ok is false when neither applies. m.mu is held.
func (m *Tokens) cached() (token string, ok bool, err error) {
	now := m.now()
	switch {
	case m.token != "" && now.Add(TokenRefreshMargin).Before(m.expireAt):
		return m.token, true, nil
	case m.mintErr != nil && now.Before(m.retryAt):
		return "", true, m.mintErr
	}
	return "", false, nil
}

// mintAndStore runs the mint Token started, stores its token or its
// error, and wakes the waiters. An error caused by ctx ending is not
// kept: it is this caller's, and a waiter mints again.
func (m *Tokens) mintAndStore(ctx context.Context) (string, error) {
	token, expireAt, err := m.mint(ctx)
	m.mu.Lock()
	defer m.mu.Unlock()
	close(m.minting)
	m.minting = nil
	switch {
	case err == nil:
		m.token, m.expireAt, m.mintErr = token, expireAt, nil
	case ctx.Err() == nil:
		m.mintErr, m.retryAt = err, m.now().Add(MintFailureBackoff)
	}
	return token, err
}

type mintRequest struct {
	Permissions map[string]string `json:"permissions"`
}

type mintResponse struct {
	Token       string            `json:"token"`
	ExpiresAt   time.Time         `json:"expires_at"`
	Permissions map[string]string `json:"permissions"`
}

// mint exchanges a fresh JWT for a read-only installation token. Errors
// name the path and status, never a credential.
func (m *Tokens) mint(ctx context.Context) (string, time.Time, error) {
	fail := func(format string, args ...any) (string, time.Time, error) {
		return "", time.Time{}, fmt.Errorf("github app: POST %s: "+format, append([]any{m.path}, args...)...)
	}
	jwt, err := m.signJWT()
	if err != nil {
		return fail("signing: %w", err)
	}
	body, err := json.Marshal(mintRequest{Permissions: ReadOnlyPermissions})
	if err != nil {
		return fail("%w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, HTTPTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.url, bytes.NewReader(body))
	if err != nil {
		return fail("%w", err)
	}
	setHeaders(req, "Bearer "+jwt)
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.client.Do(req)
	if err != nil {
		return fail("%w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return fail("%s%s", resp.Status, errorMessage(resp.Body))
	}
	var out mintResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxMintResponse)).Decode(&out); err != nil {
		return fail("decoding the response")
	}
	if out.Token == "" || out.ExpiresAt.IsZero() {
		return fail("the response has no token or expiry")
	}
	if name, ok := excessPermission(out.Permissions); ok {
		return fail("the token grants %s %q, more than asked", name, out.Permissions[name])
	}
	return out.Token, out.ExpiresAt, nil
}

// excessPermission names a granted permission ReadOnlyPermissions lacks
// or grants at another level, the first in name order, if any: GitHub
// ignoring the asked permissions must not hand fonderie a token that can
// write or read more.
func excessPermission(granted map[string]string) (string, bool) {
	for _, name := range slices.Sorted(maps.Keys(granted)) {
		if ReadOnlyPermissions[name] != granted[name] {
			return name, true
		}
	}
	return "", false
}

// jwtClaims are the claims GitHub requires of an App's JWT.
type jwtClaims struct {
	IssuedAt  int64  `json:"iat"`
	ExpiresAt int64  `json:"exp"`
	Issuer    string `json:"iss"`
}

// signJWT returns an RS256 JWT identifying the App, valid for jwtLifetime.
func (m *Tokens) signJWT() (string, error) {
	now := m.now()
	claims, err := json.Marshal(jwtClaims{
		IssuedAt:  now.Add(-jwtBackdate).Unix(),
		ExpiresAt: now.Add(jwtLifetime).Unix(),
		Issuer:    m.appID,
	})
	if err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding
	signing := enc.EncodeToString([]byte(jwtHeader)) + "." + enc.EncodeToString(claims)
	digest := sha256.Sum256([]byte(signing))
	sig, err := m.app.Key.Sign(rand.Reader, digest[:], crypto.SHA256)
	if err != nil {
		return "", err
	}
	return signing + "." + enc.EncodeToString(sig), nil
}
