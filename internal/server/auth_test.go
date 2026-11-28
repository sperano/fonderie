package server

import (
	"net/http"
	"path/filepath"
	"testing"
)

const unauthorizedJSON = `{"error": "unauthorized"}`

func TestBearerGuardsTheReadAndCancelRoutes(t *testing.T) {
	h := newAPI(t, nil)
	h.mustSubmit(t, "r1")
	for _, r := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/queues"}, {http.MethodGet, buildsPath + "/r1"},
		{http.MethodDelete, buildsPath + "/r1"}, {http.MethodGet, "/api/v1/events"},
	} {
		for name, headers := range map[string][]string{
			"no header":      nil,
			"one wrong char": {"Authorization", "Bearer " + testToken[:len(testToken)-1] + "X"},
			"a prefix":       {"Authorization", "Bearer " + testToken[:len(testToken)-1]},
			"another scheme": {"Authorization", "Basic " + testToken},
			"no scheme":      {"Authorization", testToken},
			"a signature":    {SignatureHeader, sign(testKey, "")},
		} {
			rec := h.call(t, r.method, r.path, "", headers...)
			want(t, rec, http.StatusUnauthorized, unauthorizedJSON)
			if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
				t.Fatalf("%s %s, %s: WWW-Authenticate = %q", r.method, r.path, name, got)
			}
		}
	}
	if b := h.build(t, "r1"); b.State != "queued" {
		t.Fatalf("r1 is %s after unauthorized cancels", b.State)
	}
}

func TestBearerAcceptsTheTrimmedTokenInAnyCaseOfScheme(t *testing.T) {
	h := newAPI(t, nil) // the token file ends in a newline
	for _, auth := range []string{"Bearer " + testToken, "bearer " + testToken} {
		if rec := h.call(t, http.MethodGet, "/api/v1/queues", "", "Authorization", auth); rec.Code != http.StatusOK {
			t.Fatalf("%q = %d", auth, rec.Code)
		}
	}
}

func TestBearerMatchesNothingWithoutAToken(t *testing.T) {
	for name, file := range map[string]func(t *testing.T) string{
		"unset":   func(*testing.T) string { return "" },
		"blank":   func(t *testing.T) string { return writeFile(t, t.TempDir(), "token", " \n") },
		"missing": func(t *testing.T) string { return filepath.Join(t.TempDir(), "gone") },
	} {
		t.Run(name, func(t *testing.T) {
			path := file(t)
			h := newAPI(t, func(o *Options) { o.APITokenFile = path })
			for _, auth := range []string{"Bearer ", "Bearer " + testToken} {
				want(t, h.call(t, http.MethodGet, "/api/v1/queues", "", "Authorization", auth),
					http.StatusUnauthorized, unauthorizedJSON)
			}
		})
	}
}

func TestSignatureOfAKnownVector(t *testing.T) {
	// hmac.new(b"dispatch-key", b'{"id":"r1"}', hashlib.sha256).hexdigest(),
	// as dispatch_signature.py computes it.
	const body = `{"id":"r1"}`
	const signature = "sha256=3a53308a533ef95b57163ed0a0ab9f453daabc34495143758faa0e854af90f5d"
	h := newAPI(t, nil)
	r := httpRequest(t, SignatureHeader, signature)
	if got := h.srv.auth.signatureRefusal(r, []byte(body)); got != 0 {
		t.Fatalf("refusal = %d, want 0", got)
	}
}

func httpRequest(t *testing.T, headers ...string) *http.Request {
	t.Helper()
	r, err := http.NewRequest(http.MethodPost, buildsPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	return r
}

func TestSubmitAuthentication(t *testing.T) {
	body := submitBody("r1")
	altered := []byte(body)
	altered[len(altered)-2] = ' ' // one byte of the signed body changed
	for _, tc := range []struct {
		name    string
		body    string
		headers []string
		status  int
	}{
		{"signed", body, []string{SignatureHeader, sign(testKey, body)}, http.StatusCreated},
		{"bearer", body, []string{"Authorization", "Bearer " + testToken}, http.StatusCreated},
		{"signed, wrong bearer", body, []string{SignatureHeader, sign(testKey, body),
			"Authorization", "Bearer nope"}, http.StatusCreated},
		{"bearer, wrong signature", body, []string{SignatureHeader, "sha256=00",
			"Authorization", "Bearer " + testToken}, http.StatusCreated},
		{"nothing", body, nil, http.StatusUnauthorized},
		{"wrong bearer alone", body, []string{"Authorization", "Bearer nope"}, http.StatusUnauthorized},
		{"body altered by one byte", string(altered), []string{SignatureHeader, sign(testKey, body)}, http.StatusForbidden},
		{"another key", body, []string{SignatureHeader, sign("other", body)}, http.StatusForbidden},
		{"no prefix", body, []string{SignatureHeader, sign(testKey, body)[len("sha256="):]}, http.StatusForbidden},
		{"uppercase hex", body, []string{SignatureHeader, "sha256=" + upper(sign(testKey, body)[len("sha256="):])}, http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newAPI(t, nil)
			rec := h.call(t, http.MethodPost, buildsPath, tc.body, tc.headers...)
			switch tc.status {
			case http.StatusCreated:
				want(t, rec, tc.status, queuedTool("r1"))
			case http.StatusUnauthorized:
				want(t, rec, tc.status, unauthorizedJSON)
			default:
				want(t, rec, tc.status, `{"error": "forbidden"}`)
			}
		})
	}
}

func upper(s string) string {
	out := []byte(s)
	for i, c := range out {
		if c >= 'a' && c <= 'f' {
			out[i] = c - 'a' + 'A'
		}
	}
	return string(out)
}

func TestSignatureMatchesNothingWithoutAKey(t *testing.T) {
	for name, file := range map[string]func(t *testing.T) string{
		"unset":   func(*testing.T) string { return "" },
		"blank":   func(t *testing.T) string { return writeFile(t, t.TempDir(), "key", "\n") },
		"missing": func(t *testing.T) string { return filepath.Join(t.TempDir(), "gone") },
	} {
		t.Run(name, func(t *testing.T) {
			path := file(t)
			h := newAPI(t, func(o *Options) { o.DispatchKeyFile = path })
			body := submitBody("r1")
			for _, signature := range []string{sign("", body), sign(testKey, body)} {
				want(t, h.call(t, http.MethodPost, buildsPath, body, SignatureHeader, signature),
					http.StatusForbidden, `{"error": "forbidden"}`)
			}
		})
	}
}

func TestARotatedKeyAppliesAtOnce(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "key", "old")
	h := newAPI(t, func(o *Options) { o.DispatchKeyFile = path })
	writeFile(t, dir, "key", "new")
	body := submitBody("r1")
	if rec := h.call(t, http.MethodPost, buildsPath, body, SignatureHeader, sign("old", body)); rec.Code != http.StatusForbidden {
		t.Fatalf("old key = %d, want 403", rec.Code)
	}
	if rec := h.call(t, http.MethodPost, buildsPath, body, SignatureHeader, sign("new", body)); rec.Code != http.StatusCreated {
		t.Fatalf("new key = %d, want 201", rec.Code)
	}
}

func TestARotatedTokenAppliesAtOnce(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "token", "old")
	h := newAPI(t, func(o *Options) { o.APITokenFile = path })
	writeFile(t, dir, "token", "new")
	if rec := h.call(t, http.MethodGet, "/api/v1/queues", "", "Authorization", "Bearer old"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("old token = %d, want 401", rec.Code)
	}
	if rec := h.call(t, http.MethodGet, "/api/v1/queues", "", "Authorization", "Bearer new"); rec.Code != http.StatusOK {
		t.Fatalf("new token = %d, want 200", rec.Code)
	}
}
