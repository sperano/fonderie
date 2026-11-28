package server

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"log/slog"
	"net/http"
	"os"
	"strings"
)

const (
	// SignatureHeader carries the HMAC-SHA256 of the body under the
	// dispatch key, as Hollingsworth's dispatch_signature.py signs it.
	SignatureHeader = "X-Kelos-Signature-256"
	// signaturePrefix starts the header value, before the hex digest.
	signaturePrefix = "sha256="
	// bearerScheme is the Authorization scheme of the API token.
	bearerScheme = "Bearer"
)

// authenticator checks the two schemes against their files, read at each
// request (dispatch_signature.py's key_file does the same): a rotated
// Secret applies without a restart. A file unset or unreadable matches
// nothing.
type authenticator struct {
	keyFile, tokenFile string
	log                *slog.Logger
}

// secret is the content of path with surrounding whitespace removed; nil
// when path is empty, unreadable (logged, never the content) or blank.
func (a authenticator) secret(path string) []byte {
	if path == "" {
		return nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		a.log.Error("reading a secret file failed", "file", path, "err", err)
		return nil
	}
	return bytes.TrimSpace(data)
}

// bearerOK reports whether r carries the API token.
func (a authenticator) bearerOK(r *http.Request) bool {
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, bearerScheme) {
		return false
	}
	want := a.secret(a.tokenFile)
	if len(want) == 0 {
		return false
	}
	// Equal-length digests: the compare leaks neither the content nor the
	// length of the token.
	got, expected := sha256.Sum256([]byte(token)), sha256.Sum256(want)
	return subtle.ConstantTimeCompare(got[:], expected[:]) == 1
}

// signatureRefusal is 0 when r's signature header signs body under the
// dispatch key; else the status to refuse with: 401 without the header,
// 403 for a wrong one (dispatch_signature.py's refusal).
func (a authenticator) signatureRefusal(r *http.Request, body []byte) int {
	received := r.Header.Get(SignatureHeader)
	if received == "" {
		return http.StatusUnauthorized
	}
	key := a.secret(a.keyFile)
	digest, ok := strings.CutPrefix(received, signaturePrefix)
	if len(key) == 0 || !ok {
		return http.StatusForbidden
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(body)
	expected := hex.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(digest), []byte(expected)) {
		return http.StatusForbidden
	}
	return 0
}

// unauthorized answers 401 for a missing or wrong credential.
func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", bearerScheme)
	writeError(w, http.StatusUnauthorized, "unauthorized")
}

// bearer serves next only to a request carrying the API token.
func (s *Server) bearer(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.auth.bearerOK(r) {
			unauthorized(w)
			return
		}
		next(w, r)
	}
}
