// Package signature checks the HMAC-SHA256 body signatures fonderie
// accepts: Hollingsworth's dispatch signature (X-Kelos-Signature-256) and
// GitHub's webhook signature (X-Hub-Signature-256), one scheme:
// "sha256=" and the lowercase hex HMAC-SHA256 of the raw body.
package signature

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"os"
	"strings"
)

// Prefix starts a signature header's value, before the hex digest.
const Prefix = "sha256="

// Refusal is 0 when header signs body under key; else the status to refuse
// with: 401 without a header, 403 for a wrong one or with no key.
func Refusal(header string, key, body []byte) int {
	if header == "" {
		return http.StatusUnauthorized
	}
	digest, ok := strings.CutPrefix(header, Prefix)
	if len(key) == 0 || !ok {
		return http.StatusForbidden
	}
	if !hmac.Equal([]byte(digest), []byte(Sign(key, body))) {
		return http.StatusForbidden
	}
	return 0
}

// Sign is the hex HMAC-SHA256 of body under key, without Prefix.
func Sign(key, body []byte) string {
	mac := hmac.New(sha256.New, key)
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// ReadKey returns the content of the file at path, surrounding whitespace
// removed; nil, without an error, when path is empty.
func ReadKey(path string) ([]byte, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return bytes.TrimSpace(data), nil
}
