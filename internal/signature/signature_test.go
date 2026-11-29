package signature

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

func TestRefusal(t *testing.T) {
	key, body := []byte("key"), []byte("body")
	good := Prefix + Sign(key, body)
	tests := []struct {
		name   string
		header string
		key    []byte
		want   int
	}{
		{"valid", good, key, 0},
		{"missing", "", key, http.StatusUnauthorized},
		{"no prefix", Sign(key, body), key, http.StatusForbidden},
		{"other algorithm", "sha1=" + Sign(key, body), key, http.StatusForbidden},
		{"uppercase hex", Prefix + "5F" + Sign(key, body)[2:], key, http.StatusForbidden},
		{"other key", good, []byte("other"), http.StatusForbidden},
		{"no key", good, nil, http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Refusal(tt.header, tt.key, body); got != tt.want {
				t.Fatalf("Refusal(%q) = %d, want %d", tt.header, got, tt.want)
			}
		})
	}
}

func TestSign(t *testing.T) {
	// RFC 4231 test case 2.
	got := Sign([]byte("Jefe"), []byte("what do ya want for nothing?"))
	const want = "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
	if got != want {
		t.Fatalf("Sign = %s, want %s", got, want)
	}
}

func TestReadKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(path, []byte("  s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if key, err := ReadKey(path); err != nil || string(key) != "s3cret" {
		t.Fatalf("ReadKey = %q, %v; want s3cret", key, err)
	}
	if key, err := ReadKey(""); err != nil || key != nil {
		t.Fatalf("ReadKey(\"\") = %q, %v; want nil", key, err)
	}
	if _, err := ReadKey(path + ".absent"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ReadKey(absent) err = %v, want os.ErrNotExist", err)
	}
}
