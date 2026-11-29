package github

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadApp(t *testing.T) {
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		key     string
		wantErr string
	}{
		{"PKCS#1", pkcs1PEM(), ""},
		{"PKCS#8 RSA", pkcs8PEM(t, testRSAKey()), ""},
		{"not PEM", "s3cret-not-a-pem", "not PEM"},
		{"corrupt PKCS#1", pemOf(pemRSA, []byte("s3cret")), "not a valid PKCS#1 RSA key"},
		{"corrupt PKCS#8", pemOf(pemPKCS8, []byte("s3cret")), "not a valid PKCS#8 key"},
		{"PKCS#8 ECDSA", pkcs8PEM(t, ecKey), "not an RSA key"},
		{"other PEM type", pemOf("CERTIFICATE", []byte("s3cret")),
			`PEM type "CERTIFICATE" is not "RSA PRIVATE KEY" or "PRIVATE KEY"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeFile(t, "key.pem", tt.key)
			app, err := LoadApp(testAppID, testInstallationID, path)
			if tt.wantErr != "" {
				want := "github app: " + path + ": " + tt.wantErr
				if errText(err) != want {
					t.Fatalf("err = %v, want %q", err, want)
				}
				if strings.Contains(err.Error(), "s3cret") {
					t.Fatalf("the error repeats the key: %v", err)
				}
				return
			}
			if err != nil || app.ID != testAppID || app.InstallationID != testInstallationID || !app.Key.Equal(testRSAKey()) {
				t.Fatalf("LoadApp = %+v, %v; want the app with the test key", app, err)
			}
		})
	}
}

func TestLoadAppMissingFile(t *testing.T) {
	_, err := LoadApp(testAppID, testInstallationID, filepath.Join(t.TempDir(), "absent.pem"))
	if !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), "github app: ") {
		t.Fatalf("err = %v, want github app: ... os.ErrNotExist", err)
	}
}
