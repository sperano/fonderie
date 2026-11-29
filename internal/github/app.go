// Package github is fonderie's side of GitHub: the push webhook (the
// deliveries the Kelos webhook proxy mirrors), the REST reads the
// scheduler and the reconcile ticker need (a branch's head, a commit's
// check runs) and the read-only GitHub App installation tokens they are
// made with. The token code is sperano/vigie's internal/source
// github_app*.go, with the key read from a file.
package github

import (
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
)

const (
	// pemRSA and pemPKCS8 are the PEM block types of the accepted keys.
	pemRSA   = "RSA PRIVATE KEY"
	pemPKCS8 = "PRIVATE KEY"
)

// App identifies a GitHub App installation.
type App struct {
	ID, InstallationID int64
	// Key is the App's private key.
	Key *rsa.PrivateKey
}

// LoadApp returns the App id and installation with the private key read
// from keyFile (PEM: PKCS#1 "RSA PRIVATE KEY", which GitHub generates, or
// PKCS#8 "PRIVATE KEY"). Its errors name the file, never the key.
func LoadApp(id, installationID int64, keyFile string) (App, error) {
	data, err := os.ReadFile(keyFile)
	if err != nil {
		return App{}, fmt.Errorf("github app: %w", err)
	}
	key, err := parseRSAKey(data)
	if err != nil {
		return App{}, fmt.Errorf("github app: %s: %w", keyFile, err)
	}
	return App{ID: id, InstallationID: installationID, Key: key}, nil
}

// parseRSAKey decodes a PKCS#1 or PKCS#8 PEM RSA private key. Its errors
// say what is wrong, never repeat the key.
func parseRSAKey(data []byte) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, errors.New("not PEM")
	}
	switch block.Type {
	case pemRSA:
		k, err := x509.ParsePKCS1PrivateKey(block.Bytes)
		if err != nil {
			return nil, errors.New("not a valid PKCS#1 RSA key")
		}
		return k, nil
	case pemPKCS8:
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, errors.New("not a valid PKCS#8 key")
		}
		if k, ok := parsed.(*rsa.PrivateKey); ok {
			return k, nil
		}
		return nil, errors.New("not an RSA key")
	}
	return nil, fmt.Errorf("PEM type %q is not %q or %q", block.Type, pemRSA, pemPKCS8)
}
