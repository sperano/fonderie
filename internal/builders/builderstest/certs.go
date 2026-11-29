// Package builderstest makes the certificates the builder probe tests use.
package builderstest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// WriteClientCerts writes a CA and a client certificate it signed in a new
// directory, as FONDERIE_BUILDKIT_CERT_DIR holds them.
func WriteClientCerts(t *testing.T) string {
	t.Helper()
	return WritePool(t).Dir
}

// Pool is a certificate directory and the CA that signed it, which can
// sign the pool's server certificates too.
type Pool struct {
	// Dir holds ca.crt, tls.crt and tls.key.
	Dir   string
	CA    *x509.Certificate
	caKey *ecdsa.PrivateKey
}

// ServerConfig is the TLS configuration of a BuildKit server of the pool:
// a certificate for 127.0.0.1 the CA signed, and client certificates
// required and verified against the CA.
func (p Pool) ServerConfig(t *testing.T) *tls.Config {
	t.Helper()
	key, der := newCert(t, &x509.Certificate{SerialNumber: big.NewInt(4),
		Subject: pkix.Name{CommonName: "127.0.0.1"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, p.CA, p.caKey)
	clients := x509.NewCertPool()
	clients.AddCert(p.CA)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clients}
}

// WritePool writes a CA and a client certificate it signed in a new
// directory, as FONDERIE_BUILDKIT_CERT_DIR holds them, and returns it with
// the CA.
func WritePool(t *testing.T) Pool {
	t.Helper()
	caKey, caDER := newCert(t, &x509.Certificate{SerialNumber: big.NewInt(1),
		Subject: pkix.Name{CommonName: "pool CA"}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign}, nil, nil)
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	key, der := newCert(t, &x509.Certificate{SerialNumber: big.NewInt(2),
		Subject: pkix.Name{CommonName: "fonderie"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		ca, caKey)
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	writePEM(t, filepath.Join(dir, "ca.crt"), "CERTIFICATE", caDER)
	writePEM(t, filepath.Join(dir, "tls.crt"), "CERTIFICATE", der)
	writePEM(t, filepath.Join(dir, "tls.key"), "EC PRIVATE KEY", keyDER)
	return Pool{Dir: dir, CA: ca, caKey: caKey}
}

// SelfSigned is a server certificate for 127.0.0.1 no CA signed.
func SelfSigned(t *testing.T) tls.Certificate {
	t.Helper()
	key, der := newCert(t, &x509.Certificate{SerialNumber: big.NewInt(3),
		Subject: pkix.Name{CommonName: "127.0.0.1"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, nil, nil)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// newCert makes a key and a certificate of tmpl, signed by parent (self
// signed when nil), valid for an hour around now.
func newCert(t *testing.T, tmpl, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	if parent == nil {
		parent, parentKey = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, parentKey)
	if err != nil {
		t.Fatal(err)
	}
	return key, der
}

func writePEM(t *testing.T, path, typ string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}
