// Package builders probes the BuildKit builders the way the runner's
// `docker buildx inspect --bootstrap` does: an mTLS connection to each
// server and a ListWorkers call, nothing else. Monitor keeps the latest
// result per platform in memory and tells its subscribers when a state
// changes. The probes never gate scheduling: the runner's bootstrap stays
// the step that fails or defers a build when a builder is down.
package builders

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/moby/buildkit/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The files of the certificate directory (FONDERIE_BUILDKIT_CERT_DIR).
const (
	caFile   = "ca.crt"
	certFile = "tls.crt"
	keyFile  = "tls.key"
)

// Prober probes one BuildKit server and returns its number of workers.
type Prober interface {
	Probe(ctx context.Context, address string) (workers int, err error)
}

// workerLister is the part of *client.Client a probe may call: ListWorkers
// and Close only, so the certificate is never used for anything else.
type workerLister interface {
	ListWorkers(ctx context.Context, opts ...client.ListWorkersOption) ([]*client.WorkerInfo, error)
	Close() error
}

// dialFunc opens a BuildKit client: client.New in production.
type dialFunc func(ctx context.Context, address string, opts ...client.ClientOpt) (workerLister, error)

func dialBuildKit(ctx context.Context, address string, opts ...client.ClientOpt) (workerLister, error) {
	return client.New(ctx, address, opts...)
}

// ClientProber is the Prober on github.com/moby/buildkit/client, with the
// client certificate in a directory holding ca.crt, tls.crt and tls.key.
type ClientProber struct {
	certDir string
	dial    dialFunc
}

// NewClientProber returns a prober authenticating with the certificate
// in certDir.
func NewClientProber(certDir string) *ClientProber {
	return &ClientProber{certDir: certDir, dial: dialBuildKit}
}

// Probe connects to address (tcp://host:port), verifying the server
// against ca.crt under the name host, as the runner's servername=, lists
// its workers and closes the client.
func (p *ClientProber) Probe(ctx context.Context, address string) (int, error) {
	serverName, err := hostOf(address)
	if err != nil {
		return 0, err
	}
	c, err := p.dial(ctx, address,
		client.WithServerConfig(serverName, filepath.Join(p.certDir, caFile)),
		client.WithCredentials(filepath.Join(p.certDir, certFile), filepath.Join(p.certDir, keyFile)))
	if err != nil {
		return 0, err
	}
	workers, err := c.ListWorkers(ctx)
	if closeErr := c.Close(); err == nil && closeErr != nil {
		return 0, fmt.Errorf("closing the client: %w", closeErr)
	}
	if err != nil {
		return 0, err
	}
	return len(workers), nil
}

func hostOf(address string) (string, error) {
	u, err := url.Parse(address)
	if err != nil || u.Hostname() == "" {
		return "", fmt.Errorf("address %q is not tcp://host:port", address)
	}
	return u.Hostname(), nil
}

// State is a builder's health.
type State string

// The states of a builder.
const (
	// Healthy: ListWorkers answered.
	Healthy State = "healthy"
	// Unreachable: the builder did not answer (node or network down, or
	// past the probe timeout), or failed in a way not known to be a
	// certificate problem.
	Unreachable State = "unreachable"
	// Refused: the TLS handshake or the certificate was rejected.
	Refused State = "refused"
)

// tlsMarkers are the error message parts of a TLS handshake or certificate
// failure, on either side.
var tlsMarkers = []string{"x509", "tls:"}

// Classify returns the state a probe's error puts its builder in: nil is
// Healthy; a TLS handshake or certificate error (x509 or tls: in the
// message, gRPC Unauthenticated or PermissionDenied) is Refused; anything
// else is Unreachable: a dial failure, context.DeadlineExceeded, gRPC
// Unavailable (checked after the TLS markers, as gRPC reports a failed
// handshake as Unavailable), or an unknown error.
func Classify(err error) State {
	if err == nil {
		return Healthy
	}
	msg := err.Error()
	for _, m := range tlsMarkers {
		if strings.Contains(msg, m) {
			return Refused
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return Unreachable
	}
	switch status.Code(err) {
	case codes.Unauthenticated, codes.PermissionDenied:
		return Refused
	}
	return Unreachable
}
