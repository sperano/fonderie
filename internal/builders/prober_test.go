package builders

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/moby/buildkit/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/sperano/fonderie/internal/builders/builderstest"
)

// probeTestTimeout bounds a real probe in the tests, so a regression fails
// instead of hanging.
const probeTestTimeout = 30 * time.Second

func TestClassify(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want State
	}{
		{"no error", nil, Healthy},
		{"dial failure", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, Unreachable},
		{"deadline", fmt.Errorf("listing workers: %w", context.DeadlineExceeded), Unreachable},
		{"grpc unavailable", status.Error(codes.Unavailable, "connection error: dial tcp: connection refused"), Unreachable},
		{"grpc deadline", status.Error(codes.DeadlineExceeded, "context deadline exceeded"), Unreachable},
		{"grpc unavailable on a handshake", status.Error(codes.Unavailable,
			"connection error: desc = \"transport: authentication handshake failed: tls: failed to verify certificate\""), Refused},
		{"x509", errors.New("x509: certificate signed by unknown authority"), Refused},
		{"tls alert", errors.New("remote error: tls: bad certificate"), Refused},
		{"grpc unauthenticated", status.Error(codes.Unauthenticated, "no client certificate"), Refused},
		{"grpc permission denied, wrapped", fmt.Errorf("probe: %w", status.Error(codes.PermissionDenied, "denied")), Refused},
		{"anything else", errors.New("unexpected EOF"), Unreachable},
		{"grpc internal", status.Error(codes.Internal, "boom"), Unreachable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(tc.err); got != tc.want {
				t.Errorf("Classify(%v) = %s, want %s", tc.err, got, tc.want)
			}
		})
	}
}

// fakeClient records the calls a probe makes on its BuildKit client.
type fakeClient struct {
	calls    []string
	workers  int
	listErr  error
	closeErr error
}

func (c *fakeClient) ListWorkers(_ context.Context, opts ...client.ListWorkersOption) ([]*client.WorkerInfo, error) {
	c.calls = append(c.calls, fmt.Sprintf("ListWorkers(%d options)", len(opts)))
	if c.listErr != nil {
		return nil, c.listErr
	}
	return make([]*client.WorkerInfo, c.workers), nil
}

func (c *fakeClient) Close() error {
	c.calls = append(c.calls, "Close")
	return c.closeErr
}

// fakeDialer hands out c and records the dials.
type fakeDialer struct {
	c         *fakeClient
	err       error
	addresses []string
	options   int
}

func (d *fakeDialer) dial(_ context.Context, address string, opts ...client.ClientOpt) (workerLister, error) {
	d.addresses = append(d.addresses, address)
	d.options = len(opts)
	if d.err != nil {
		return nil, d.err
	}
	return d.c, nil
}

func fakeProber(d *fakeDialer) *ClientProber {
	return &ClientProber{certDir: "/certs", dial: d.dial}
}

func TestProbeCallsListWorkersThenCloseOnly(t *testing.T) {
	d := &fakeDialer{c: &fakeClient{workers: 2}}
	n, err := fakeProber(d).Probe(context.Background(), "tcp://bk-amd64:1234")
	if err != nil || n != 2 {
		t.Fatalf("Probe = %d, %v; want 2, nil", n, err)
	}
	if want := []string{"tcp://bk-amd64:1234"}; !slices.Equal(d.addresses, want) {
		t.Errorf("dialled %q, want %q", d.addresses, want)
	}
	// The server config (name and CA) and the client credentials.
	if d.options != 2 {
		t.Errorf("dialled with %d options, want 2", d.options)
	}
	if want := []string{"ListWorkers(0 options)", "Close"}; !slices.Equal(d.c.calls, want) {
		t.Errorf("calls %q, want %q", d.c.calls, want)
	}
}

func TestProbeClosesTheClientAfterAFailure(t *testing.T) {
	listErr := status.Error(codes.Unavailable, "down")
	d := &fakeDialer{c: &fakeClient{listErr: listErr, closeErr: errors.New("close failed too")}}
	_, err := fakeProber(d).Probe(context.Background(), "tcp://bk:1234")
	if !errors.Is(err, listErr) {
		t.Fatalf("err = %v, want the ListWorkers error", err)
	}
	if want := []string{"ListWorkers(0 options)", "Close"}; !slices.Equal(d.c.calls, want) {
		t.Errorf("calls %q, want %q", d.c.calls, want)
	}
}

func TestProbeReturnsACloseFailure(t *testing.T) {
	closeErr := errors.New("close failed")
	d := &fakeDialer{c: &fakeClient{workers: 1, closeErr: closeErr}}
	_, err := fakeProber(d).Probe(context.Background(), "tcp://bk:1234")
	if !errors.Is(err, closeErr) || err.Error() != "closing the client: close failed" {
		t.Fatalf("err = %v, want closing the client: close failed", err)
	}
}

func TestProbeReturnsADialFailure(t *testing.T) {
	dialErr := errors.New("bad credentials")
	d := &fakeDialer{c: &fakeClient{}, err: dialErr}
	_, err := fakeProber(d).Probe(context.Background(), "tcp://bk:1234")
	if !errors.Is(err, dialErr) {
		t.Fatalf("err = %v, want the dial error", err)
	}
	if len(d.c.calls) != 0 {
		t.Errorf("calls %q after a failed dial, want none", d.c.calls)
	}
}

func TestProbeRefusesAnAddressWithoutAHost(t *testing.T) {
	d := &fakeDialer{c: &fakeClient{}}
	_, err := fakeProber(d).Probe(context.Background(), "tcp://:1234")
	if err == nil || err.Error() != `address "tcp://:1234" is not tcp://host:port` {
		t.Fatalf("err = %v", err)
	}
	if len(d.addresses) != 0 {
		t.Errorf("dialled %q, want nothing", d.addresses)
	}
}

func TestRealProbeOfAClosedPortIsUnreachable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	certs := builderstest.WriteClientCerts(t)
	ctx, cancel := context.WithTimeout(context.Background(), probeTestTimeout)
	defer cancel()
	_, err = NewClientProber(certs).Probe(ctx, "tcp://"+addr)
	if got := Classify(err); got != Unreachable {
		t.Fatalf("Classify(%v) = %s, want unreachable", err, got)
	}
	if !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("err = %v, want the connection refused", err)
	}
}

func TestRealProbeOfAServerOutsideTheCAIsRefused(t *testing.T) {
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{builderstest.SelfSigned(t)}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go acceptHandshakes(ln)
	certs := builderstest.WriteClientCerts(t)
	ctx, cancel := context.WithTimeout(context.Background(), probeTestTimeout)
	defer cancel()
	_, err = NewClientProber(certs).Probe(ctx, "tcp://"+ln.Addr().String())
	if got := Classify(err); got != Refused {
		t.Fatalf("Classify(%v) = %s, want refused", err, got)
	}
	if !strings.Contains(err.Error(), "x509: certificate signed by unknown authority") {
		t.Fatalf("err = %v, want the server certificate rejected", err)
	}
}

// acceptHandshakes runs the TLS handshake of every connection until ln
// closes.
func acceptHandshakes(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go func() {
			defer conn.Close()
			_ = conn.(*tls.Conn).Handshake()
		}()
	}
}
