package builders

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	controlapi "github.com/moby/buildkit/api/services/control"
	apitypes "github.com/moby/buildkit/api/types"
	"github.com/moby/buildkit/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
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
		{"tls alert", errors.New("remote error: tls: unknown certificate authority"), Refused},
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
	files     []tlsFiles
}

func (d *fakeDialer) dial(_ context.Context, address string, files tlsFiles) (workerLister, error) {
	d.addresses = append(d.addresses, address)
	d.files = append(d.files, files)
	if d.err != nil {
		return nil, d.err
	}
	return d.c, nil
}

func fakeProber(d *fakeDialer, logs *bytes.Buffer) *ClientProber {
	return &ClientProber{certDir: "/certs", dial: d.dial, log: slog.New(slog.NewTextHandler(logs, nil))}
}

func TestProbeCallsListWorkersThenCloseOnly(t *testing.T) {
	d := &fakeDialer{c: &fakeClient{workers: 2}}
	n, err := fakeProber(d, &bytes.Buffer{}).Probe(context.Background(), "tcp://bk-amd64:1234")
	if err != nil || n != 2 {
		t.Fatalf("Probe = %d, %v; want 2, nil", n, err)
	}
	if want := []string{"tcp://bk-amd64:1234"}; !slices.Equal(d.addresses, want) {
		t.Errorf("dialled %q, want %q", d.addresses, want)
	}
	want := []tlsFiles{{ServerName: "bk-amd64", CA: "/certs/ca.crt", Cert: "/certs/tls.crt", Key: "/certs/tls.key"}}
	if !slices.Equal(d.files, want) {
		t.Errorf("dialled with %+v, want %+v", d.files, want)
	}
	if want := []string{"ListWorkers(0 options)", "Close"}; !slices.Equal(d.c.calls, want) {
		t.Errorf("calls %q, want %q", d.c.calls, want)
	}
}

func TestProbeClosesTheClientAfterAFailure(t *testing.T) {
	listErr := status.Error(codes.Unavailable, "down")
	d := &fakeDialer{c: &fakeClient{listErr: listErr, closeErr: errors.New("close failed too")}}
	_, err := fakeProber(d, &bytes.Buffer{}).Probe(context.Background(), "tcp://bk:1234")
	if !errors.Is(err, listErr) {
		t.Fatalf("err = %v, want the ListWorkers error", err)
	}
	if want := []string{"ListWorkers(0 options)", "Close"}; !slices.Equal(d.c.calls, want) {
		t.Errorf("calls %q, want %q", d.c.calls, want)
	}
}

func TestProbeLogsACloseFailureAndKeepsTheWorkers(t *testing.T) {
	d := &fakeDialer{c: &fakeClient{workers: 1, closeErr: errors.New("close failed")}}
	logs := &bytes.Buffer{}
	n, err := fakeProber(d, logs).Probe(context.Background(), "tcp://bk:1234")
	if err != nil || n != 1 {
		t.Fatalf("Probe = %d, %v; want 1, nil", n, err)
	}
	want := `level=WARN msg="closing the BuildKit client" address=tcp://bk:1234 err="close failed"`
	if !strings.Contains(logs.String(), want) {
		t.Errorf("logs %q lack %s", logs.String(), want)
	}
}

func TestProbeReturnsADialFailure(t *testing.T) {
	dialErr := errors.New("bad credentials")
	d := &fakeDialer{c: &fakeClient{}, err: dialErr}
	_, err := fakeProber(d, &bytes.Buffer{}).Probe(context.Background(), "tcp://bk:1234")
	if !errors.Is(err, dialErr) {
		t.Fatalf("err = %v, want the dial error", err)
	}
	if len(d.c.calls) != 0 {
		t.Errorf("calls %q after a failed dial, want none", d.c.calls)
	}
}

func TestProbeRefusesAnAddressWithoutAHost(t *testing.T) {
	d := &fakeDialer{c: &fakeClient{}}
	_, err := fakeProber(d, &bytes.Buffer{}).Probe(context.Background(), "tcp://:1234")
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
	_, err = NewClientProber(certs, slog.New(slog.DiscardHandler)).Probe(ctx, "tcp://"+addr)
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
	_, err = NewClientProber(certs, slog.New(slog.DiscardHandler)).Probe(ctx, "tcp://"+ln.Addr().String())
	if got := Classify(err); got != Refused {
		t.Fatalf("Classify(%v) = %s, want refused", err, got)
	}
	if !strings.Contains(err.Error(), "x509: certificate signed by unknown authority") {
		t.Fatalf("err = %v, want the server certificate rejected", err)
	}
}

// workerCount is the number of workers the fake BuildKit server lists.
const workerCount = 3

// controlServer is a BuildKit server answering ListWorkers only.
type controlServer struct {
	controlapi.UnimplementedControlServer
}

func (controlServer) ListWorkers(context.Context, *controlapi.ListWorkersRequest) (*controlapi.ListWorkersResponse, error) {
	resp := &controlapi.ListWorkersResponse{}
	for i := range workerCount {
		resp.Record = append(resp.Record, &apitypes.WorkerRecord{ID: fmt.Sprintf("w%d", i)})
	}
	return resp, nil
}

// serveBuildKit serves controlServer over cfg on 127.0.0.1 and returns
// its tcp:// address.
func serveBuildKit(t *testing.T, cfg *tls.Config) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)))
	controlapi.RegisterControlServer(srv, controlServer{})
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		srv.Stop()
		<-served
	})
	return "tcp://" + ln.Addr().String()
}

// TestRealProbeOfAPoolServerIsHealthy completes the mTLS handshake with a
// server the pool CA signed that requires a client certificate the CA
// signed: dropping either the CA or the client certificate fails it.
func TestRealProbeOfAPoolServerIsHealthy(t *testing.T) {
	pool := builderstest.WritePool(t)
	addr := serveBuildKit(t, pool.ServerConfig(t))
	ctx, cancel := context.WithTimeout(context.Background(), probeTestTimeout)
	defer cancel()
	n, err := NewClientProber(pool.Dir, slog.New(slog.DiscardHandler)).Probe(ctx, addr)
	if err != nil || n != workerCount {
		t.Fatalf("Probe = %d, %v; want %d, nil", n, err, workerCount)
	}
}

// refusalProbes is how many probes TestRealProbeOfAServerRefusingTheClientIsRefused
// makes: in TLS 1.3 about one in a few hundred came back as a broken pipe.
const refusalProbes = 50

// TestRealProbeOfAServerRefusingTheClientIsRefused serves a pool server
// that trusts another CA for its clients: every probe fails the handshake
// on the server's alert.
func TestRealProbeOfAServerRefusingTheClientIsRefused(t *testing.T) {
	pool := builderstest.WritePool(t)
	cfg := pool.ServerConfig(t)
	cfg.ClientCAs = x509.NewCertPool()
	cfg.ClientCAs.AddCert(builderstest.WritePool(t).CA)
	addr := serveBuildKit(t, cfg)
	prober := NewClientProber(pool.Dir, slog.New(slog.DiscardHandler))
	for i := range refusalProbes {
		ctx, cancel := context.WithTimeout(context.Background(), probeTestTimeout)
		_, err := prober.Probe(ctx, addr)
		cancel()
		if got := Classify(err); got != Refused {
			t.Fatalf("probe %d: Classify(%v) = %s, want refused", i, err, got)
		}
		if !strings.Contains(err.Error(), "remote error: tls: unknown certificate authority") {
			t.Fatalf("probe %d: err = %v, want the server's unknown certificate authority alert", i, err)
		}
	}
}

// TestRealProbeSpeaksTLS12Only is refused by a pool server requiring TLS
// 1.3: the probe never negotiates it.
func TestRealProbeSpeaksTLS12Only(t *testing.T) {
	pool := builderstest.WritePool(t)
	cfg := pool.ServerConfig(t)
	cfg.MinVersion = tls.VersionTLS13
	addr := serveBuildKit(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), probeTestTimeout)
	defer cancel()
	_, err := NewClientProber(pool.Dir, slog.New(slog.DiscardHandler)).Probe(ctx, addr)
	if got := Classify(err); got != Refused {
		t.Fatalf("Classify(%v) = %s, want refused", err, got)
	}
	if !strings.Contains(err.Error(), "remote error: tls: protocol version not supported") {
		t.Fatalf("err = %v, want the protocol version refused", err)
	}
}

// TestRealProbeVerifiesTheServerName probes a pool server, whose
// certificate names 127.0.0.1 only, as localhost.
func TestRealProbeVerifiesTheServerName(t *testing.T) {
	pool := builderstest.WritePool(t)
	addr := strings.Replace(serveBuildKit(t, pool.ServerConfig(t)), "127.0.0.1", "localhost", 1)
	ctx, cancel := context.WithTimeout(context.Background(), probeTestTimeout)
	defer cancel()
	_, err := NewClientProber(pool.Dir, slog.New(slog.DiscardHandler)).Probe(ctx, addr)
	if got := Classify(err); got != Refused {
		t.Fatalf("Classify(%v) = %s, want refused", err, got)
	}
	if !strings.Contains(err.Error(), "x509: certificate is not valid for any names, but wanted to match localhost") {
		t.Fatalf("err = %v, want the server name rejected", err)
	}
}

func TestProbeTLSConfigFailures(t *testing.T) {
	pool := builderstest.WritePool(t)
	notPEM := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(notPEM, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	valid := tlsFiles{ServerName: "bk", CA: filepath.Join(pool.Dir, caFile),
		Cert: filepath.Join(pool.Dir, certFile), Key: filepath.Join(pool.Dir, keyFile)}
	missing := filepath.Join(pool.Dir, "missing")
	tests := []struct {
		name   string
		edit   func(*tlsFiles)
		want   string
		wantIs error
	}{
		{"missing CA", func(f *tlsFiles) { f.CA = missing }, "reading the CA certificate: ", fs.ErrNotExist},
		{"CA without a certificate", func(f *tlsFiles) { f.CA = notPEM }, "no certificate in the CA file " + notPEM, nil},
		{"missing key", func(f *tlsFiles) { f.Key = missing }, "loading the client certificate: ", fs.ErrNotExist},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			files := valid
			tt.edit(&files)
			_, err := probeTLSConfig(files)
			if err == nil || !strings.HasPrefix(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if tt.wantIs != nil && !errors.Is(err, tt.wantIs) {
				t.Fatalf("err = %v, want %v", err, tt.wantIs)
			}
		})
	}
}

func TestProbeTLSConfigPinsTLS12(t *testing.T) {
	pool := builderstest.WritePool(t)
	cfg, err := probeTLSConfig(tlsFiles{ServerName: "bk", CA: filepath.Join(pool.Dir, caFile),
		Cert: filepath.Join(pool.Dir, certFile), Key: filepath.Join(pool.Dir, keyFile)})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MinVersion != tls.VersionTLS12 || cfg.MaxVersion != tls.VersionTLS12 || cfg.ServerName != "bk" ||
		len(cfg.Certificates) != 1 {
		t.Fatalf("config = versions %x-%x, server name %q, %d certificates; want TLS 1.2 only, bk, 1",
			cfg.MinVersion, cfg.MaxVersion, cfg.ServerName, len(cfg.Certificates))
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
