package builders

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var t0 = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

const (
	amd64Addr = "tcp://bk-amd64:1234"
	arm64Addr = "tcp://bk-arm64:1234"
	// waitTimeout bounds a wait for something the test caused.
	waitTimeout = 10 * time.Second
)

var servers = map[string]string{"linux/arm64": arm64Addr, "linux/amd64": amd64Addr}

// clock is a clock the test moves.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// result is a fake probe's answer.
type result struct {
	workers int
	err     error
}

// prober answers each address with its result; an address set to block
// waits for the probe's context to end and returns its error.
type prober struct {
	mu        sync.Mutex
	results   map[string]result
	block     map[string]bool
	deadlines map[string]time.Duration
}

func newProber() *prober {
	return &prober{results: map[string]result{
		amd64Addr: {workers: 1}, arm64Addr: {workers: 2},
	}, block: map[string]bool{}, deadlines: map[string]time.Duration{}}
}

func (p *prober) set(address string, r result) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.results[address] = r
}

func (p *prober) Probe(ctx context.Context, address string) (int, error) {
	p.mu.Lock()
	r, block := p.results[address], p.block[address]
	if d, ok := ctx.Deadline(); ok {
		p.deadlines[address] = time.Until(d)
	}
	p.mu.Unlock()
	if block {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return r.workers, r.err
}

type harness struct {
	m      *Monitor
	clock  *clock
	prober *prober
	logs   *bytes.Buffer
}

func newHarness() *harness {
	h := &harness{clock: &clock{now: t0}, prober: newProber(), logs: &bytes.Buffer{}}
	h.m = NewMonitor(servers, h.prober, h.clock, slog.New(slog.NewTextHandler(h.logs, nil)))
	return h
}

// pending reports whether ch holds a signal, consuming it.
func pending(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestSnapshotIsEmptyBeforeTheFirstRound(t *testing.T) {
	got := newHarness().m.Snapshot()
	if got == nil || len(got) != 0 {
		t.Fatalf("Snapshot = %#v, want an empty non-nil slice", got)
	}
}

func TestFirstRoundFillsEveryPlatformSorted(t *testing.T) {
	h := newHarness()
	changed, stop := h.m.Subscribe()
	defer stop()
	h.m.ProbeAll(context.Background())
	want := []Status{
		{Platform: "linux/amd64", Address: amd64Addr, State: Healthy, Workers: 1, CheckedAt: t0, Since: t0},
		{Platform: "linux/arm64", Address: arm64Addr, State: Healthy, Workers: 2, CheckedAt: t0, Since: t0},
	}
	assertStatuses(t, h.m.Snapshot(), want)
	if !pending(changed) {
		t.Error("no signal after the first round")
	}
	for _, line := range []string{`level=INFO msg="builder linux/amd64: healthy"`, `level=INFO msg="builder linux/arm64: healthy"`} {
		if !strings.Contains(h.logs.String(), line) {
			t.Errorf("logs %q lack %s", h.logs.String(), line)
		}
	}
}

func TestAFlipUpdatesSinceAndNotifiesOnce(t *testing.T) {
	h := newHarness()
	h.m.ProbeAll(context.Background())
	changed, stop := h.m.Subscribe()
	defer stop()
	h.clock.advance(time.Minute)
	h.prober.set(arm64Addr, result{err: status.Error(codes.Unavailable, "connection refused")})
	h.m.ProbeAll(context.Background())
	t1 := t0.Add(time.Minute)
	want := []Status{
		{Platform: "linux/amd64", Address: amd64Addr, State: Healthy, Workers: 1, CheckedAt: t1, Since: t0},
		{Platform: "linux/arm64", Address: arm64Addr, State: Unreachable, CheckedAt: t1, Since: t1,
			Error: "rpc error: code = Unavailable desc = connection refused"},
	}
	assertStatuses(t, h.m.Snapshot(), want)
	if !pending(changed) {
		t.Fatal("no signal after the flip")
	}
	if pending(changed) {
		t.Fatal("a second signal after one flip")
	}
	wantLog := `level=WARN msg="builder linux/arm64: healthy -> unreachable: rpc error: code = Unavailable desc = connection refused"`
	if !strings.Contains(h.logs.String(), wantLog) {
		t.Errorf("logs %q lack %s", h.logs.String(), wantLog)
	}
}

func TestARecoveryIsLoggedAtInfo(t *testing.T) {
	h := newHarness()
	h.prober.set(arm64Addr, result{err: errors.New("unexpected EOF")})
	h.m.ProbeAll(context.Background())
	h.prober.set(arm64Addr, result{workers: 2})
	h.m.ProbeAll(context.Background())
	want := `level=INFO msg="builder linux/arm64: unreachable -> healthy" platform=linux/arm64 address=tcp://bk-arm64:1234 state=healthy workers=2` + "\n"
	if !strings.HasSuffix(h.logs.String(), want) {
		t.Errorf("logs %q do not end with %s", h.logs.String(), want)
	}
}

func TestAnUnhealthyFirstProbeIsLoggedAtWarnWithoutAPreviousState(t *testing.T) {
	h := newHarness()
	h.prober.set(arm64Addr, result{err: errors.New("unexpected EOF")})
	h.m.ProbeAll(context.Background())
	want := `level=WARN msg="builder linux/arm64: unreachable: unexpected EOF" platform=linux/arm64 address=tcp://bk-arm64:1234 state=unreachable workers=0 err="unexpected EOF"` + "\n"
	if !strings.Contains(h.logs.String(), want) {
		t.Errorf("logs %q lack %s", h.logs.String(), want)
	}
}

func TestIdenticalProbesKeepSinceAndNotifyNothing(t *testing.T) {
	h := newHarness()
	h.prober.set(arm64Addr, result{err: errors.New("x509: certificate signed by unknown authority")})
	h.m.ProbeAll(context.Background())
	changed, stop := h.m.Subscribe()
	defer stop()
	for range 2 {
		h.clock.advance(time.Minute)
		h.m.ProbeAll(context.Background())
	}
	t2 := t0.Add(2 * time.Minute)
	want := []Status{
		{Platform: "linux/amd64", Address: amd64Addr, State: Healthy, Workers: 1, CheckedAt: t2, Since: t0},
		{Platform: "linux/arm64", Address: arm64Addr, State: Refused, CheckedAt: t2, Since: t0,
			Error: "x509: certificate signed by unknown authority"},
	}
	assertStatuses(t, h.m.Snapshot(), want)
	if pending(changed) {
		t.Fatal("a signal without a change of state")
	}
}

func TestAProbePastTheTimeoutIsUnreachable(t *testing.T) {
	h := newHarness()
	h.prober.block[amd64Addr] = true
	// The fake waits for the probe's own deadline, so keep it short.
	h.m.timeout = time.Millisecond
	h.m.ProbeAll(context.Background())
	got := h.m.Snapshot()
	if got[0].State != Unreachable || got[0].Error != context.DeadlineExceeded.Error() {
		t.Fatalf("amd64 = %+v, want unreachable on the deadline", got[0])
	}
	if got[1].State != Healthy {
		t.Fatalf("arm64 = %+v, want healthy", got[1])
	}
}

func TestEveryProbeRunsUnderTheProbeTimeout(t *testing.T) {
	h := newHarness()
	h.m.ProbeAll(context.Background())
	for _, addr := range []string{amd64Addr, arm64Addr} {
		if d, ok := h.prober.deadlines[addr]; !ok || d <= 0 || d > ProbeTimeout {
			t.Errorf("%s probed with %v left (deadline set: %v), want within %v", addr, d, ok, ProbeTimeout)
		}
	}
}

func TestARoundCutShortRecordsNothing(t *testing.T) {
	h := newHarness()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	h.m.ProbeAll(ctx)
	if got := h.m.Snapshot(); len(got) != 0 {
		t.Fatalf("Snapshot = %+v after a cancelled round, want empty", got)
	}
}

func TestUnsubscribedChannelsGetNoSignal(t *testing.T) {
	h := newHarness()
	changed, stop := h.m.Subscribe()
	stop()
	h.m.ProbeAll(context.Background())
	if pending(changed) {
		t.Fatal("a signal after unsubscribing")
	}
}

func TestRunProbesAtOnceThenAtEveryTick(t *testing.T) {
	h := newHarness()
	changed, stop := h.m.Subscribe()
	defer stop()
	tick := make(chan time.Time)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.m.Run(ctx, tick)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	waitSignal(t, changed)
	h.prober.set(amd64Addr, result{err: errors.New("unexpected EOF")})
	tick <- t0
	waitSignal(t, changed)
	if got := h.m.Snapshot()[0]; got.State != Unreachable || got.Error != "unexpected EOF" {
		t.Errorf("amd64 = %+v after the tick, want unreachable", got)
	}
}

func waitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(waitTimeout):
		t.Fatal("no signal")
	}
}

func assertStatuses(t *testing.T, got, want []Status) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("statuses %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("status %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// blockingHandler is a slog handler whose Handle reports it was entered,
// then blocks until release is closed.
type blockingHandler struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (h *blockingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *blockingHandler) Handle(context.Context, slog.Record) error {
	h.once.Do(func() { close(h.entered) })
	<-h.release
	return nil
}

func (h *blockingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *blockingHandler) WithGroup(string) slog.Handler      { return h }

func TestASlowLogDoesNotHoldUpSnapshot(t *testing.T) {
	logger := &blockingHandler{entered: make(chan struct{}), release: make(chan struct{})}
	m := NewMonitor(servers, newProber(), &clock{now: t0}, slog.New(logger))
	probed := make(chan struct{})
	go func() {
		defer close(probed)
		m.ProbeAll(context.Background())
	}()
	t.Cleanup(func() {
		close(logger.release)
		<-probed
	})
	waitSignal(t, logger.entered)
	snap := make(chan []Status, 1)
	go func() { snap <- m.Snapshot() }()
	select {
	case got := <-snap:
		assertStatuses(t, got, []Status{
			{Platform: "linux/amd64", Address: amd64Addr, State: Healthy, Workers: 1, CheckedAt: t0, Since: t0},
			{Platform: "linux/arm64", Address: arm64Addr, State: Healthy, Workers: 2, CheckedAt: t0, Since: t0},
		})
	case <-time.After(waitTimeout):
		t.Fatal("Snapshot blocked while a change was being logged")
	}
}
