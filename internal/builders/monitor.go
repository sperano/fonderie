package builders

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
)

// ProbeTimeout bounds one probe: past it, the builder is unreachable.
const ProbeTimeout = 10 * time.Second

// Clock tells the time: the wall clock in main, a fake in tests.
type Clock interface {
	Now() time.Time
}

// Status is a builder's latest probe.
type Status struct {
	Platform string
	Address  string
	State    State
	Workers  int
	// CheckedAt is when the latest probe started; Since when State began.
	CheckedAt time.Time
	Since     time.Time
	// Error is the probe's error; empty when Healthy.
	Error string
}

// Monitor probes every builder at every tick and keeps the latest Status
// of each in memory only: a restart re-probes within one interval.
type Monitor struct {
	servers map[string]string
	prober  Prober
	clock   Clock
	log     *slog.Logger
	// timeout bounds each probe; ProbeTimeout but in tests.
	timeout time.Duration

	mu       sync.Mutex
	statuses map[string]Status
	subs     map[chan struct{}]struct{}
}

// NewMonitor returns a monitor of servers (platform to address), probing
// with prober and stamping the statuses with clock.
func NewMonitor(servers map[string]string, prober Prober, clock Clock, log *slog.Logger) *Monitor {
	return &Monitor{servers: servers, prober: prober, clock: clock, log: log, timeout: ProbeTimeout,
		statuses: map[string]Status{}, subs: map[chan struct{}]struct{}{}}
}

// Run probes at once, then at every tick, until ctx is done.
func (m *Monitor) Run(ctx context.Context, tick <-chan time.Time) {
	for {
		m.ProbeAll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick:
		}
	}
}

// ProbeAll probes every builder in parallel, each under the probe timeout,
// and records the results once all are in. A round cut short by ctx
// records nothing: its errors say nothing about the builders.
func (m *Monitor) ProbeAll(ctx context.Context) {
	now := m.clock.Now()
	results := make([]Status, 0, len(m.servers))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for platform, address := range m.servers {
		wg.Go(func() {
			st := m.probe(ctx, platform, address, now)
			mu.Lock()
			defer mu.Unlock()
			results = append(results, st)
		})
	}
	wg.Wait()
	if ctx.Err() != nil {
		return
	}
	m.record(results)
}

func (m *Monitor) probe(ctx context.Context, platform, address string, now time.Time) Status {
	probeCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	workers, err := m.prober.Probe(probeCtx, address)
	st := Status{Platform: platform, Address: address, State: Classify(err), CheckedAt: now}
	if err != nil {
		st.Error = err.Error()
	} else {
		st.Workers = workers
	}
	return st
}

// change is a builder's change of state; prev is zero on its first probe.
type change struct {
	prev, st Status
	known    bool
}

// record stores results, keeping Since while a builder's state holds,
// notifies the subscribers once if a state changed, then logs each change
// outside mu, so a slow log never holds up a Snapshot.
func (m *Monitor) record(results []Status) {
	slices.SortFunc(results, func(a, b Status) int { return strings.Compare(a.Platform, b.Platform) })
	for _, c := range m.store(results) {
		m.logChange(c)
	}
}

// store records results under mu and returns the changes of state.
func (m *Monitor) store(results []Status) []change {
	m.mu.Lock()
	defer m.mu.Unlock()
	var changes []change
	for _, st := range results {
		prev, known := m.statuses[st.Platform]
		if known && prev.State == st.State {
			st.Since = prev.Since
		} else {
			st.Since = st.CheckedAt
			changes = append(changes, change{prev: prev, st: st, known: known})
		}
		m.statuses[st.Platform] = st
	}
	if len(changes) > 0 {
		m.notify()
	}
	return changes
}

// logChange logs a builder's new state: never the certificate.
func (m *Monitor) logChange(c change) {
	st := c.st
	msg := "builder " + st.Platform + ": "
	if c.known {
		msg += string(c.prev.State) + " -> "
	}
	msg += string(st.State)
	attrs := []any{"platform", st.Platform, "address", st.Address, "state", st.State, "workers", st.Workers}
	if st.Error != "" {
		msg += ": " + st.Error
		attrs = append(attrs, "err", st.Error)
	}
	level := slog.LevelInfo
	if st.State != Healthy {
		level = slog.LevelWarn
	}
	m.log.Log(context.Background(), level, msg, attrs...)
}

// notify signals every subscriber; the caller holds mu.
func (m *Monitor) notify() {
	for ch := range m.subs {
		select {
		case ch <- struct{}{}:
		default: // a signal is already pending
		}
	}
}

// Snapshot returns the latest status of every builder probed so far,
// sorted by platform: empty, not nil, before the first round ends.
func (m *Monitor) Snapshot() []Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Status, 0, len(m.statuses))
	for _, st := range m.statuses {
		out = append(out, st)
	}
	slices.SortFunc(out, func(a, b Status) int { return strings.Compare(a.Platform, b.Platform) })
	return out
}

// Subscribe returns a channel that receives a signal when a builder's
// state changes (not at every probe), and the func ending the
// subscription. The channel holds one signal: changes made while one is
// pending fold into it. It is never closed.
func (m *Monitor) Subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subs[ch] = struct{}{}
	return ch, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		delete(m.subs, ch)
	}
}
