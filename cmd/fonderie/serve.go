package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/sperano/fonderie/internal/builders"
	"github.com/sperano/fonderie/internal/catalog"
	"github.com/sperano/fonderie/internal/config"
	"github.com/sperano/fonderie/internal/github"
	"github.com/sperano/fonderie/internal/kelos"
	"github.com/sperano/fonderie/internal/links"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/server"
	"github.com/sperano/fonderie/internal/store"
)

// deps are what serve takes from its environment: main passes the
// in-cluster client, tests a fake.
type deps struct {
	// kube returns the Kubernetes client the Tasks are created with.
	kube func() (dynamic.Interface, error)
	// listening, when set, is told the HTTP address once it listens.
	listening func(net.Addr)
	// githubAPI is GitHub's REST API URL; empty is github.APIURL.
	githubAPI string
}

// inCluster is the dynamic client of the pod's ServiceAccount.
func inCluster() (dynamic.Interface, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	return dynamic.NewForConfig(cfg)
}

// systemClock is the wall clock.
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// service is a started serve: the scheduler, its Task client and
// observer, and the GitHub reader (nil without an App).
type service struct {
	cfg   config.Config
	log   *slog.Logger
	cat   *catalog.Catalog
	tasks *kelos.Client
	sched *queue.Scheduler
	obs   *kelos.Observer
	heads *github.Heads
	// probes is nil when the builder probes are off.
	probes  *builders.Monitor
	clock   queue.Clock
	started atomic.Bool
}

func serve(ctx context.Context, getenv func(string) string, log *slog.Logger, d deps) error {
	cfg, err := config.Load(getenv)
	if err != nil {
		return err
	}
	cat, err := catalog.LoadFile(cfg.CatalogFile)
	if err != nil {
		return fmt.Errorf("%s: %w", config.EnvCatalogFile, err)
	}
	tmpl, err := kelos.LoadTemplate(cfg.TaskTemplateFile, cfg.KelosNamespace)
	if err != nil {
		return fmt.Errorf("%s: %w", config.EnvTaskTemplateFile, err)
	}
	heads, err := gitHubHeads(cfg, d)
	if err != nil {
		return err
	}
	s, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer s.Close()
	if err := s.CheckSchema(ctx); err != nil {
		return err
	}
	dyn, err := d.kube()
	if err != nil {
		return fmt.Errorf("kubernetes client: %w", err)
	}
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return err
	}
	svc := &service{cfg: cfg, log: log, cat: cat, tasks: kelos.New(dyn, cfg.KelosNamespace, tmpl),
		heads: heads, clock: systemClock{}}
	svc.sched = queue.New(s, svc.tasks, queueHeads(heads), cat, svc.clock, queue.WithBackoff(cfg.Backoff()),
		queue.WithMaxRunning(cfg.MaxRunningBuilds))
	svc.obs = svc.tasks.NewObserver(svc.sched, svc.clock, log)
	if cfg.BuilderProbesEnabled() {
		svc.probes = builders.NewMonitor(cfg.BuildKitServers, builders.NewClientProber(cfg.BuildKitCertDir, log), svc.clock, log)
	}
	log.Info("serving", "listen", ln.Addr().String())
	if d.listening != nil {
		d.listening(ln.Addr())
	}
	opts := server.Options{
		DB: s, Started: svc.started.Load, Scheduler: svc.sched, Catalog: cat,
		DispatchKeyFile: cfg.DispatchKeyFile, APITokenFile: cfg.APITokenFile, Log: log,
		Webhook: svc.webhook(),
		Links: links.Config{LucarneURL: cfg.LucarneURL, LucarneCluster: cfg.LucarneCluster,
			SillageURL: cfg.SillageURL, Namespace: cfg.KelosNamespace},
	}
	if svc.probes != nil { // never a nil *Monitor in the interface
		opts.Builders = svc.probes
	}
	srv := server.New(opts)
	if err := svc.run(ctx, srv, ln); err != nil {
		return err
	}
	log.Info("stopped")
	return nil
}

// run serves HTTP while it schedules (runBoth) and probes the builders: on
// ctx done it stops the tick loop, then the observer, then the HTTP
// server, then the probes; serve closes the store last.
func (svc *service) run(ctx context.Context, srv *server.Server, ln net.Listener) error {
	probeCtx, stopProbes := context.WithCancel(ctx)
	probed := make(chan struct{})
	go func() {
		defer close(probed)
		svc.probeLoop(probeCtx)
	}()
	defer func() {
		stopProbes()
		<-probed
	}()
	return runBoth(ctx, func(ctx context.Context) error { return srv.Serve(ctx, ln) }, svc.schedule)
}

// probeLoop probes the builders at once and every probe interval until
// ctx is done; without probes it logs that they are off and returns.
func (svc *service) probeLoop(ctx context.Context) {
	if svc.probes == nil {
		svc.log.Info("builder probes are off: no BuildKit servers are configured")
		return
	}
	ticker := time.NewTicker(svc.cfg.BuilderProbeInterval)
	defer ticker.Stop()
	svc.probes.Run(ctx, ticker.C)
}

// runBoth runs serveHTTP and schedule until ctx is done or either one
// ends, which ends the other: an HTTP failure stops schedule, and the end
// of schedule (ctx done, or its failure) stops HTTP, only then. It returns
// both errors joined.
func runBoth(ctx context.Context, serveHTTP, schedule func(context.Context) error) error {
	schedCtx, stopSchedule := context.WithCancel(ctx)
	defer stopSchedule()
	httpCtx, stopHTTP := context.WithCancel(context.WithoutCancel(ctx))
	defer stopHTTP()
	served := make(chan error, 1)
	go func() {
		err := serveHTTP(httpCtx)
		stopSchedule()
		served <- err
	}()
	err := schedule(schedCtx)
	stopHTTP()
	return errors.Join(err, <-served)
}

// schedule observes the Tasks, recovers once the observer's cache holds
// them (so a Task deleted after Recover listed it is seen deleted), then
// ticks, and runs the reconcile ticker beside, until ctx is done.
func (svc *service) schedule(ctx context.Context) error {
	obsCtx, stopObserver := context.WithCancel(context.WithoutCancel(ctx))
	observed := make(chan error, 1)
	ready := make(chan struct{})
	go func() { observed <- svc.obs.Run(obsCtx, ready) }()
	defer func() {
		stopObserver()
		<-observed
	}()
	select {
	case <-ready:
	case err := <-observed:
		observed <- err // for the deferred wait
		return fmt.Errorf("task observer: %w", err)
	case <-ctx.Done():
		return nil
	}
	if !svc.recoverBuilds(ctx) {
		return nil
	}
	reconciled := make(chan struct{})
	go func() {
		defer close(reconciled)
		svc.reconcileLoop(ctx)
	}()
	svc.tick(ctx)
	<-reconciled
	return nil
}

// recoverBuilds runs Scheduler.Recover on the Tasks found, again every tick
// interval until it succeeds, then marks the service started. False when
// ctx ended first.
func (svc *service) recoverBuilds(ctx context.Context) bool {
	for {
		err := svc.recoverOnce(ctx)
		if err == nil {
			svc.started.Store(true)
			svc.log.Info("recovered the running builds")
			return true
		}
		svc.log.Error("recovering the running builds failed", "err", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(svc.cfg.TickInterval):
		}
	}
}

func (svc *service) recoverOnce(ctx context.Context) error {
	refs, err := svc.tasks.ListOwned(ctx)
	if err != nil {
		return err
	}
	return svc.sched.Recover(ctx, refs)
}

// tick starts the due builds and fails the overdue Tasks, every tick
// interval, until ctx is done.
func (svc *service) tick(ctx context.Context) {
	ticker := time.NewTicker(svc.cfg.TickInterval)
	defer ticker.Stop()
	for {
		if err := svc.sched.Tick(ctx, svc.clock.Now()); err != nil && ctx.Err() == nil {
			svc.log.Error("tick failed", "err", err)
		}
		if err := svc.obs.CheckDeadlines(ctx); err != nil && ctx.Err() == nil {
			svc.log.Error("deadline check failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
