// Command fonderie is the image build queue service. Subcommands:
//
//	fonderie migrate   apply the database migrations, then exit
//	fonderie serve     serve the HTTP API (the schema must be migrated)
//
// Configuration comes from environment variables only (DEPLOYMENT.md).
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/sperano/fonderie/internal/config"
	"github.com/sperano/fonderie/internal/server"
	"github.com/sperano/fonderie/internal/store"
)

const usage = "usage: fonderie serve|migrate"

// Exit codes.
const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stderr)
	stop()
	os.Exit(code)
}

// run executes one subcommand and returns the process exit code; logs go
// to stderr as JSON.
func run(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer) int {
	if len(args) != 1 {
		fmt.Fprintln(stderr, usage)
		return exitUsage
	}
	log := slog.New(slog.NewJSONHandler(stderr, nil))
	var err error
	switch args[0] {
	case "migrate":
		err = migrate(ctx, getenv, log)
	case "serve":
		err = serve(ctx, getenv, log)
	default:
		fmt.Fprintln(stderr, usage)
		return exitUsage
	}
	if err != nil {
		log.Error(args[0]+" failed", "err", err)
		return exitFailure
	}
	return exitOK
}

// migrate needs only the database URL, so its Job mounts nothing else.
func migrate(ctx context.Context, getenv func(string) string, log *slog.Logger) error {
	url := getenv(config.EnvDatabaseURL)
	if url == "" {
		return fmt.Errorf("%s is required", config.EnvDatabaseURL)
	}
	s, err := store.Open(ctx, url)
	if err != nil {
		return err
	}
	defer s.Close()
	n, err := s.Migrate(ctx)
	if err != nil {
		return err
	}
	log.Info("migrations applied", "applied", n, "version", store.LatestVersion())
	return nil
}

func serve(ctx context.Context, getenv func(string) string, log *slog.Logger) error {
	cfg, err := config.Load(getenv)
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
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return err
	}
	log.Info("serving", "listen", ln.Addr().String())
	if err := server.New(s, log).Serve(ctx, ln); err != nil {
		return err
	}
	log.Info("stopped")
	return nil
}
