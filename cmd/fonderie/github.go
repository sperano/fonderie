package main

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/sperano/fonderie/internal/config"
	"github.com/sperano/fonderie/internal/github"
	"github.com/sperano/fonderie/internal/queue"
	"github.com/sperano/fonderie/internal/reconcile"
)

// errNoGitHubApp answers every check-run read when no GitHub App is
// configured: a build gated on required checks waits with it.
var errNoGitHubApp = errors.New("no GitHub App is configured: check runs are not read")

// errNoGitHubAppFiles answers every push's changed files when no GitHub
// App is configured: the webhook queues every image of the push's branch.
var errNoGitHubAppFiles = errors.New("no GitHub App is configured: changed files are not read")

type noHeads struct{}

func (noHeads) Checks(context.Context, string, string) ([]queue.CheckRun, error) {
	return nil, errNoGitHubApp
}

func (noHeads) ChangedFiles(context.Context, string, string, string) ([]string, error) {
	return nil, errNoGitHubAppFiles
}

// gitHubHeads is the GitHub reader of the App cfg configures, its tokens
// minted from d.githubAPI (github.APIURL when empty); nil without an App.
// A key file that is not an RSA key stops serve.
func gitHubHeads(cfg config.Config, d deps) (*github.Heads, error) {
	if !cfg.GitHubAppEnabled() {
		return nil, nil
	}
	app, err := github.LoadApp(cfg.GitHubAppID, cfg.GitHubAppInstallationID, cfg.GitHubAppPrivateKeyFile)
	if err != nil {
		return nil, err
	}
	api := d.githubAPI
	if api == "" {
		api = github.APIURL
	}
	client := &http.Client{Timeout: github.HTTPTimeout}
	tokens := github.NewTokens(api, app, client, time.Now)
	return github.NewHeads(github.NewClient(api, client, tokens.Token)), nil
}

// queueHeads is what the scheduler reads check runs through.
func queueHeads(h *github.Heads) queue.Heads {
	if h == nil {
		return noHeads{}
	}
	return h
}

// reconcileLoop runs the reconcile ticker until ctx is done, and returns
// once it stopped; without an App (heads nil) it logs that it is off and
// returns.
func (svc *service) reconcileLoop(ctx context.Context) {
	if svc.heads == nil {
		svc.log.Warn("branch-head reconcile is off: no GitHub App is configured")
		return
	}
	ticker := time.NewTicker(svc.cfg.ReconcileInterval)
	defer ticker.Stop()
	r := &reconcile.Reconciler{Heads: svc.heads, Queue: svc.sched, Catalog: svc.cat, Log: svc.log}
	r.Run(ctx, ticker.C)
}

// webhook is the push webhook over the scheduler, comparing commits with
// the App (without one, every comparison fails).
func (svc *service) webhook() *github.Webhook {
	var files github.Comparer = noHeads{}
	if svc.heads != nil {
		files = svc.heads
	}
	return &github.Webhook{SecretFile: svc.cfg.WebhookSecretFile, Catalog: svc.cat, Queue: svc.sched,
		Files: files, Log: svc.log}
}
