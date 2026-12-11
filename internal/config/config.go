// Package config reads fonderie's configuration from environment variables
// only; DEPLOYMENT.md documents every one. Load collects every problem it
// finds, each naming its variable, so a misconfigured deployment is fixed
// in one round.
package config

import (
	"errors"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/sperano/fonderie/internal/queue"
)

// The environment variables, as DEPLOYMENT.md lists them.
const (
	EnvDatabaseURL             = "FONDERIE_DATABASE_URL"
	EnvListen                  = "FONDERIE_LISTEN"
	EnvCatalogFile             = "FONDERIE_CATALOG_FILE"
	EnvTaskTemplateFile        = "FONDERIE_TASK_TEMPLATE_FILE"
	EnvKelosNamespace          = "FONDERIE_KELOS_NAMESPACE"
	EnvDispatchKeyFile         = "FONDERIE_DISPATCH_KEY_FILE"
	EnvWebhookSecretFile       = "FONDERIE_WEBHOOK_SECRET_FILE"
	EnvAPITokenFile            = "FONDERIE_API_TOKEN_FILE"
	EnvGitHubAppID             = "FONDERIE_GITHUB_APP_ID"
	EnvGitHubAppInstallationID = "FONDERIE_GITHUB_APP_INSTALLATION_ID"
	EnvGitHubAppPrivateKeyFile = "FONDERIE_GITHUB_APP_PRIVATE_KEY_FILE"
	EnvReconcileInterval       = "FONDERIE_RECONCILE_INTERVAL"
	EnvBuildKitServers         = "FONDERIE_BUILDKIT_SERVERS"
	EnvBuildKitCertDir         = "FONDERIE_BUILDKIT_CERT_DIR"
	EnvBuilderProbeInterval    = "FONDERIE_BUILDER_PROBE_INTERVAL"
	EnvTickInterval            = "FONDERIE_TICK_INTERVAL"
	EnvLucarneURL              = "FONDERIE_LUCARNE_URL"
	EnvLucarneCluster          = "FONDERIE_LUCARNE_CLUSTER"
	EnvSillageURL              = "FONDERIE_SILLAGE_URL"
	EnvRetryBaseDelay          = "FONDERIE_RETRY_BASE_DELAY"
	EnvRetryMaxDelay           = "FONDERIE_RETRY_MAX_DELAY"
	EnvMaxRunningBuilds        = "FONDERIE_MAX_RUNNING_BUILDS"
)

// The defaults of the optional variables.
const (
	DefaultListen               = ":8080"
	DefaultKelosNamespace       = "kelos-agents"
	DefaultReconcileInterval    = 15 * time.Minute
	DefaultBuilderProbeInterval = time.Minute
	DefaultTickInterval         = 10 * time.Second
	DefaultRetryBaseDelay       = queue.DefaultRetryBaseDelay
	DefaultRetryMaxDelay        = queue.DefaultRetryMaxDelay
	DefaultMaxRunningBuilds     = queue.DefaultMaxRunning
)

// maxPort is the highest TCP port.
const maxPort = 65535

// namespacePattern is a Kubernetes namespace name (an RFC 1123 label).
var namespacePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// Config is the validated configuration. A file field holds the path; the
// file was checked to exist and be non-empty, not read.
type Config struct {
	DatabaseURL       string
	Listen            string
	CatalogFile       string
	TaskTemplateFile  string
	KelosNamespace    string
	DispatchKeyFile   string
	WebhookSecretFile string
	APITokenFile      string
	// Zero and empty when the App is not configured.
	GitHubAppID             int64
	GitHubAppInstallationID int64
	GitHubAppPrivateKeyFile string
	ReconcileInterval       time.Duration
	// BuildKitServers maps a platform (linux/amd64) to its tcp://host:port
	// address; nil, with BuildKitCertDir empty, when the probes are off.
	BuildKitServers      map[string]string
	BuildKitCertDir      string
	BuilderProbeInterval time.Duration
	// TickInterval is the period of the scheduler's tick: starting due
	// builds and failing the Tasks past their deadline.
	TickInterval time.Duration
	// LucarneURL and SillageURL are the base URLs of the builds' links,
	// without a trailing slash; empty turns a link off. LucarneCluster is
	// set with LucarneURL.
	LucarneURL     string
	LucarneCluster string
	SillageURL     string
	// RetryBaseDelay and RetryMaxDelay are the retry backoff of a failed
	// branch-head build (queue.Backoff); RetryMaxDelay is at least
	// RetryBaseDelay.
	RetryBaseDelay time.Duration
	RetryMaxDelay  time.Duration
	// MaxRunningBuilds is how many builds run at once, across every
	// image and environment; positive.
	MaxRunningBuilds int
}

// BuilderProbesEnabled reports whether the BuildKit servers are configured.
func (c Config) BuilderProbesEnabled() bool { return len(c.BuildKitServers) > 0 }

// GitHubAppEnabled reports whether the GitHub App is configured.
func (c Config) GitHubAppEnabled() bool { return c.GitHubAppID != 0 }

// Load reads the configuration through getenv (os.Getenv in main). An
// empty value counts as unset.
func Load(getenv func(string) string) (Config, error) {
	var errs []error
	note := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}
	c := Config{
		DatabaseURL:    getenv(EnvDatabaseURL),
		Listen:         withDefault(getenv(EnvListen), DefaultListen),
		KelosNamespace: withDefault(getenv(EnvKelosNamespace), DefaultKelosNamespace),
	}
	if c.DatabaseURL == "" {
		note(fmt.Errorf("%s is required", EnvDatabaseURL))
	}
	note(checkListen(c.Listen))
	if !namespacePattern.MatchString(c.KelosNamespace) {
		note(fmt.Errorf("%s: %q is not a namespace name", EnvKelosNamespace, c.KelosNamespace))
	}
	c.CatalogFile = requiredFile(getenv, EnvCatalogFile, note)
	c.TaskTemplateFile = requiredFile(getenv, EnvTaskTemplateFile, note)
	c.DispatchKeyFile = optionalFile(getenv, EnvDispatchKeyFile, note)
	c.WebhookSecretFile = optionalFile(getenv, EnvWebhookSecretFile, note)
	c.APITokenFile = optionalFile(getenv, EnvAPITokenFile, note)
	note(c.loadGitHubApp(getenv))
	c.ReconcileInterval = interval(getenv, EnvReconcileInterval, DefaultReconcileInterval, note)
	c.BuilderProbeInterval = interval(getenv, EnvBuilderProbeInterval, DefaultBuilderProbeInterval, note)
	c.TickInterval = interval(getenv, EnvTickInterval, DefaultTickInterval, note)
	note(c.loadBuildKit(getenv))
	note(c.loadLinks(getenv))
	note(c.loadRetry(getenv))
	c.MaxRunningBuilds = positiveInt(getenv, EnvMaxRunningBuilds, DefaultMaxRunningBuilds, note)
	return c, errors.Join(errs...)
}

func withDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func checkListen(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s: %q is not host:port", EnvListen, addr)
	}
	if n, err := strconv.Atoi(port); err != nil || !allDigits(port) || n > maxPort {
		return fmt.Errorf("%s: %q has no valid port", EnvListen, addr)
	}
	return nil
}

// allDigits reports whether s is a non-empty run of ASCII digits: Atoi also
// takes a sign, which no port has.
func allDigits(s string) bool {
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return s != ""
}

// optionalFile returns the path a variable names, after checking the file.
func optionalFile(getenv func(string) string, name string, note func(error)) string {
	path := getenv(name)
	if path != "" {
		note(checkFile(name, path))
	}
	return path
}

// requiredFile is optionalFile for a variable that must be set.
func requiredFile(getenv func(string) string, name string, note func(error)) string {
	if getenv(name) == "" {
		note(fmt.Errorf("%s is required", name))
	}
	return optionalFile(getenv, name, note)
}

func interval(getenv func(string) string, name string, def time.Duration, note func(error)) time.Duration {
	v := getenv(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		note(fmt.Errorf("%s: %q is not a positive duration (such as 15m)", name, v))
		return def
	}
	return d
}

// positiveInt reads a positive decimal integer, def when unset.
func positiveInt(getenv func(string) string, name string, def int, note func(error)) int {
	v := getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		note(fmt.Errorf("%s: %q is not a positive integer", name, v))
		return def
	}
	return n
}

// loadRetry reads the retry delays: each a positive duration, the maximum
// not below the base.
func (c *Config) loadRetry(getenv func(string) string) error {
	var errs []error
	note := func(err error) { errs = append(errs, err) }
	c.RetryBaseDelay = interval(getenv, EnvRetryBaseDelay, DefaultRetryBaseDelay, note)
	c.RetryMaxDelay = interval(getenv, EnvRetryMaxDelay, DefaultRetryMaxDelay, note)
	if len(errs) == 0 && c.RetryMaxDelay < c.RetryBaseDelay {
		note(fmt.Errorf("%s (%s) is below %s (%s)", EnvRetryMaxDelay, c.RetryMaxDelay,
			EnvRetryBaseDelay, c.RetryBaseDelay))
	}
	return errors.Join(errs...)
}

// Backoff is the scheduler's retry backoff.
func (c Config) Backoff() queue.Backoff {
	return queue.Backoff{Base: c.RetryBaseDelay, Max: c.RetryMaxDelay}
}

// loadGitHubApp reads the App's three variables: all set or none.
func (c *Config) loadGitHubApp(getenv func(string) string) error {
	names := []string{EnvGitHubAppID, EnvGitHubAppInstallationID, EnvGitHubAppPrivateKeyFile}
	if err := allOrNone(getenv, names...); err != nil {
		return err
	}
	if getenv(EnvGitHubAppID) == "" {
		return nil
	}
	var errs []error
	var err error
	if c.GitHubAppID, err = positiveID(getenv, EnvGitHubAppID); err != nil {
		errs = append(errs, err)
	}
	if c.GitHubAppInstallationID, err = positiveID(getenv, EnvGitHubAppInstallationID); err != nil {
		errs = append(errs, err)
	}
	c.GitHubAppPrivateKeyFile = getenv(EnvGitHubAppPrivateKeyFile)
	errs = append(errs, checkFile(EnvGitHubAppPrivateKeyFile, c.GitHubAppPrivateKeyFile))
	return errors.Join(errs...)
}

func positiveID(getenv func(string) string, name string) (int64, error) {
	v := getenv(name)
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s: %q is not a positive integer", name, v)
	}
	return n, nil
}

// allOrNone fails, naming the unset variables, when only some are set.
func allOrNone(getenv func(string) string, names ...string) error {
	var set, unset []string
	for _, n := range names {
		if getenv(n) == "" {
			unset = append(unset, n)
		} else {
			set = append(set, n)
		}
	}
	if len(set) == 0 || len(unset) == 0 {
		return nil
	}
	return fmt.Errorf("%s set without %s: set them together or not at all",
		strings.Join(set, ", "), strings.Join(unset, ", "))
}
