package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sperano/fonderie/internal/queue"
)

const testDatabaseURL = "postgres://fonderie@db/fonderie"

// env is a fake environment for Load.
type env map[string]string

func (e env) get(name string) string { return e[name] }

// writeFile creates a file with content in dir and returns its path.
func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func certDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, f := range BuildKitCertFiles {
		writeFile(t, dir, f, "pem")
	}
	return dir
}

// withRequired adds the required variables e does not set: the database
// URL, and a catalogue and a template file in a temporary directory.
func withRequired(t *testing.T, e env) env {
	t.Helper()
	dir := t.TempDir()
	defaults := env{
		EnvDatabaseURL:      testDatabaseURL,
		EnvCatalogFile:      filepath.Join(dir, "catalog.json"),
		EnvTaskTemplateFile: filepath.Join(dir, "task.json"),
	}
	for k, v := range defaults {
		if _, ok := e[k]; ok {
			continue
		}
		e[k] = v
		if k != EnvDatabaseURL {
			writeFile(t, dir, filepath.Base(v), "{}")
		}
	}
	return e
}

func TestLoadDefaults(t *testing.T) {
	e := withRequired(t, env{})
	c, err := Load(e.get)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		DatabaseURL:          testDatabaseURL,
		Listen:               ":8080",
		CatalogFile:          e[EnvCatalogFile],
		TaskTemplateFile:     e[EnvTaskTemplateFile],
		KelosNamespace:       "kelos-agents",
		ReconcileInterval:    15 * time.Minute,
		BuilderProbeInterval: time.Minute,
		TickInterval:         10 * time.Second,
		RetryBaseDelay:       time.Minute,
		RetryMaxDelay:        30 * time.Minute,
		MaxRunningBuilds:     3,
	}
	if !reflect.DeepEqual(c, want) {
		t.Fatalf("Load = %+v, want %+v", c, want)
	}
	if c.BuilderProbesEnabled() || c.GitHubAppEnabled() {
		t.Fatal("probes or App enabled without their variables")
	}
}

func TestLoadEveryVariable(t *testing.T) {
	dir := t.TempDir()
	certs := certDir(t)
	e := env{
		EnvDatabaseURL:             testDatabaseURL,
		EnvListen:                  "127.0.0.1:9000",
		EnvCatalogFile:             writeFile(t, dir, "catalog.json", "{}"),
		EnvTaskTemplateFile:        writeFile(t, dir, "task.json", "{}"),
		EnvKelosNamespace:          "agents",
		EnvDispatchKeyFile:         writeFile(t, dir, "dispatch", "k"),
		EnvWebhookSecretFile:       writeFile(t, dir, "webhook", "s"),
		EnvAPITokenFile:            writeFile(t, dir, "token", "t"),
		EnvGitHubAppID:             "12",
		EnvGitHubAppInstallationID: "34",
		EnvGitHubAppPrivateKeyFile: writeFile(t, dir, "app.pem", "key"),
		EnvReconcileInterval:       "5m",
		EnvBuildKitServers:         `{"linux/amd64":"tcp://bk-amd64:1234","linux/arm64":"tcp://10.0.0.2:1234"}`,
		EnvBuildKitCertDir:         certs,
		EnvBuilderProbeInterval:    "30s",
		EnvTickInterval:            "2s",
		EnvRetryBaseDelay:          "20s",
		EnvRetryMaxDelay:           "20s",
		EnvMaxRunningBuilds:        "5",
	}
	c, err := Load(e.get)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		DatabaseURL:             testDatabaseURL,
		Listen:                  "127.0.0.1:9000",
		CatalogFile:             e[EnvCatalogFile],
		TaskTemplateFile:        e[EnvTaskTemplateFile],
		KelosNamespace:          "agents",
		DispatchKeyFile:         e[EnvDispatchKeyFile],
		WebhookSecretFile:       e[EnvWebhookSecretFile],
		APITokenFile:            e[EnvAPITokenFile],
		GitHubAppID:             12,
		GitHubAppInstallationID: 34,
		GitHubAppPrivateKeyFile: e[EnvGitHubAppPrivateKeyFile],
		ReconcileInterval:       5 * time.Minute,
		BuildKitServers:         map[string]string{"linux/amd64": "tcp://bk-amd64:1234", "linux/arm64": "tcp://10.0.0.2:1234"},
		BuildKitCertDir:         certs,
		BuilderProbeInterval:    30 * time.Second,
		TickInterval:            2 * time.Second,
		RetryBaseDelay:          20 * time.Second,
		RetryMaxDelay:           20 * time.Second,
		MaxRunningBuilds:        5,
	}
	if !reflect.DeepEqual(c, want) {
		t.Fatalf("Load =\n%+v\nwant\n%+v", c, want)
	}
	if !c.BuilderProbesEnabled() || !c.GitHubAppEnabled() {
		t.Fatal("probes or App disabled with their variables set")
	}
}

// loadError runs Load on e (withRequired adding what e lacks) and returns
// its error text.
func loadError(t *testing.T, e env) string {
	t.Helper()
	_, err := Load(withRequired(t, e).get)
	if err == nil {
		t.Fatal("Load succeeded, want an error")
	}
	return err.Error()
}

func TestLoadRequiresTheDatabaseURL(t *testing.T) {
	got := loadError(t, env{EnvDatabaseURL: ""})
	if got != "FONDERIE_DATABASE_URL is required" {
		t.Fatalf("err = %q", got)
	}
}

func TestLoadRefusesInvalidValues(t *testing.T) {
	dir := t.TempDir()
	empty := writeFile(t, dir, "empty", "")
	missing := filepath.Join(dir, "missing")
	cases := []struct {
		name string
		env  env
		want string
	}{
		{"listen without port", env{EnvListen: "localhost"}, `FONDERIE_LISTEN: "localhost" is not host:port`},
		{"listen bad port", env{EnvListen: ":http"}, `FONDERIE_LISTEN: ":http" has no valid port`},
		{"listen port too big", env{EnvListen: ":70000"}, `FONDERIE_LISTEN: ":70000" has no valid port`},
		{"listen signed port", env{EnvListen: ":+8080"}, `FONDERIE_LISTEN: ":+8080" has no valid port`},
		{"namespace", env{EnvKelosNamespace: "Kelos_Agents"}, `FONDERIE_KELOS_NAMESPACE: "Kelos_Agents" is not a namespace name`},
		{"catalogue missing", env{EnvCatalogFile: missing}, "FONDERIE_CATALOG_FILE: " + missing + " does not exist"},
		{"template empty", env{EnvTaskTemplateFile: empty}, "FONDERIE_TASK_TEMPLATE_FILE: " + empty + " is empty"},
		{"dispatch key a directory", env{EnvDispatchKeyFile: dir}, "FONDERIE_DISPATCH_KEY_FILE: " + dir + " is not a regular file"},
		{"webhook secret empty", env{EnvWebhookSecretFile: empty}, "FONDERIE_WEBHOOK_SECRET_FILE: " + empty + " is empty"},
		{"api token missing", env{EnvAPITokenFile: missing}, "FONDERIE_API_TOKEN_FILE: " + missing + " does not exist"},
		{"reconcile not a duration", env{EnvReconcileInterval: "often"}, `FONDERIE_RECONCILE_INTERVAL: "often" is not a positive duration (such as 15m)`},
		{"reconcile zero", env{EnvReconcileInterval: "0s"}, `FONDERIE_RECONCILE_INTERVAL: "0s" is not a positive duration (such as 15m)`},
		{"catalogue unset", env{EnvCatalogFile: ""}, "FONDERIE_CATALOG_FILE is required"},
		{"template unset", env{EnvTaskTemplateFile: ""}, "FONDERIE_TASK_TEMPLATE_FILE is required"},
		{"tick not a duration", env{EnvTickInterval: "fast"}, `FONDERIE_TICK_INTERVAL: "fast" is not a positive duration (such as 15m)`},
		{"tick zero", env{EnvTickInterval: "0s"}, `FONDERIE_TICK_INTERVAL: "0s" is not a positive duration (such as 15m)`},
		{"probe negative", env{EnvBuilderProbeInterval: "-1m"}, `FONDERIE_BUILDER_PROBE_INTERVAL: "-1m" is not a positive duration (such as 15m)`},
		{"retry base zero", env{EnvRetryBaseDelay: "0s"}, `FONDERIE_RETRY_BASE_DELAY: "0s" is not a positive duration (such as 15m)`},
		{"retry max not a duration", env{EnvRetryMaxDelay: "later"}, `FONDERIE_RETRY_MAX_DELAY: "later" is not a positive duration (such as 15m)`},
		{"retry max below base", env{EnvRetryBaseDelay: "2m", EnvRetryMaxDelay: "1m"}, `FONDERIE_RETRY_MAX_DELAY (1m0s) is below FONDERIE_RETRY_BASE_DELAY (2m0s)`},
		{"max running zero", env{EnvMaxRunningBuilds: "0"}, `FONDERIE_MAX_RUNNING_BUILDS: "0" is not a positive integer`},
		{"max running negative", env{EnvMaxRunningBuilds: "-2"}, `FONDERIE_MAX_RUNNING_BUILDS: "-2" is not a positive integer`},
		{"max running not a number", env{EnvMaxRunningBuilds: "many"}, `FONDERIE_MAX_RUNNING_BUILDS: "many" is not a positive integer`},
		{"retry max below the default base", env{EnvRetryMaxDelay: "30s"}, `FONDERIE_RETRY_MAX_DELAY (30s) is below FONDERIE_RETRY_BASE_DELAY (1m0s)`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := loadError(t, tc.env); got != tc.want {
				t.Fatalf("err = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLoadReportsEveryProblem(t *testing.T) {
	got := loadError(t, env{EnvDatabaseURL: "", EnvListen: "x", EnvReconcileInterval: "y"})
	want := strings.Join([]string{
		"FONDERIE_DATABASE_URL is required",
		`FONDERIE_LISTEN: "x" is not host:port`,
		`FONDERIE_RECONCILE_INTERVAL: "y" is not a positive duration (such as 15m)`,
	}, "\n")
	if got != want {
		t.Fatalf("err =\n%s\nwant\n%s", got, want)
	}
}

func TestLoadGitHubApp(t *testing.T) {
	key := writeFile(t, t.TempDir(), "app.pem", "key")
	cases := []struct {
		name string
		env  env
		want string
	}{
		{"id only", env{EnvGitHubAppID: "1"},
			"FONDERIE_GITHUB_APP_ID set without FONDERIE_GITHUB_APP_INSTALLATION_ID, FONDERIE_GITHUB_APP_PRIVATE_KEY_FILE: set them together or not at all"},
		{"key missing", env{EnvGitHubAppID: "1", EnvGitHubAppInstallationID: "2"},
			"FONDERIE_GITHUB_APP_ID, FONDERIE_GITHUB_APP_INSTALLATION_ID set without FONDERIE_GITHUB_APP_PRIVATE_KEY_FILE: set them together or not at all"},
		{"ids not numbers", env{EnvGitHubAppID: "x", EnvGitHubAppInstallationID: "0", EnvGitHubAppPrivateKeyFile: key},
			"FONDERIE_GITHUB_APP_ID: \"x\" is not a positive integer\nFONDERIE_GITHUB_APP_INSTALLATION_ID: \"0\" is not a positive integer"},
		{"key file missing", env{EnvGitHubAppID: "1", EnvGitHubAppInstallationID: "2", EnvGitHubAppPrivateKeyFile: key + ".absent"},
			"FONDERIE_GITHUB_APP_PRIVATE_KEY_FILE: " + key + ".absent does not exist"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := loadError(t, tc.env); got != tc.want {
				t.Fatalf("err = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLoadBuildKitPairNamesTheMissingVariable(t *testing.T) {
	cases := []struct {
		name string
		env  env
		want string
	}{
		{"servers without dir", env{EnvBuildKitServers: `{"linux/amd64":"tcp://bk:1234"}`},
			"FONDERIE_BUILDKIT_SERVERS set without FONDERIE_BUILDKIT_CERT_DIR: set them together or not at all"},
		{"dir without servers", env{EnvBuildKitCertDir: certDir(t)},
			"FONDERIE_BUILDKIT_CERT_DIR set without FONDERIE_BUILDKIT_SERVERS: set them together or not at all"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := loadError(t, tc.env); got != tc.want {
				t.Fatalf("err = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLoadBuildKitServers(t *testing.T) {
	certs := certDir(t)
	cases := []struct{ servers, want string }{
		{`[]`, "FONDERIE_BUILDKIT_SERVERS: not a JSON object of platform to tcp://host:port"},
		{`null`, "FONDERIE_BUILDKIT_SERVERS: not a JSON object of platform to tcp://host:port"},
		{`{"linux/amd64": 1}`, "FONDERIE_BUILDKIT_SERVERS: not a JSON object of platform to tcp://host:port"},
		{`{}`, "FONDERIE_BUILDKIT_SERVERS: no servers"},
		{`{"linux/s390x":"tcp://bk:1234"}`, `FONDERIE_BUILDKIT_SERVERS: platform "linux/s390x" is neither linux/amd64 nor linux/arm64`},
		{`{"linux/amd64":"https://bk:1234"}`, `FONDERIE_BUILDKIT_SERVERS: linux/amd64 address "https://bk:1234" is not tcp://host:port`},
		{`{"linux/amd64":"tcp://bk"}`, `FONDERIE_BUILDKIT_SERVERS: linux/amd64 address "tcp://bk" is not tcp://host:port`},
		{`{"linux/amd64":"tcp://:1234"}`, `FONDERIE_BUILDKIT_SERVERS: linux/amd64 address "tcp://:1234" is not tcp://host:port`},
		{`{"linux/amd64":"tcp://bk:0"}`, `FONDERIE_BUILDKIT_SERVERS: linux/amd64 address "tcp://bk:0" is not tcp://host:port`},
		{`{"linux/amd64":"tcp://bk:1234/x"}`, `FONDERIE_BUILDKIT_SERVERS: linux/amd64 address "tcp://bk:1234/x" is not tcp://host:port`},
		{`{"linux/amd64":"tcp://user@bk:1234"}`, `FONDERIE_BUILDKIT_SERVERS: linux/amd64 address "tcp://user@bk:1234" is not tcp://host:port`},
		{`{"linux/amd64":"tcp://bk:1234?x=1"}`, `FONDERIE_BUILDKIT_SERVERS: linux/amd64 address "tcp://bk:1234?x=1" is not tcp://host:port`},
		{`{"linux/amd64":"tcp://bk:1234?"}`, `FONDERIE_BUILDKIT_SERVERS: linux/amd64 address "tcp://bk:1234?" is not tcp://host:port`},
		{`{"linux/amd64":"tcp://bk:1234#f"}`, `FONDERIE_BUILDKIT_SERVERS: linux/amd64 address "tcp://bk:1234#f" is not tcp://host:port`},
		{`{"linux/amd64":"tcp://bk:+1234"}`, `FONDERIE_BUILDKIT_SERVERS: linux/amd64 address "tcp://bk:+1234" is not tcp://host:port`},
		{`{"linux/arm64":"tcp://a","linux/amd64":"tcp://b"}`,
			"FONDERIE_BUILDKIT_SERVERS: linux/amd64 address \"tcp://b\" is not tcp://host:port\nFONDERIE_BUILDKIT_SERVERS: linux/arm64 address \"tcp://a\" is not tcp://host:port"},
	}
	for _, tc := range cases {
		t.Run(tc.servers, func(t *testing.T) {
			got := loadError(t, env{EnvBuildKitServers: tc.servers, EnvBuildKitCertDir: certs})
			if got != tc.want {
				t.Fatalf("err = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLoadBuildKitCertDir(t *testing.T) {
	const servers = `{"linux/amd64":"tcp://bk:1234"}`
	notDir := writeFile(t, t.TempDir(), "file", "x")
	partial := t.TempDir()
	writeFile(t, partial, "ca.crt", "pem")
	writeFile(t, partial, "tls.crt", "")
	cases := []struct{ name, dir, want string }{
		{"absent", filepath.Join(partial, "absent"), "FONDERIE_BUILDKIT_CERT_DIR: " + filepath.Join(partial, "absent") + " is not a directory"},
		{"a file", notDir, "FONDERIE_BUILDKIT_CERT_DIR: " + notDir + " is not a directory"},
		{"files missing or empty", partial,
			"FONDERIE_BUILDKIT_CERT_DIR: " + filepath.Join(partial, "tls.crt") + " is empty\n" +
				"FONDERIE_BUILDKIT_CERT_DIR: " + filepath.Join(partial, "tls.key") + " does not exist"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := loadError(t, env{EnvBuildKitServers: servers, EnvBuildKitCertDir: tc.dir})
			if got != tc.want {
				t.Fatalf("err = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestBackoffCarriesTheRetryDelays(t *testing.T) {
	c := Config{RetryBaseDelay: 20 * time.Second, RetryMaxDelay: time.Hour}
	if got, want := c.Backoff(), (queue.Backoff{Base: 20 * time.Second, Max: time.Hour}); got != want {
		t.Fatalf("Backoff = %+v, want %+v", got, want)
	}
}
