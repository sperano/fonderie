# AGENTS.md

## Repository purpose

fonderie is the homelab's image build queue service: one Go binary that
keeps one FIFO queue per `(image, environment)` in Postgres, runs at most
one build per key at a time as a Kelos Task, and exposes the queues with a
way to cancel. The design is the wiki plan
`hollingsworth/plans/image-build-queue-service.md`; read it before changing
behaviour. `DEPLOYMENT.md` is the contract Hollingsworth's chart implements:
change it in the same PR as any environment variable, port, subcommand or
database change.

## Layout

| Path | |
|---|---|
| `cmd/fonderie` | `main`: the `serve` (scheduler, Task observer, tick loop, branch-head reconcile ticker, builder probes, HTTP) and `migrate` subcommands |
| `internal/config` | configuration from `FONDERIE_*` environment variables |
| `internal/catalog` | the image catalogue (`helm/kelos` `catalog.json`), typed and validated; `testdata/catalog.json` is a real rendered one |
| `internal/store` | Postgres store (pgx), embedded migrations in `migrations/NNNN_<name>.sql` |
| `internal/store/storetest` | per-test databases on `FONDERIE_TEST_DATABASE_URL` |
| `internal/queue` | the scheduler: per-key FIFO queues, the cap on running builds, coalescing, check gating, retries, cancel, restart recovery; no Kubernetes, GitHub or HTTP (`Runner`, `Heads` are interfaces) |
| `internal/queue/queuetest` | in-memory `Store` (same contract as Postgres; `internal/queue`'s suite runs on both), fake `Runner`, `Heads`, `Clock` |
| `internal/kelos` | the `queue.Runner` on Kelos Tasks (dynamic client on `kelos.dev/v1alpha2` `tasks`): the Task template, Start, Stop, ListOwned, and the Observer (informer) reporting each Task's end; `testdata/task-template.json` is composed from Hollingsworth's rendered image-build worker, `task.golden.json` its render (`go test ./internal/kelos -update` rewrites it) |
| `internal/github` | GitHub: the push webhook (`POST /webhook/github`) and its catalogue matching (Kelos' doublestar `filePatterns` over the net `before...after` comparison), the `queue.Heads`, branch heads and comparisons on the REST API, the App's read-only installation tokens (from sperano/vigie's `internal/source/github_app*.go`); `testdata/` holds push payloads |
| `internal/reconcile` | the reconcile ticker: queues each coalescing image's branch head unless its key has it pending, running or last built |
| `internal/builders` | the BuildKit builder probes: the `Prober` (mTLS `ListWorkers` on `github.com/moby/buildkit/client`, nothing else), `Classify` of its errors, and the `Monitor` keeping each platform's latest `Status` in memory and notifying on a state change; `builderstest` makes test certificates. Informational only: the scheduler never reads it |
| `internal/links` | each build's Lucarne (by Task UID) and Sillage (`/open` by Task name) links, shown in the API's builds |
| `internal/signature` | the `sha256=` HMAC-SHA256 body signatures (dispatch and webhook) |
| `internal/server` | HTTP server: `/healthz`, `/readyz`, the `/api/v1` REST API (builders included) (bearer and dispatch-signature auth), the SSE stream, the webhook route, request logging, graceful shutdown; `routes` is the route table |
| `docs/openapi.yaml` | the API's routes and JSON shapes; `internal/server`'s test fails when it and `routes` differ. Change it, and `DEPLOYMENT.md`'s "API" section, with any route |

## Development workflow

- Use the Go version declared in `go.mod`.
- Before committing, run what CI (`.github/workflows/check.yml`) runs:

  ```sh
  gofmt -l .            # prints nothing
  go vet ./...
  staticcheck ./...
  scripts/test-postgres.sh -race ./...   # go test -race ./... with a database
  ```

  `scripts/test-postgres.sh` needs `initdb` and `pg_ctl` on `PATH` (or
  `PG_BIN`); it starts a throwaway server and removes it on exit. Plain
  `go test ./...` skips the database tests, naming
  `FONDERIE_TEST_DATABASE_URL`.
- Tests live beside their package in sibling `_test.go` files. Every changed
  behaviour, branch, error path, default and message gets a test asserting
  the exact value or error kind. No sleeps, real network services or wall
  clock in assertions: inject a clock and use fakes for what is not under
  test.
- The image: `docker buildx build --platform linux/amd64,linux/arm64 .`.

## Design constraints

- The service is the scheduler, the runner (`image_build.py` in
  Hollingsworth) stays the builder: fonderie never holds the registry token,
  the pin PR token, nor chooses what a build runs; it fills only the request
  fields (image, environment, ref, request id) into the Task template it is
  given.
- Hollingsworth's catalogue is the source of truth for images; a request
  for an image or environment it lacks is refused (`catalog.Lookup`).
- Configuration is environment variables only; secrets are files named by
  `*_FILE` variables, except the BuildKit client certificate, a directory
  named by `FONDERIE_BUILDKIT_CERT_DIR`. Never log a secret, a token or the
  database URL.
- `serve` never migrates; it refuses to start on a schema behind the binary.

## Database changes

- Add a new numbered migration in `internal/store/migrations`; never rewrite
  an applied one. Keep migrations additive, safe with the previous release's
  pod still running during a rollout.
- Cover store queries and migrations with the Postgres-backed tests.

## Scope boundaries

- Deployment manifests live in Hollingsworth (`helm/fonderie`); this
  repository builds the image only.
- Tests never contact live GitHub, Kubernetes or Postgres services; the
  database tests use the disposable server.
