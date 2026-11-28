# Deployment contract

What a deployment of fonderie (Hollingsworth `helm/fonderie`) must provide.
One image (`Dockerfile`), one binary, two subcommands chosen by the
container's first argument. Nothing here is deployed by this repository.

## Subcommands

| Subcommand | Runs as | Needs | Does |
|---|---|---|---|
| `fonderie migrate` | Job before each rollout (Argo CD PreSync) | `FONDERIE_DATABASE_URL` only | applies the embedded migrations the database lacks, then exits 0 |
| `fonderie serve` | Deployment, one replica | every variable below that the release uses, the RBAC below | runs the build queue (Kelos Tasks) and serves HTTP; applies **no** migration |

`migrate` takes a Postgres advisory lock for the whole run and applies each
migration in its own transaction with its `schema_migrations` row, so
concurrent or interrupted runs are safe and a migrated database is a no-op.
Migrations are additive.

`serve` exits 1 at start when the database's schema version is behind the
binary's, logging ``database schema is behind: it is at version N, this
binary needs M: run `fonderie migrate` first``. A schema ahead of the binary (a newer
release migrated it) is accepted, so the old pod keeps serving during a
rollout.

Exit codes: 0 success, 1 failure (logged as JSON on stderr with the cause),
2 usage (no or an unknown subcommand). On SIGTERM `serve` stops its tick
loop (a Task being created is still recorded or deleted, within 30 s), then
its Task watch, then stops accepting HTTP, lets in-flight requests finish for up
to 10 s, closes the database and exits 0, or 1 when the 10 s limit cuts
them off: keep `terminationGracePeriodSeconds` above 40 s. The HTTP server
failing stops the scheduler the same way, and the Task watch failing to
start stops HTTP; `serve` then exits 1. Each create, get, delete and list
of a Task is bounded to 30 s; the Task watch is not.

At start `serve` watches the Tasks it owns and, once the watch holds them,
lists them and reconciles the `running` builds with them (a build whose
Task is gone is failed, `task lost`), retrying every
`FONDERIE_TICK_INTERVAL` while the Kubernetes API or the database refuses;
only then does `/readyz` answer 200. It then ticks.

## Ports and probes

| Port | Path | |
|---|---|---|
| `8080` (`FONDERIE_LISTEN`) | `GET /healthz` | 200 `ok` while the process runs: the liveness probe |
| | `GET /readyz` | 503 `starting` until the running builds are reconciled with the Tasks (above); then 200 `ok` when the database answers `SELECT 1` within 2 s, else 503 `database unavailable` (the cause is logged, not returned): the readiness probe |

No other endpoint exists yet; the API (`/api/v1/...`) comes with the later
releases on the same port.

## Environment

Configuration comes from environment variables only. An empty value counts
as unset. A secret is always a file (a mounted Secret) named by a `*_FILE`
variable, never a value. `serve` checks every variable at start and exits
1 listing every problem, each naming its variable; a file a variable names
must exist and be a non-empty regular file. The catalogue and the Task
template are then read and validated; the other files are not read yet.

| Variable | Default | |
|---|---|---|
| `FONDERIE_DATABASE_URL` | required | Postgres URL (`postgres://fonderie:...@host/fonderie?sslmode=...`). Never logged |
| `FONDERIE_LISTEN` | `:8080` | `host:port` the HTTP server listens on |
| `FONDERIE_CATALOG_FILE` | required | the image catalogue: `helm/kelos`' `catalog.json` (`imageBuilds.images` as JSON), the same data the runner reads at `/opt/image-build-runner/catalog.json` |
| `FONDERIE_TASK_TEMPLATE_FILE` | required | the Kelos Task template a build is submitted from (below) |
| `FONDERIE_KELOS_NAMESPACE` | `kelos-agents` | namespace of the build Tasks |
| `FONDERIE_TICK_INTERVAL` | `10s` | period of the scheduler's tick: start the due builds, fail the Tasks past their deadline (a Go duration, positive) |
| `FONDERIE_DISPATCH_KEY_FILE` | unset | the `image-build` dispatch key (`X-Kelos-Signature-256` of `POST /api/v1/builds`) |
| `FONDERIE_WEBHOOK_SECRET_FILE` | unset | the GitHub repository webhook secret (`X-Hub-Signature-256` of mirrored `push` deliveries) |
| `FONDERIE_API_TOKEN_FILE` | unset | bearer token of the read and cancel endpoints (held by vigie) |
| `FONDERIE_GITHUB_APP_ID` | unset | the GitHub App's id (a positive integer) |
| `FONDERIE_GITHUB_APP_INSTALLATION_ID` | unset | its installation id (a positive integer) |
| `FONDERIE_GITHUB_APP_PRIVATE_KEY_FILE` | unset | its private key (PEM). The three App variables are set together or not at all |
| `FONDERIE_RECONCILE_INTERVAL` | `15m` | period of the branch-head reconcile ticker (a Go duration, positive) |
| `FONDERIE_BUILDKIT_SERVERS` | unset | builder probes: JSON object of platform (`linux/amd64`, `linux/arm64`) to `tcp://host:port`, the addresses the runner gets as `IMAGE_BUILD_BUILDKIT_SERVERS` |
| `FONDERIE_BUILDKIT_CERT_DIR` | unset | directory holding the publish pool client certificate: `ca.crt`, `tls.crt`, `tls.key` (each non-empty) |
| `FONDERIE_BUILDER_PROBE_INTERVAL` | `1m` | period of the builder probes (a Go duration, positive) |

`FONDERIE_BUILDKIT_SERVERS` and `FONDERIE_BUILDKIT_CERT_DIR` are set
together (probes on) or both left unset (probes off); one without the other
is a start-up error naming the missing one.

This release uses `FONDERIE_DATABASE_URL`, `FONDERIE_LISTEN`,
`FONDERIE_CATALOG_FILE`, `FONDERIE_TASK_TEMPLATE_FILE`,
`FONDERIE_KELOS_NAMESPACE` and `FONDERIE_TICK_INTERVAL`; the others are
already parsed and validated so the chart can be written against this
contract. Until the GitHub client comes, a build gated on required checks
waits (`GitHub check runs are not read by this release`). `migrate` reads `FONDERIE_DATABASE_URL` only, so its Job
needs no other mount.

## Task template

`FONDERIE_TASK_TEMPLATE_FILE` is the whole Task object as JSON, rendered by
Hollingsworth: image, ServiceAccount, mounts, Secrets, the
`image-build-runner` profile labels, `ttlSecondsAfterFinished`. fonderie
chooses none of it. The file is a Go `text/template` whose only fields are
`{{.Request}}` (the build id), `{{.Image}}`, `{{.Environment}}`, `{{.Ref}}`
(the commit SHA when known, else the requested ref) and `{{.Attempt}}`; the
strings are escaped for JSON, so they go between quotes. `serve` exits 1
at start unless a sample render is a `kelos.dev/v1alpha2` `Task` with a
`spec.worker` object and a positive integer
`spec.worker.podOverrides.activeDeadlineSeconds` (at most 9223371436, so
it plus 10 minutes fits a Go duration), without `metadata.name`,
`generateName`, a `fonderie.spe.quebec/` label, or a namespace other than
`FONDERIE_KELOS_NAMESPACE`.

To each Task fonderie adds only:

- `metadata.name`: `image-build-<image>-<build id>-<hash>`, lowercase,
  where `<hash>` is the first 8 hex digits of the SHA-256 of
  `<image>\0<build id>\0<attempt>`, so two builds, or two attempts of one,
  never share a name through the dashes their image and id may hold; cut
  to 63 characters by shortening the image, so the build id and the hash
  stay whole;
- `metadata.namespace`: `FONDERIE_KELOS_NAMESPACE`;
- labels `fonderie.spe.quebec/build: <build id>`,
  `fonderie.spe.quebec/image: <image>`, `fonderie.spe.quebec/attempt:
  <attempt>`; the template's labels are kept.

The end of a build is read from its Task: when it reaches `Succeeded` or
`Failed`, the runner's result JSON in `status.results.result`
(`image_build.py`'s output markers) is the build's result. An ended Task
with no result, or one still saying `running`, fails the build (`no
result`); a Task deleted before it ended, other than by a cancel, fails it
(`task deleted`); a Task still not ended `activeDeadlineSeconds` plus 10
minutes after its creation fails it (`deadline`) and is deleted.

## RBAC

The ServiceAccount of `serve` needs, in `FONDERIE_KELOS_NAMESPACE` only, a
Role with `create`, `get`, `list`, `watch` and `delete` on `tasks` of the
`kelos.dev` API group, and nothing else: no pods, no logs, no Secrets. The
Tasks then pass the admission policy as the template's profile allows.
`migrate` needs none.

## Database

One database `fonderie` and one login role `fonderie` that owns its schema
(it runs the DDL of `migrate` and the queries of `serve`); no other role is
needed. Tables: `schema_migrations` (applied versions) and `builds` (the
queues and their history).

## Image

`scratch`, the static binary at `/fonderie` (the entrypoint; the subcommand
is the container's args), the CA bundle at
`/etc/ssl/certs/ca-certificates.crt`, `USER 65532:65532` (numeric, for
`runAsNonRoot`), `linux/amd64` and `linux/arm64`. The root filesystem can be
read-only: fonderie writes no file.
