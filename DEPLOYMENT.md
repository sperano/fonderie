# Deployment contract

What a deployment of fonderie (Hollingsworth `helm/fonderie`) must provide.
One image (`Dockerfile`), one binary, two subcommands chosen by the
container's first argument. Nothing here is deployed by this repository.

## Subcommands

| Subcommand | Runs as | Needs | Does |
|---|---|---|---|
| `fonderie migrate` | Job before each rollout (Argo CD PreSync) | `FONDERIE_DATABASE_URL` only | applies the embedded migrations the database lacks, then exits 0 |
| `fonderie serve` | Deployment, one replica | every variable below that the release uses | serves HTTP; applies **no** migration |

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
2 usage (no or an unknown subcommand). On SIGTERM `serve` stops accepting,
lets in-flight requests finish for up to 10 s and exits 0, or 1 when the
10 s limit cuts them off: keep
`terminationGracePeriodSeconds` above that.

## Ports and probes

| Port | Path | |
|---|---|---|
| `8080` (`FONDERIE_LISTEN`) | `GET /healthz` | 200 `ok` while the process runs: the liveness probe |
| | `GET /readyz` | 200 `ok` when the database answers `SELECT 1` within 2 s, else 503 `database unavailable` (the cause is logged, not returned): the readiness probe |

No other endpoint exists yet; the API (`/api/v1/...`) comes with the later
releases on the same port.

## Environment

Configuration comes from environment variables only. An empty value counts
as unset. A secret is always a file (a mounted Secret) named by a `*_FILE`
variable, never a value. `serve` checks every variable at start and exits
1 listing every problem, each naming its variable; a file a variable names
must exist and be a non-empty regular file (it is not read yet).

| Variable | Default | |
|---|---|---|
| `FONDERIE_DATABASE_URL` | required | Postgres URL (`postgres://fonderie:...@host/fonderie?sslmode=...`). Never logged |
| `FONDERIE_LISTEN` | `:8080` | `host:port` the HTTP server listens on |
| `FONDERIE_CATALOG_FILE` | unset | the image catalogue: `helm/kelos`' `catalog.json` (`imageBuilds.images` as JSON), the same data the runner reads at `/opt/image-build-runner/catalog.json` |
| `FONDERIE_TASK_TEMPLATE_FILE` | unset | the Kelos Task template (JSON) a build is submitted from |
| `FONDERIE_KELOS_NAMESPACE` | `kelos-agents` | namespace of the build Tasks |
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

This release uses only `FONDERIE_DATABASE_URL` and `FONDERIE_LISTEN`; the
others are already parsed and validated so the chart can be written against
this contract. `migrate` reads `FONDERIE_DATABASE_URL` only, so its Job
needs no other mount.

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
