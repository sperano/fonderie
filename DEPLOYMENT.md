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
2 usage (no or an unknown subcommand). On SIGTERM `serve` cancels the
builder probes at once (a probe round in flight records nothing; it waits
for them to end before closing the database), stops its tick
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
only then does `/readyz` answer 200. It then ticks, and runs the branch-head
reconcile (below) once at once and every `FONDERIE_RECONCILE_INTERVAL`.
From the start, beside all this, it probes the builders ("Builder
probes", below), when configured.

## Ports and probes

| Port | Path | |
|---|---|---|
| `8080` (`FONDERIE_LISTEN`) | `GET /healthz` | 200 `ok` while the process runs: the liveness probe |
| | `GET /readyz` | 503 `starting` until the running builds are reconciled with the Tasks (above); then 200 `ok` when the database answers `SELECT 1` within 2 s, else 503 `database unavailable` (the cause is logged, not returned): the readiness probe |

The API (`/api/v1/...`) and the GitHub webhook (`POST /webhook/github`),
both below, are served on the same port.

## Environment

Configuration comes from environment variables only. An empty value counts
as unset. A secret is always a file (a mounted Secret) named by a `*_FILE`
variable, never a value; the one exception is the BuildKit client
certificate, a mounted Secret directory named by
`FONDERIE_BUILDKIT_CERT_DIR`. `serve` checks every variable at start and exits
1 listing every problem, each naming its variable; a file a variable names
must exist and be a non-empty regular file. The catalogue and the Task
template are then read and validated, and so is the App's private key;
the dispatch key, API token and webhook secret files are read per request
(below).

| Variable | Default | |
|---|---|---|
| `FONDERIE_DATABASE_URL` | required | Postgres URL (`postgres://fonderie:...@host/fonderie?sslmode=...`). Never logged |
| `FONDERIE_LISTEN` | `:8080` | `host:port` the HTTP server listens on |
| `FONDERIE_CATALOG_FILE` | required | the image catalogue: `helm/kelos`' `catalog.json` (`imageBuilds.images` as JSON), the same data the runner reads at `/opt/image-build-runner/catalog.json` |
| `FONDERIE_TASK_TEMPLATE_FILE` | required | the Kelos Task template a build is submitted from (below) |
| `FONDERIE_KELOS_NAMESPACE` | `kelos-agents` | namespace of the build Tasks |
| `FONDERIE_TICK_INTERVAL` | `10s` | period of the scheduler's tick: start the due builds, fail the Tasks past their deadline (a Go duration, positive) |
| `FONDERIE_DISPATCH_KEY_FILE` | unset | the `image-build` dispatch key (`X-Kelos-Signature-256` of `POST /api/v1/builds`); unset, no signature is accepted |
| `FONDERIE_WEBHOOK_SECRET_FILE` | unset | the GitHub repository webhook secret (`X-Hub-Signature-256` of the `push` deliveries the Kelos webhook proxy mirrors to `POST /webhook/github`); unset, every delivery is refused (403 with a signature, 401 without one) |
| `FONDERIE_API_TOKEN_FILE` | unset | bearer token of the API (held by vigie); unset, no bearer is accepted |
| `FONDERIE_GITHUB_APP_ID` | unset | the GitHub App's id (a positive integer) |
| `FONDERIE_GITHUB_APP_INSTALLATION_ID` | unset | its installation id (a positive integer) |
| `FONDERIE_GITHUB_APP_PRIVATE_KEY_FILE` | unset | its private key (PEM: PKCS#1 `RSA PRIVATE KEY`, as GitHub generates it, or PKCS#8 `PRIVATE KEY`), read once at start. The three App variables are set together or not at all; without them no check run or branch head is read (below) |
| `FONDERIE_RECONCILE_INTERVAL` | `15m` | period of the branch-head reconcile ticker (a Go duration, positive) |
| `FONDERIE_BUILDKIT_SERVERS` | unset | builder probes: JSON object of platform (`linux/amd64`, `linux/arm64`) to `tcp://host:port`, the addresses the runner gets as `IMAGE_BUILD_BUILDKIT_SERVERS` |
| `FONDERIE_BUILDKIT_CERT_DIR` | unset | directory holding the publish pool client certificate: `ca.crt`, `tls.crt`, `tls.key` (each non-empty) |
| `FONDERIE_BUILDER_PROBE_INTERVAL` | `1m` | period of the builder probes (a Go duration, positive) |
| `FONDERIE_LUCARNE_URL` | unset | Lucarne's base URL (`https://lucarne.spe.quebec`): each build's `links.lucarne` (below); unset, none |
| `FONDERIE_LUCARNE_CLUSTER` | unset | the cluster name Lucarne serves (its `cluster`, a DNS label), set with `FONDERIE_LUCARNE_URL` |
| `FONDERIE_SILLAGE_URL` | unset | Sillage's base URL (`https://sillage.spe.quebec`): each build's `links.sillage` (below); unset, none |
| `FONDERIE_RETRY_BASE_DELAY` | `1m` | how long a failed branch-head build waits before its second attempt; each later attempt waits twice the one before (a Go duration, positive) |
| `FONDERIE_RETRY_MAX_DELAY` | `30m` | the longest wait before a retry, a registry's requested delay included (a Go duration, positive, not below `FONDERIE_RETRY_BASE_DELAY`); a GitHub rate limit's wait for its reset is capped at 2 hours instead ("Retries", below) |
| `FONDERIE_MAX_RUNNING_BUILDS` | `3` | how many builds run at once across every image and environment (a positive integer); the others stay queued (below) |

**Running builds.** At most `FONDERIE_MAX_RUNNING_BUILDS` builds run at
once, besides the one-per-image-and-environment rule, so a merge that
touches many images does not start them all together. When a slot frees,
the next tick starts the first ready build of the image and environment
whose oldest pending build is the oldest; a build waiting on its required
checks does not take a slot. While every slot is taken, a tick reads no
check runs and the pending builds stay as they are. Lowering the variable
stops no running build: no new one starts until fewer than it run.

**Retries.** A failed `branch-head` build is queued again for the same
SHA at `attempt + 1`, up to its image's `onPush.maxAttempts`; its last
failure is `failed` with the reason `retry-exhausted`. A `manual` build is
never retried, and a failed build is not retried when a newer head of its
branch is already pending. The retry waits, as its `notBefore` (stored, so
a restart keeps it), `FONDERIE_RETRY_BASE_DELAY` after attempt 1, doubled
for each later attempt, never more than `FONDERIE_RETRY_MAX_DELAY`. When
the runner's result says `"failureClass": "registry-rate-limited"` with a
`retryAfterSeconds` (a non-negative JSON integer), the retry waits that
long instead when it is longer, still within `FONDERIE_RETRY_MAX_DELAY`.
Any other failure (no `failureClass`, another class, a Task that ended
without a result, past its deadline or deleted) waits the doubling delay
alone, and so does a rate limit without a valid `retryAfterSeconds` (a
string, a negative or fractional number). When the result says
`"failureClass": "github-rate-limited"` (a GitHub API call, the pin PR at
`promote` included, refused for the shared App installation's rate limit)
with a `rateLimitResetAt` (RFC 3339) or, without one, a
`retryAfterSeconds`, the retry waits for that reset plus 15 seconds, at
most 2 hours, and at once when the reset is already past; that attempt
counts neither against `onPush.maxAttempts` nor in the doubling delay
(the build's `rateLimitedAttempts` counts them), and its reason is
`attempt <n> rate limited by GitHub, retrying at <retry>: <cause>` (its
`notBefore`, RFC 3339 UTC). Such a rate limit without either field is a
plain failure. A newer head merged into a waiting retry restarts it at
attempt 1, due at once when nothing is ahead of it in its queue.

`FONDERIE_BUILDKIT_SERVERS` and `FONDERIE_BUILDKIT_CERT_DIR` are set
together (probes on) or both left unset (probes off); one without the other
is a start-up error naming the missing one. So are `FONDERIE_LUCARNE_URL`
and `FONDERIE_LUCARNE_CLUSTER`. The two base URLs must be `http` or
`https` with a host and no credentials, query or fragment (an empty `?` or
`#` included); their trailing slashes are dropped. A refused base URL's
start-up error names the variable, never its value.

The key,
token and webhook secret files are read again at every request, their
content trimmed of surrounding whitespace, so a rotated Secret applies
without a restart; a file that becomes unreadable is logged and matches
nothing. `migrate` reads `FONDERIE_DATABASE_URL` only, so its Job needs no
other mount.

## GitHub

fonderie reads GitHub's REST API (`https://api.github.com`) with the App's
installation tokens: it signs an RS256 JWT with the App key and mints a
token with `POST /app/installations/{id}/access_tokens`, asking
`{"contents": "read", "checks": "read", "metadata": "read"}`, refusing an
answer that grants any other permission or level, and mints again 5 min
before the token expires; after a failed mint, every read fails with its
error for 30 s before the next mint. A token or a key is never logged. It reads:

- the check runs of a branch-head build's SHA when its image has
  `onPush.requiredChecks` (`GET /repos/{r}/commits/{sha}/check-runs?per_page=100`,
  the latest run of each name by id, as Hollingsworth's
  `image_build_dispatch.latest_check_runs`): the build waits, with the
  reason `missing required checks: ...`, `unfinished required checks:
  ...` or `failed required checks: ...` (the first that applies, as
  `checks_problem`; `success`, `neutral` and `skipped` pass), until they
  pass;
- the head of every `onPush` branch of every image with `onPush.coalesce`
  (`GET /repos/{r}/branches/{b}`, `commit.sha`), for the reconcile;
- the files a push changed, when an image it may build has
  `onPush.filePatterns` (`GET /repos/{r}/compare/{before}...{after}?per_page=1`,
  and, when `after` is `behind` or `diverged` from `before`, as after a
  force push, also `{after}...{before}`): one or two calls per such
  delivery ("Push webhook", below).

Without an App, a build gated on required checks waits (`reading checks:
no GitHub App is configured: check runs are not read`), the reconcile
is off (logged at start), and every push builds every image of its
branch, file patterns or not (`no GitHub App is configured: changed files
are not read`). Network: fonderie needs public HTTPS egress to
`api.github.com` only (GitHub's deliveries come in through the webhook
proxy).

**Reconcile.** Once the running builds are recovered, then every
`FONDERIE_RECONCILE_INTERVAL`, fonderie reads each such branch head and
queues it as a `branch-head` build (id `reconcile-<first 12 of the
SHA>-<6 hex>`, `source: reconcile`, `requestedBy: fonderie:reconcile`)
unless its key already has a queued, waiting or running build of that SHA,
a queued or waiting `branch-head` build of that branch (whatever its SHA:
the head was read before, and merging it could undo a newer push; the
next round queues the head once that build is done), its latest
`succeeded` (or already pinned) or `superseded` build is of that SHA, or
a `cancelled` build of that SHA (a cancel holds until the branch moves).
`onPush.filePatterns` are not applied: every new head is built (no
coalescing image of the catalogue has patterns). This replaces
`helm/kelos`' `image-build-<image>-reconcile` spawners. A failure is
logged and retried at the next round.

**Push webhook.** `POST /webhook/github`, verified with
`X-Hub-Signature-256: sha256=<lowercase hex HMAC-SHA256 of the raw body>`
under `FONDERIE_WEBHOOK_SECRET_FILE` (401 without the header; 403 for a
wrong one, or with no secret configured), body at most 1 MiB (413). Only
`X-GitHub-Event: push` is processed; any other event answers 202
`{"ignored": "<event>"}`. A push builds every catalogued image whose
`repository` is the payload's `repository.full_name`, whose
`onPush.branches` holds the pushed `refs/heads/<branch>`, and, when it has
`onPush.filePatterns`, whose patterns admit the changed files, with
Kelos' rule and doublestar globs: the files matching an `exclude` glob
are dropped, and a file must remain and, with `include` globs, match one.
The changed files are the net change from `before` to `after`, read from
GitHub's compare API (above), each file whose content differs, a renamed
file under both names; not the payload's commits, whose merge commits
list every file merged in from another branch. For a fast-forward push,
that is `before...after`; when `after` is behind or diverged from
`before` (a force push), the files of `after...before` are added, so a
file the dropped commits changed counts too. When the net change cannot
be read complete (a created branch or a zero `before`, a malformed
`before`, a failed or undecodable comparison, an unknown compare status,
a comparison listing GitHub's maximum of 300 files, or no App), the push
builds every image of its repository and branch, file patterns or not,
and logs a warning naming the cause: a build is never missed for want of
the file list. A push whose candidate images have no file patterns calls
GitHub for nothing. Each is queued as a `branch-head` build of the `after` SHA (id
`push-<first 12 of after>-<6 hex>`, `source: push`, `requestedBy:
github:<pusher.name>`); a force push too (the pending build takes the new
SHA). A `branch-head` build (a push or the reconcile) is due at once,
starting on the next tick, when nothing is ahead of it in its queue (no
running build, no earlier pending one) at the time it is queued or a newer
head is merged into it; otherwise it waits the quiet window
(`onPush.quietSeconds`, restarted by each newer head merged into it,
capped at `onPush.maxWaitSeconds` after the first), even once the build
ahead of it ends, so a burst of pushes builds once. A deleted branch, a zero `after`, a tag or a push no
image matches queues nothing. The answer, 202 `{"builds": [{"id", "image",
"environment"}, ...]}` (the build carrying each request), comes once every
build is stored; 400 for a body that does not decode as a push payload,
500 `internal
error` when the database fails (GitHub may redeliver: the same push gets
the same ids, and a known id changes nothing).

The 6 hex digits ending both ids are the start of the SHA-256 of
`<image>\0<environment>`: one push may build several images, and ids are
unique across keys.

## Builder probes

With `FONDERIE_BUILDKIT_SERVERS` and `FONDERIE_BUILDKIT_CERT_DIR` set,
`serve` probes every BuildKit server at start, then every
`FONDERIE_BUILDER_PROBE_INTERVAL`, all in parallel, each bounded to 10 s:
it connects over mTLS, verifying the server against `ca.crt` under the
name of the address's host (the runner's `servername=`), presenting
`tls.crt` / `tls.key`, calls `ListWorkers`, and closes the connection (a
failure to close is logged and leaves the result as it is).
This is what the runner's `docker buildx inspect --bootstrap` does, except
that the probe speaks TLS 1.2 only, so the servers must accept it (BuildKit
does by default): in TLS 1.3 the server checks the client certificate
after the client's handshake ends, and a refused certificate would
sometimes (about one probe in a few hundred) come back as a broken
connection (`unreachable`) instead of `refused`.

The certificate directory is the `publish` pool client Secret of
Hollingsworth's `helm/buildkit` (`pools.publish.clients` holding
`fonderie`, mirrored into fonderie's namespace), mounted whole: keys
`ca.crt` (the pool CA), `tls.crt` and `tls.key` (fonderie's client
certificate). BuildKit has no authorization, so the certificate could run
builds: fonderie uses it for `ListWorkers` only. Network: the pods need
egress to each server's port (`1234`), and the `buildkit` network policy
must admit them.

Each builder is then `healthy` (`ListWorkers` answered), `refused` (the
TLS handshake or the certificate was rejected: an `x509` or `tls:` error,
gRPC `Unauthenticated` or `PermissionDenied`) or `unreachable` (no answer
within 10 s, a dial failure, gRPC `Unavailable`, or any other error).
Every change of a builder's state is logged (`builder linux/arm64:
healthy -> unreachable: <error>`, at warning level unless the new state is
`healthy`); the certificate never is. The results are kept in memory only:
a restart re-probes at start. They are shown in the snapshot and by `GET
/api/v1/builders` (below) and change nothing else: a build whose builder
is down still starts, and the runner's bootstrap fails or defers it, and
`/readyz` ignores them. Without the two variables the probes are off
(logged at start).

## API

REST and JSON under `/api/v1`, plus one server-sent event stream; no HTML,
CORS, cookies or sessions (vigie is the only browser-facing surface).
`docs/openapi.yaml` describes the same routes (a test checks it lists
every one). Every JSON answer is `Content-Type: application/json;
charset=utf-8`; an error is `{"error": "<message>"}`, a 500 says
`internal error` (the cause is logged).

### Authentication

Nothing is accepted without one of these; there is no trusted network.

- **Signature** (`POST /api/v1/builds` only): `X-Kelos-Signature-256:
  sha256=<lowercase hex HMAC-SHA256 of the raw body>` under the key in
  `FONDERIE_DISPATCH_KEY_FILE`, byte for byte Hollingsworth's
  `helm/kelos/scripts/dispatch_signature.py`. Without the header: 401; a
  value that does not sign the body (or no key configured): 403.
- **Bearer** (every route under `/api/v1`, `POST` included): `Authorization:
  Bearer <token>`, compared in constant time with
  `FONDERIE_API_TOKEN_FILE`'s content. Missing or wrong: 401
  `{"error": "unauthorized"}` with `WWW-Authenticate: Bearer`.

A `POST` with a valid bearer is accepted whatever its signature header.

### Routes

| Method and path | Auth | Answers |
|---|---|---|
| `POST /api/v1/builds` | signature or bearer | 201 and the build, queued as a `manual` build with `source: api`; 200 and the build as it is when `id` is known (a reconnect; the rest of the body must still be valid); 400 `{"problems": [...]}`; 401; 403; 413 for a body over 16 KiB |
| `GET /api/v1/builds/{id}` | bearer | 200 and the build (also found by an id a branch-head build merged); 404 `{"error": "build not found"}` |
| `DELETE /api/v1/builds/{id}` | bearer | cancels a queued, waiting or running build (a running one has its Task deleted first): 200 and the build; 404; 409 `{"error": "not cancellable", "state": "<state>"}` for a finished one; 400 `{"problems": [...]}` for a bad `X-Fonderie-Actor` |
| `GET /api/v1/queues` | bearer | 200 and the snapshot |
| `GET /api/v1/builders` | bearer | 200 `{"generatedAt", "builders": [<builder>, ...]}` (below); 404 `{"error": "builder probes not configured"}` when the probes are off |
| `GET /api/v1/events` | bearer | the event stream; 503 `{"error": "too many event streams"}` past 64 open streams, `{"error": "shutting down"}` once the shutdown started |
| `GET /healthz`, `GET /readyz` | none | the probes (above), `text/plain` |
| `POST /webhook/github` | webhook signature | GitHub push deliveries ("GitHub", above) |

The submit body is `{"id", "image", "environment", "ref", "requestedBy"}`,
all strings; other fields are ignored. A 400 lists one line per bad field,
starting with its name: `id` must be 1 to 30 of `[a-z0-9-]`, starting and
ending with a letter or digit (the Task is named after it, so no
uppercase); `image` must be catalogued and `environment` its own; `ref`
(at most 200 characters) and `requestedBy` (at most 100) are required and a
single line without control characters. A body that is not one JSON object
of strings is the single problem `body: ...`.

`DELETE` records the `X-Fonderie-Actor` header (vigie forwards the
Authentik user; at most 100 characters, one line) as the build's
`cancelledBy`; without it `cancelledBy` stays unset.

### JSON shapes

A build (optional fields are left out when unset; times are UTC RFC 3339):

```json
{"id": "20261128-120000-ab12", "image": "puckdb", "environment": "hollingsworth",
 "kind": "manual", "ref": "main", "branch": "main", "sha": "<40 hex>",
 "state": "running", "reason": "...", "requestedBy": "eric", "source": "api",
 "attempt": 2, "rateLimitedAttempts": 1, "taskName": "img-puckdb-...", "createdAt": "...",
 "notBefore": "...", "firstSeenAt": "...", "startedAt": "...", "finishedAt": "...",
 "cancelledBy": "...", "mergedIds": ["..."], "result": {"status": "..."},
 "links": {"lucarne": "https://lucarne.spe.quebec/runs/<cluster>/kelos-agents/<Task UID>",
           "sillage": "https://sillage.spe.quebec/open?url=kelos-agents%2Fimg-puckdb-..."}}
```

`kind` is `manual` or `branch-head`; `source` `api`, `push` or `reconcile`;
`state` `queued`, `waiting`, `running`, `succeeded`, `failed`, `superseded`,
`deferred` or `cancelled`; `result` is the runner's result JSON. A
`queued` build with no reason of its own whose `notBefore` is still ahead
(a branch-head build queued behind another, in its quiet window) shows the reason `quiet window
until <notBefore>` (RFC 3339 UTC); it is computed when the build is shown,
so a stream event keeps it until the next event even after the window
ends.
A retried build is `queued` at its next `attempt`, with the reason
`attempt <n> failed: <cause>` (or, after a GitHub rate limit, `attempt
<n> rate limited by GitHub, retrying at <notBefore>: <cause>`)
and its retry time as `notBefore` ("Retries", above).

`links` points at the build's current Task (its latest attempt; a retry
clears them until the next Task exists): `lucarne` is the run in Lucarne,
`<FONDERIE_LUCARNE_URL>/runs/<FONDERIE_LUCARNE_CLUSTER>/<FONDERIE_KELOS_NAMESPACE>/<Task
UID>` (Lucarne's deep link, following the latest pod), once the Task's UID
is known; `sillage` is Sillage's `/open` page for the Task,
`<FONDERIE_SILLAGE_URL>/open?url=<FONDERIE_KELOS_NAMESPACE>%2F<taskName>`,
once the Task is named. Each is left out when its base URL is unset or its
Task part unknown, and `links` when both are. A build started before the
Task UID was stored has no `lucarne` link, unless it was still running
when `serve` started (its UID is then read from the Task).

The snapshot (`GET /api/v1/queues` and every event) has one queue per
catalogued key, idle or not, and per other key still holding builds,
sorted by image then environment:

```json
{"generatedAt": "...", "queues": [
  {"image": "puckdb", "environment": "hollingsworth",
   "running": <build or null>, "pending": [<build>, ...], "finished": [<build>, ...]}]}
```

`pending` is in start order; `finished` the last 10, newest first. With
the builder probes on, the snapshot also has `"builders": [<builder>, ...]`
(absent when they are off).

A builder, as the snapshot and `GET /api/v1/builders` list them, sorted by
platform (an empty list until the first probes end):

```json
{"platform": "linux/arm64", "address": "tcp://buildkit-publish-arm64.buildkit.svc:1234",
 "state": "unreachable", "workers": 0, "checkedAt": "...", "since": "...",
 "error": "..."}
```

`state` is `healthy`, `unreachable` or `refused`; `workers` the number
`ListWorkers` returned (0 unless `healthy`); `checkedAt` when the latest
probe started; `since` when the current state began (kept while the state
holds); `error` the probe's error, absent when `healthy`.

### Event stream

`GET /api/v1/events` answers `text/event-stream` (`Cache-Control:
no-cache`, `X-Accel-Buffering: no`). Every event is

```text
event: snapshot
data: <the snapshot JSON, one line>

```

one at connect and one after every change of the builds (a submit, a
start, an end, a retry, a cancel) or of a builder's state (not after a
probe that changes none). A client slower than the changes gets
the latest snapshot, not a backlog: changes made while one event is
pending fold into it. The open streams share their reads of the queues:
one change costs at most two reads, whatever the number of streams, and a
read over 5 s fails. A `: keepalive` comment line follows every 15 s. The
stream ends when the client leaves, a write stalls 10 s, a read fails, or
the server
shuts down (SIGTERM ends the streams before the 10 s drain), so a client
reconnects.

### Logging

One JSON line per request: `method`, `path`, `status`, `duration` (ns),
and `build` (the build id) when the request names a valid one; the probes
at debug level, the rest at info. Never a header, so never the token or
the signature.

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

- `metadata.name`: `img-<image>-<build id>-<hash>`, lowercase,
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
queues and their history, with who cancelled what, each build's current
Task name and UID, and how many of its attempts GitHub rate-limited).

## Image

`scratch`, the static binary at `/fonderie` (the entrypoint; the subcommand
is the container's args), the CA bundle at
`/etc/ssl/certs/ca-certificates.crt`, `USER 65532:65532` (numeric, for
`runAsNonRoot`), `linux/amd64` and `linux/arm64`. The root filesystem can be
read-only: fonderie writes no file.
