# fonderie

Image build queue service for the homelab: one build per image at a time,
with an API to see and cancel builds.

`fonderie migrate` applies the database migrations; `fonderie serve` runs
the build queue as Kelos Tasks and serves, on one port, the health and
readiness probes and the `/api/v1` API (REST and an SSE stream of the
queues). Configuration and deployment: [DEPLOYMENT.md](DEPLOYMENT.md).
Development: [AGENTS.md](AGENTS.md).
