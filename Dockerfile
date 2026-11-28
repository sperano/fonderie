# syntax=docker/dockerfile:1

# The fonderie image, for linux/amd64 and linux/arm64. The build stage runs
# on the build platform and Go cross-compiles for the target, so nothing
# runs under emulation: no QEMU needed.
#
#   docker buildx build --platform linux/amd64,linux/arm64 .

# The module's go line.
FROM --platform=$BUILDPLATFORM golang:1.27 AS go
ARG TARGETOS
ARG TARGETARCH
ENV CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
	go build -trimpath -ldflags "-s -w" -o /out/fonderie ./cmd/fonderie

# scratch: a static binary needs no libc, shell or user database.
FROM scratch
# GitHub is reached over public HTTPS; in the cluster, the Kubernetes client
# uses the service account's CA for the API server.
COPY --from=go /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=go /out/fonderie /fonderie
# Numeric, so that Kubernetes' runAsNonRoot can check it without a passwd
# file.
USER 65532:65532
# config.DefaultListen; FONDERIE_LISTEN changes it.
EXPOSE 8080
# No HEALTHCHECK: scratch has no shell or curl; probe GET /healthz (alive)
# and GET /readyz (builds recovered, the database answers) instead.
# Exec form, so SIGTERM reaches the binary, which shuts down gracefully.
# The subcommand is the container's args: `serve`, or `migrate` in the Job.
ENTRYPOINT ["/fonderie"]
