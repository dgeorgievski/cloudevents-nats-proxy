cloudevents-nats-proxy
======================

An HTTP proxy that accepts [CloudEvents](https://cloudevents.io/) — Tekton
Events first — and publishes them to NATS JetStream streams with CEL-based
routing.

## Overview

- **CloudEvents ingest over HTTP** in both binary and structured modes
  (`POST /api/v1/event`).
- **CEL routing filters** decide the NATS subject per event: a `CE_TYPE`
  target publishes under the event type, any other target publishes under a
  literal subject.
- **Stream and durable-consumer auto-provisioning** at boot, with
  self-healing reconnect and exponential backoff.
- **Prometheus metrics** on `/metrics`, including an
  `cloudevents_nats_proxy_events_in_flight` gauge.
- **Failure notifications** to a webhook URL through a bounded worker pool.

## Quick start (local)

Prerequisites:

- A Go toolchain matching `go.mod`.
- A NATS server with JetStream enabled:

  ```shell
  docker run -p 4222:4222 -p 8222:8222 nats:latest -js
  ```

Create (or replace) a minimal `etc/config.yaml` — in this repo it is a tracked
symlink to `etc/config-dev.yaml`, so replace it with a regular file — whose
filter and stream match the demo event used below:

```yaml
server:
  port: 8080

nats:
  url: 127.0.0.1
  port: 4222
  streamsConfig:
    - name: DEMO
      subjects:
        - "com.example.>"
      storage: memory

routing:
  filters:
    - name: demo
      target: CE_TYPE
      cel: "type = 'com.example.demo'"
```

Start the proxy:

```shell
make run
```

Send the demo CloudEvent (structured mode):

```shell
curl -sS -i -X POST http://localhost:8080/api/v1/event \
  -H "Content-Type: application/cloudevents+json" \
  -d '{
    "specversion": "1.0",
    "id": "54eafca4-0e2d-4c51-8478-caf4a4ea691f",
    "source": "/demo/quickstart",
    "type": "com.example.demo",
    "data": {"hello": "world"}
  }'
```

Expected result: `HTTP/1.1 200`, and the event lands in the `DEMO` stream
under subject `com.example.demo` — the filter's `CE_TYPE` target routes by
event type, and the stream's `com.example.>` subject covers it.

## Configuration

The proxy reads a YAML file named `config.yaml`, searched in `./etc` and
`/etc/nats-events-proxy/`.

Precedence (highest first): CLI flag > environment variable (`CASA_5G_*`) > config file (`config.yaml`).

### CLI flags

| Flag | Type | Default | Purpose |
|---|---|---|---|
| `--server.port` | int | `8080` | HTTP listen port |
| `--server.logLevel` | string | `debug` | Global log level |
| `--server.shutdownTimeout` | duration | `10s` | Graceful shutdown budget: HTTP stop + NATS drain |
| `--metrics.enabled` | bool | `true` | Mount/unmount the `/metrics` route |

### Environment variables

Every config key is also settable via an environment variable: prefix
`CASA_5G_` and replace `.` with `_`. List/array keys (e.g. `routing.filters`)
are not realistically settable this way.

| Variable | Maps to |
|---|---|
| `CASA_5G_SERVER_PORT` | `server.port` |
| `CASA_5G_SERVER_LOGLEVEL` | `server.logLevel` |
| `CASA_5G_SERVER_SHUTDOWNTIMEOUT` | `server.shutdownTimeout` |
| `CASA_5G_METRICS_ENABLED` | `metrics.enabled` |
| `CASA_5G_NATS_URL` (pattern) | any file key, e.g. `nats.url` |

`HOSTNAME` is read directly as the NATS client name; when it is unset, the
proxy falls back to `nats.clientDefaultName`.

### Config file keys

| Key | Type | Default | Purpose |
|---|---|---|---|
| `server.host` | string | `""` (all interfaces) | Bind address; file-only, there is no CLI flag for it |
| `server.port` | int | `8080` | Listen port |
| `server.logLevel` | string | `debug` | zerolog log level |
| `server.shutdownTimeout` | duration | `10s` | Graceful drain budget |
| `routing.filters[].name` | string | — | Filter label for logs |
| `routing.filters[].target` | string | — | `CE_TYPE` ⇒ publish under the event type; any other value ⇒ literal NATS subject |
| `routing.filters[].cel` | string | — | CEL expression over the CloudEvent, parsed at boot |
| `nats.url` / `nats.port` | string / int | — | NATS server host/port, joined as `host:port` |
| `nats.stream`, `nats.consumer` | string | — | Legacy single stream/consumer names |
| `nats.clientDefaultName` | string | — | NATS client name when `HOSTNAME` is unset |
| `nats.dumpEvents.printReqFields` | bool | off | Debug dump of type/source/subject per event |
| `nats.setup.failFast` | bool | `false` | Abort boot on the first NATS connect failure |
| `nats.setup.maxRetries` | int | `10` | Boot connection retries |
| `nats.setup.retryPause` | duration | `5s` | Base backoff pause; doubles per attempt, capped at 60s |
| `nats.setup.publishAsyncMaxPending` | int | client default | JetStream async publish buffer bound |
| `nats.streamsConfig[]` | list | — | Stream auto-provisioning: `name, description, subjects, retention, discard, maxConsumers, maxMsgs, maxBytes, maxAge, maxMsgsPerSubject, maxMsgSize, storage, noAck, duplicates, placement.tags, denyDelete, denyPurge, allowRollup, allowDirect` |
| `nats.consumersConfig[]` | list | — | Durable consumer auto-provisioning: `name, stream, description, filterSubject, deliverSubject, deliverGroup, deliverPolicy, ackPolicy, ackWait, replayPolicy, heartbeat, flowControl, maxDeliver, maxAckPending, sampleFrequency` |
| `metrics.enabled` | bool | `true` | `/metrics` route |
| `notify.appName` | string | — | Failure-notify identity |
| `notify.errUrl` | string | — | Failure-notify sink URL |
| `notify.timeout` | duration | `15s` | Notify HTTP timeout |
| `notify.retryCount` | int | `3` | Notify retries |
| `notify.retryMaxTime` | duration | `5s` | Notify backoff cap |
| `notify.maxIdleConns` | int | `32` | Notify HTTP idle connection pool |
| `notify.maxIdleConnsPerHost` | int | `16` | Notify idle connections per host |
| `notify.idleConnTimeout` | duration | `5s` | Notify idle connection timeout |
| `notify.queueSize` | int | `256` | Notify worker queue size |
| `notify.poolSize` | int | `8` | Notify worker pool size |

Request bodies larger than **1 MiB** are rejected with HTTP 413.

## Endpoints

| Method | Path | Response |
|---|---|---|
| GET, POST | `/` | 200 JSON welcome message |
| GET | `/healthz` | 200 `OK` — used as **both liveness and readiness** probe |
| GET | `/version` | 200 JSON `{"version":"<semver>","revision":"<git sha>"}` |
| POST | `/api/v1/event` | CloudEvent ingest: 200 on success; 400 malformed CloudEvent or unreadable body; 413 body larger than 1 MiB; 500 receiver-init or NATS publish failure |
| GET | `/metrics` | Prometheus exposition, mounted only when `metrics.enabled` (default `true`) |

Besides the `cloudevents_nats_proxy_events_in_flight` gauge, the standard Go
runtime and process collectors are exposed on `/metrics`.

## Sending CloudEvents

**Structured mode** (full CloudEvent envelope in the body):

```shell
curl -sS -i -X POST http://localhost:8080/api/v1/event \
  -H "Content-Type: application/cloudevents+json" \
  -d '{
    "specversion": "1.0",
    "id": "54eafca4-0e2d-4c51-8478-caf4a4ea691f",
    "source": "/demo/quickstart",
    "type": "com.example.demo",
    "data": {"hello": "world"}
  }'
```

**Binary mode** (CloudEvents metadata in `Ce-*` headers):

```shell
curl -sS -i -X POST http://localhost:8080/api/v1/event \
  -H "Ce-Id: 54eafca4-0e2d-4c51-8478-caf4a4ea691f" \
  -H "Ce-Source: /demo/quickstart" \
  -H "Ce-Specversion: 1.0" \
  -H "Ce-Type: com.example.demo" \
  -H "Content-Type: application/json" \
  -d '{"hello":"world"}'
```

Two caveats worth internalizing:

1. The event `type` must match a `routing.filters[].cel` rule. An event that
   matches no filter is **silently dropped with HTTP 200** — no NATS subject
   is assigned.
2. The resulting NATS subject (the event type for a `CE_TYPE` target, or the
   literal `target` value) must match a provisioned stream's `subjects`,
   otherwise the publish fails and the caller gets HTTP 500.

## Deployment

### Docker

```shell
make build-docker
```

builds `ghcr.io/dgeorgievski/cloudevents-nats-proxy:<version>` (uid 10001,
listens on port 8080). Note that the baked-in `/app/etc/config.yaml` is a
copy of the repository's dev template (`etc/config.yaml` is a symlink to
`etc/config-dev.yaml`, which Docker resolves at build time) and points NATS
at `localhost:4222` — a standalone container will retry against localhost
with exponential backoff (default `nats.setup.maxRetries: 10`) and then exit
with `Failed to set up NATS` unless you mount a real config or override
settings with `CASA_5G_*` environment variables:

```shell
docker run --rm -p 8080:8080 \
  -e CASA_5G_NATS_URL=nats.my-company.internal \
  -v "$PWD/etc/config.yaml:/app/etc/config.yaml:ro" \
  ghcr.io/dgeorgievski/cloudevents-nats-proxy:<version>
```

### Kubernetes

```shell
kubectl apply -k deployment/kustomize/cloudevents-nats-proxy/overlays/dev/
```

The overlay's `secretGenerator` provisions the required
`cloudevents-nats-proxy-config` secret from the checked-in
`overlays/dev/config/config.yaml` (mounted at `/app/etc`) — there are no
manual secret steps. The base manifests probe `/healthz` for both liveness
and readiness; verify the rendered manifests with
`kustomize build deployment/kustomize/cloudevents-nats-proxy/overlays/dev/`.

The `dev` overlay targets a local kind cluster with ingress-nginx; apply the
NATS dev overlay (`deployment/kustomize/nats/overlays/dev/`) first and expose
`cloudevents-nats-proxy.local` via `/etc/hosts` or port-forward.

## Development

- `make test` — run tests with coverage.
- `make fmt` — gofmt + goimports.
- `make pre-pr` — the four pre-PR gates: lint (gofmt, goimports, vet,
  staticcheck), tests with `-race` and ≥70% coverage, `govulncheck`, and a
  local Docker build.

Historical design notes live in `DESIGN_SPEC.md` and `doc/`.

## Release

Releases follow SemVer 2.0.0 (`MAJOR.MINOR.PATCH`) and are automated by the
`release` GitHub Actions workflow once a tag is pushed.

1. Bump the version. Never hand-edit version strings; `make version-set`
   updates both `pkg/version/version.go` and the kustomize `newTag`, and
   `make version-get` verifies the result:

   ```shell
   TAG=<X.Y.Z> make version-set
   make version-get
   ```

2. Commit the bump as `chore(release): bump version to <X.Y.Z>`, open a PR,
   make it pass `make pre-pr`, and merge to master.

3. Create and push the git tag:

   ```shell
   make tag
   ```

4. The `release` workflow fires on the pushed `X.Y.Z` tag, validates it
   against `pkg/version/version.go`, and automatically creates the GitHub
   Release with generated notes (see the Releases page). It is idempotent:
   re-running never duplicates a release.

5. The Docker image is NOT published by the workflow. Publish it manually
   when needed:

   ```shell
   make build-docker && make push-docker
   ```