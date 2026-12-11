cloudevents-nats-proxy
======================

An HTTP proxy that accepts [CloudEvents](https://cloudevents.io/) and
publishes them to NATS JetStream. Routing is deterministic: the event's
`type` is the NATS subject.

## Overview

- **CloudEvents ingest over HTTP** in both binary and structured modes
  (`POST /api/v1/event`).
- **Deterministic routing**: the NATS subject is the event `type` verbatim —
  no routing configuration, no silent drops. Every accepted event is
  published exactly once or the call returns an error.
- **Contract enforcement at the edge**: required attributes and the CNE type
  grammar are validated before publish; failures answer with structured
  errors.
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
stream covers the demo event used below. Routing needs no configuration: the
NATS subject is the event `type`, so the stream only needs a wildcard subject
that covers it:

```yaml
server:
  port: 8080

nats:
  url: 127.0.0.1
  port: 4222
  streamsConfig:
    - name: DEMO
      subjects:
        - "io.cne.>"
      storage: memory

authorization:
  # Local demo only: there is no cluster to verify tokens against.
  # See "Producer identity and authorization" below for the cluster flow.
  enabled: false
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
    "type": "io.cne.k8s.deployment-state.v1",
    "data": {"hello": "world"}
  }'
```

Expected result: `HTTP/1.1 200` with body
`{"data":{"id":"54eafca4-0e2d-4c51-8478-caf4a4ea691f","subject":"io.cne.k8s.deployment-state.v1"}}`,
and the event lands in the `DEMO` stream under subject
`io.cne.k8s.deployment-state.v1` — the stream's `io.cne.>` subject covers it.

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
| `--authorization.enabled` | bool | `true` | Enforce producer identity and grant checks on `POST /api/v1/event` |

### Environment variables

Every config key is also settable via an environment variable: prefix
`CASA_5G_` and replace `.` with `_`. List/array keys (e.g. `nats.streamsConfig`)
are not realistically settable this way.

| Variable | Maps to |
|---|---|
| `CASA_5G_SERVER_PORT` | `server.port` |
| `CASA_5G_SERVER_LOGLEVEL` | `server.logLevel` |
| `CASA_5G_SERVER_SHUTDOWNTIMEOUT` | `server.shutdownTimeout` |
| `CASA_5G_METRICS_ENABLED` | `metrics.enabled` |
| `CASA_5G_AUTHORIZATION_ENABLED` | `authorization.enabled` |
| `CASA_5G_NATS_URL` (pattern) | any file key, e.g. `nats.url` |

`HOSTNAME` is read directly as the NATS client name; when it is unset, the
proxy falls back to `nats.clientDefaultName`.

### Config file keys

Routing needs no configuration: the NATS subject is always the event `type`,
so no routing key exists.

| Key | Type | Default | Purpose |
|---|---|---|---|
| `server.host` | string | `""` (all interfaces) | Bind address; file-only, there is no CLI flag for it |
| `server.port` | int | `8080` | Listen port |
| `server.logLevel` | string | `debug` | zerolog log level |
| `server.shutdownTimeout` | duration | `10s` | Graceful drain budget |
| `nats.url` / `nats.port` | string / int | — | NATS server host/port, joined as `host:port` |
| `nats.clientDefaultName` | string | — | NATS client name when `HOSTNAME` is unset |
| `nats.dumpEvents.printReqFields` | bool | off | Debug dump of type/source/subject per event |
| `nats.setup.failFast` | bool | `false` | Abort boot on the first NATS connect failure |
| `nats.setup.maxRetries` | int | `10` | Boot connection retries |
| `nats.setup.retryPause` | duration | `5s` | Base backoff pause; doubles per attempt, capped at 60s |
| `nats.setup.publishAsyncMaxPending` | int | client default | JetStream async publish buffer bound |
| `nats.streamsConfig[]` | list | — | Stream auto-provisioning: `name, description, subjects, retention, discard, maxConsumers, maxMsgs, maxBytes, maxAge, maxMsgsPerSubject, maxMsgSize, storage, noAck, duplicates, placement.tags, denyDelete, denyPurge, allowRollup, allowDirect` |
| `nats.consumersConfig[]` | list | — | Durable consumer auto-provisioning: `name, stream, description, filterSubject, deliverSubject, deliverGroup, deliverPolicy, ackPolicy, ackWait, replayPolicy, heartbeat, flowControl, maxDeliver, maxAckPending, sampleFrequency` |
| `metrics.enabled` | bool | `true` | `/metrics` route |
| `authorization.enabled` | bool | `true` | Enforce producer identity and grants on ingest; `false` is the dev/cluster-less escape hatch — see "Producer identity and authorization" |
| `authorization.tokenReview.audience` | string | `cloudevents-nats-proxy` | Audience the producer token is verified against |
| `authorization.tokenReview.timeout` | duration | `5s` | Per-call TokenReview API timeout |
| `authorization.tokenReview.cacheTTL` | duration | `5m` | Positive-verification cache TTL, additionally capped by the token's `exp` claim |
| `authorization.tokenReview.cacheMaxEntries` | int | `1024` | Verification cache size bound |
| `authorization.producers[]` | list | — | Producer grants: `name, serviceAccounts[], sources[], typeNamespaces[], externalTypes[]` |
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
| POST | `/api/v1/event` | CloudEvent ingest: 200 `{"data":{"id","subject"}}`; 400 `malformed_event` / `invalid_type` / `unreadable_body`; 401 `unauthenticated`; 403 `forbidden`; 413 `body_too_large`; 422 `no_route`; 500 `nats_publish_failed` / `internal_error`; 503 `identity_unavailable` |
| GET | `/metrics` | Prometheus exposition, mounted only when `metrics.enabled` (default `true`) |

Besides the `cloudevents_nats_proxy_events_in_flight` gauge, the standard Go
runtime and process collectors are exposed on `/metrics`.

## Sending CloudEvents

The proxy implements the CNE ingestion contract: CloudEvents 1.0 envelopes
whose `type` doubles as the NATS routing subject.

### Envelope contract

Both **structured mode** (full envelope in the request body,
`Content-Type: application/cloudevents+json`) and **binary mode** (metadata in
`Ce-*` headers, payload in the body) are accepted.

#### Required attributes

| Attribute | Constraint |
|---|---|
| `specversion` | MUST be `"1.0"` — the only supported spec version. |
| `type` | MUST be non-empty and conform to the type grammar below. Determines the NATS subject. |
| `source` | MUST be non-empty. Identifies the producer instance — a URI you control, stable across restarts (e.g. `https://ci.example.internal/pipeline/run-42`). |
| `id` | MUST be non-empty. Producer-assigned, unique within the scope of `source`; reuse the same `(source, id)` pair when retrying a logical event. |

A missing or empty required attribute answers 400 `malformed_event`.

#### Optional attributes

Optional attributes are passed through to NATS without validation:

| Attribute | Notes |
|---|---|
| `subject` | Subject of the event within the `source`; not used for routing. |
| `time` | RFC 3339 event timestamp. |
| `datacontenttype` | Media type of the payload. In binary mode it rides on `Content-Type`; an explicit `Ce-Datacontenttype` header is honored (mapped onto `Content-Type`). |
| `dataschema` | Opaque identifier — never fetched or dereferenced by the proxy (anti-SSRF). |
| `data` | Optional payload; no-payload events are valid. |

#### Type naming grammar

```
<reverse-dns>.<domain>.<event>.v<major>
```

For example `io.cne.k8s.deployment-state.v1` or `com.vendor.sensor.reading.v1`.
The proxy enforces two structural checks:

1. At least 4 dot-separated tokens.
2. The last token matches `^v[1-9][0-9]*$` — a positive major version.

The reverse-DNS prefix and meaningful domain/event tokens are conventions, not
enforced constraints. A failing type answers 400 `invalid_type`.

### Response contract

Success (200):

```json
{
  "data": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "subject": "io.cne.k8s.deployment-state.v1"
  }
}
```

`data.id` is the CloudEvent `id` as received; `data.subject` is the NATS
subject the event was published to — always equal to `event.type`.

Errors answer a structured body:

```json
{
  "error": {
    "code": "<error_code>",
    "message": "<human-readable description>"
  }
}
```

| HTTP | Code | Condition |
|---|---|---|
| 400 | `malformed_event` | Body is not a valid CloudEvent 1.0 envelope: missing required attributes, unparsable body, unknown spec version or encoding. |
| 400 | `invalid_type` | `type` fails the grammar above. |
| 400 | `unreadable_body` | Request body cannot be read. |
| 401 | `unauthenticated` | Missing or non-Bearer `Authorization` header, empty token, or the TokenReview API answered `authenticated: false`. |
| 403 | `forbidden` | The verified producer's grants do not cover the event's `source` or `type` — see "Producer identity and authorization". |
| 413 | `body_too_large` | Request body exceeds 1 MiB. |
| 422 | `no_route` | The event is valid and authorized, but no configured stream covers its type. |
| 500 | `nats_publish_failed` | NATS publish fails: connection lost, stream not found, publish or ack failure. |
| 500 | `internal_error` | Any other internal failure. |
| 503 | `identity_unavailable` | Identity verification infrastructure failed (API unreachable, timeout, non-200, or no in-cluster context) — fail closed. |

### Worked examples

**Structured mode, JSON payload** — a Kubernetes deployment-state event:

```shell
curl -sS -i -X POST http://localhost:8080/api/v1/event \
  -H "Content-Type: application/cloudevents+json" \
  -d '{
    "specversion": "1.0",
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "source": "https://ci.example.internal/pipeline/run-42",
    "type": "io.cne.k8s.deployment-state.v1",
    "subject": "prod/api-server",
    "time": "2026-12-09T14:30:00Z",
    "datacontenttype": "application/json",
    "data": {
      "deployment": "api-server",
      "namespace": "production",
      "status": "available"
    }
  }'
```

Published to subject `io.cne.k8s.deployment-state.v1`; a stream subscribing
to `io.cne.k8s.>` captures it.

**Binary mode, JSON payload** — a functional test result:

```shell
curl -sS -i -X POST http://localhost:8080/api/v1/event \
  -H "Ce-Specversion: 1.0" \
  -H "Ce-Id: 67c9dd29-6d7e-45a0-982f-3b2e6f6a7b8c" \
  -H "Ce-Source: https://ci.example.internal/pipeline/run-43" \
  -H "Ce-Type: io.cne.testing.result.v1" \
  -H "Ce-Subject: suite/auth-tests" \
  -H "Ce-Datacontenttype: application/json" \
  -H "Content-Type: application/json" \
  -d '{
    "suite": "auth-tests",
    "total": 42,
    "passed": 40,
    "failed": 2,
    "duration_seconds": 12.5
  }'
```

Published to subject `io.cne.testing.result.v1`.

**Structured mode, no payload** — a first-party notification event:

```shell
curl -sS -i -X POST http://localhost:8080/api/v1/event \
  -H "Content-Type: application/cloudevents+json" \
  -d '{
    "specversion": "1.0",
    "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
    "source": "https://notify.example.internal/service",
    "type": "io.cne.notify.created.v1",
    "time": "2026-12-09T15:00:00Z"
  }'
```

No `data` field: a valid no-payload event, published to subject
`io.cne.notify.created.v1`.

**Binary mode, binary payload** — a vendor sensor reading:

```shell
printf '\x08\x01\x12\x06temp-1' | curl -sS -i -X POST http://localhost:8080/api/v1/event \
  -H "Ce-Specversion: 1.0" \
  -H "Ce-Id: f0e1d2c3-b4a5-6789-0abc-def123456789" \
  -H "Ce-Source: /vendor/sensor-gateway/eu-west" \
  -H "Ce-Type: com.vendor.sensor.reading.v1" \
  -H "Ce-Datacontenttype: application/octet-stream" \
  -H "Content-Type: application/octet-stream" \
  --data-binary @-
```

The raw bytes pass through unchanged, published to subject
`com.vendor.sensor.reading.v1`.

## Producer identity and authorization

When `authorization.enabled` is on (the default), every
`POST /api/v1/event` must present a Kubernetes-bound bearer credential, and
the verified producer must hold grants covering the event's `source` and
`type`. The gates run strictly before the publish path: a rejected request
never touches JetStream, and `/healthz` stays open.

### How identity is verified

- The request carries `Authorization: Bearer <token>` — in cluster, the
  ServiceAccount token automounted into the producer's pod.
- The proxy verifies the token against the Kubernetes TokenReview API with a
  stdlib `net/http` client, authenticated with its own automounted
  ServiceAccount token; the `base/auth-delegator.yaml` ClusterRoleBinding
  grants the TokenReview verb via the built-in `system:auth-delegator` role.
- The verified principal is the TokenReview-attested
  `status.user.username` — `system:serviceaccount:<namespace>:<name>` for a
  ServiceAccount token. Grants are looked up solely by that username: no
  request attribute (`source`, `type`, `subject`, `id`, `time`, extensions,
  `data`) ever selects or confers grants, and grants across matching entries
  are unioned.
- Positive verifications are cached under `hex(SHA-256(token))` with TTL
  `min(cacheTTL, token exp − 30s)` and bounded by `cacheMaxEntries`.
  Negative results are never cached — revocation is immediate — and the raw
  token is never used as a cache key and never logged.

### Trust boundary

The API server attests *who* is calling (the principal) and the token's
audience and expiry; the proxy's `authorization.producers[]` decides *what*
that principal may publish. A producer can only present credentials the
cluster issued to it, so identity cannot be spoofed through request
contents — the remaining attack surface is the grant list itself: an empty
`producers` list rejects everyone with 403.

### Grant matching semantics

- `serviceAccounts`: exact principal usernames
  (`system:serviceaccount:<namespace>:<name>`).
- `sources` (`/`-separated) and `typeNamespaces` (`.`-separated): token-wise
  scope patterns; `*` is valid only as the trailing wildcard, and matching
  respects token boundaries — `com.example.team1.*` covers
  `com.example.team1.a.b.c.v1` but **not** the look-alike
  `com.example.team10.x` (token `team10` ≠ `team1`), and a trailing `*`
  requires at least one token (`io.cne.*` does not cover bare `io.cne`).
- `externalTypes`: exact event types only; `*` is rejected.
- At startup, when enforcement is on, `Validate()` aborts boot on
  mispositioned `*`, empty scope lists, or entries without any grant.

### Outcomes

| HTTP | Code | Condition |
|---|---|---|
| 401 | `unauthenticated` | Missing or non-Bearer `Authorization` header, empty token, or TokenReview answered `authenticated: false`. |
| 403 | `forbidden` | The verified principal holds no grants covering the event's `source` or `type`; the message distinguishes no entry, out-of-scope source, foreign type namespace, and unmapped external type. |
| 422 | `no_route` | The event is valid and authorized, but no configured stream covers its type — the grant check runs first, so an unauthorized producer never learns routing information. |
| 503 | `identity_unavailable` | TokenReview infrastructure failure — API unreachable, timeout, non-200, or missing in-cluster context. Fail closed. |

### Zero-config new event types

Grants scope type *namespaces*, not a fixed type list. The dev overlay
grants the demo producer `io.cne.*`, so it may publish any type under that
namespace — including ones never mentioned in any configuration. Submitting
`io.cne.k8s.node-pressure.v1` with source `/demo/quickstart` answers
`200 {"data":{"id":"…","subject":"io.cne.k8s.node-pressure.v1"}}` and lands
in the existing `EVENTS` stream (`io.cne.>`), with config and grants
byte-identical to the previous submission. Contrast: a producer granted only
`io.cne.team1.*` submitting `io.cne.team2.brand-new-event.v1` answers
`403 forbidden`.

### Dev flow (TokenRequest)

The dev overlay creates the demo ServiceAccount `events-producer` and grants
it the `/demo/*`, `/apis/namespaces/*`, and `https://ci.example.internal/pipeline/*` source
scopes and `io.cne.*` type namespace:

```shell
TOKEN=$(kubectl -n app-health-5g create token events-producer --duration=1h)

curl -sS -i -X POST http://cloudevents-nats-proxy.local/api/v1/event \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: application/cloudevents+json" \
  -d '{
    "specversion": "1.0",
    "id": "a1b2c3d4-0000-4000-8000-000000000001",
    "source": "/demo/quickstart",
    "type": "io.cne.k8s.node-pressure.v1",
    "data": {"node": "worker-3", "pressure": "memory"}
  }'
```

### Real producers: audience-bound tokens

Production producers should mint audience-bound tokens instead of presenting
the automounted one, via a projected volume:

```yaml
volumes:
  - name: cne-audience
    projected:
      sources:
        - serviceAccountToken:
            audience: cloudevents-nats-proxy
            expirationSeconds: 3600
            path: token
```

Mount the volume, present the file's content as the bearer credential, and
keep the audience in sync with `authorization.tokenReview.audience`
(default `cloudevents-nats-proxy`).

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

The dev overlay also enables producer authorization: it creates the demo
ServiceAccount `events-producer`, grants it in the overlay config, and
applies a cluster-scoped `ClusterRoleBinding` for TokenReview — see
[Producer identity and authorization](#producer-identity-and-authorization)
and `deployment/kustomize/cloudevents-nats-proxy/README.md`.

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