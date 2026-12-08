# Contributing to cloudevents-nats-proxy

Thanks for your interest in improving this project! `cloudevents-nats-proxy`
is an HTTP proxy that accepts CloudEvents — Tekton Events first — and
publishes them to NATS JetStream streams with CEL-based routing. See
[`README.md`](README.md) for usage, configuration, and the full endpoint
reference.

## Development setup

- A Go toolchain matching `go.mod`.
- A NATS server with JetStream enabled:

  ```shell
  docker run -p 4222:4222 -p 8222:8222 nats:latest -js
  ```

- Config: `etc/config.yaml` is a tracked symlink to `etc/config-dev.yaml` —
  replace it with a regular file for local work (the same caveat as the
  README Quick start; committing over the symlink corrupts it for every
  other checkout).

Start the proxy:

```shell
make run
```

Send the demo event from the README quick-start:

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
under subject `com.example.demo`.

## Make targets

| Target | Purpose |
|---|---|
| `make run` | run locally with REVISION injected via ldflags |
| `make test` | `go test ./... -coverprofile cover.out` |
| `make build` | build `./bin/nats-events-proxy` with git revision |
| `make fmt` | `gofmt -l -s -w` + `goimports -l -w` |
| `make tidy` | regenerate `go.sum` (`rm -f go.sum; go mod tidy`) |
| `make pre-pr` | the four local CI gates (next section) |
| `make version-get` / `TAG=<X.Y.Z> make version-set` | read/set SemVer in `pkg/version/version.go` + kustomize `newTag`; never hand-edit version strings |
| `make build-docker` / `make push-docker` | build/push `docker.io/dgeorgievski/cloudevents-nats-proxy:<version>` |
| `make tag` | tag + push `$(VERSION)` (triggers the release workflow) |

## Before you open a PR — `make pre-pr`

`make pre-pr` runs the four gates, exactly as the Makefile prints them:

1. **LINT** — `gofmt -l -s .`, `goimports -l .`, `go vet ./...`, `staticcheck ./...`
2. **TESTS & COVERAGE** — `go test ./... -race -count=1` plus `./scripts/check-coverage.sh cover.out 70` (total statement coverage must be at least 70%)
3. **GOVULNCHECK** — `govulncheck ./...` (zero known vulnerabilities)
4. **DOCKER BUILD** — a local `docker build` of the release image (never pushed)

The lint and scan tools (`goimports`, `staticcheck`, `govulncheck`) are
installed via `go install` and live in `$(go env GOPATH)/bin` — CI installs
them the same way, so add that directory to your `PATH` if the commands are
not found. A PR must not be opened with any gate failing or unrun; fill the
pull request template's verification table with the actual results.

## CI

`.github/workflows/ci.yml` mirrors the gates as separate jobs:

- `lint` — gofmt, goimports, go vet, staticcheck
- `test` — `go test ./... -race -count=1` plus the ≥70% coverage gate
- `build` — cross-build matrix: linux/darwin × amd64/arm64
- `govulncheck` — vulnerability scan
- `container` — image build with NO push (runs after the other four jobs)

Actions in the workflows are SHA-pinned; keep that convention when touching
workflows.

## Contribution flow

1. Open an issue first describing the change (use the bug report / feature
   request form when applicable).
2. Branch as `<type>/<issue>-<slug>` (e.g. `docs/16-repo-conventions`).
3. Commit atomically with [Conventional
   Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `test:`,
   `refactor:`, `chore:`, `docs:`) and a `Refs #<issue>` footer.
4. Open a PR using the template: `Closes #<issue>` plus the 4-row
   verification table (Lint / Tests & Coverage / Vulnerability scan /
   Container build) with exact results.
5. Review, then merge to `master`.

Releases follow SemVer 2.0.0: bump with `TAG=<X.Y.Z> make version-set`
(verify with `make version-get`), commit as
`chore(release): bump version to <X.Y.Z>`, then `make tag`. See
[`README.md#release`](README.md#release) for the full flow.

## Repo conventions are tested

The root-level Go tests are guards, not afterthought:

- `readme_test.go` — README ↔ routes/flags drift
- `release_workflow_test.go` — release workflow invariants
- `config_samples_test.go` — shipped config filter invariants
- `conventions_test.go` — the convention artifacts themselves

If you change the README, workflows, configs, or these convention files, run
`make test` and update the guards in the same PR.

## License

Contributions are accepted under the Apache-2.0 License — see
[`LICENSE`](LICENSE). There is no DCO/sign-off requirement.
