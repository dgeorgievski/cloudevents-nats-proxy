## Summary

<!-- What changed and why — 1–3 bullets. Architectural rationale for non-obvious choices. -->

Closes #<!-- issue number -->

## Pre-PR verification

Run `make pre-pr` and fill in every row. Do not request review with a failing, skipped, or missing gate.

| Gate | Command (`make pre-pr`) | Status | Evidence / metrics |
|-----------------------|-------------------------|--------------------|--------------------|
| Lint | `gofmt -l -s .`, `goimports -l .`, `go vet ./...`, `staticcheck ./...` | ⬜ pass/fail | files flagged |
| Tests & Coverage | `go test ./... -race -count=1` + `./scripts/check-coverage.sh cover.out 70` | ⬜ pass/fail | coverage % |
| Vulnerability scan | `govulncheck ./...` | ⬜ pass/fail | findings (must be 0) |
| Container build | `docker build --build-arg REVISION=… -t local-pre-pr-check:ci .` (never push) | ⬜ pass/fail | image built |

## Notes for reviewers

<!-- Edge cases, assumptions, areas needing extra scrutiny; agent handoff notes. -->

<!-- Commit convention: Conventional Commits with a `Refs #<n>` footer; branch naming `<type>/<issue>-<slug>`. -->
