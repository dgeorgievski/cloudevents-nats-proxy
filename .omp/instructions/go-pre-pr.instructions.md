---
description: "Go-specific implementation of the Pre-PR Local CI Verification Gate"
applyTo: "**/*.go,go.mod,go.sum,Dockerfile,.github/workflows/*,Makefile"
---

# Go Pre-PR Local CI Verification

This repository implements the global Pre-PR Local CI Verification Gate via `make pre-pr`. For complete file contents and stack-specific rules (including linting with `gofmt` and `staticcheck`, race-enabled testing with `cover.out`, vulnerability scans via `govulncheck`, and container builds), please refer to the repository's instruction file [.github/instructions/go-pre-pr.instructions.md].
