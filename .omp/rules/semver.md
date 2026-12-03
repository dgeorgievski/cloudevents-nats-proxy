---
description: SemVer 2.0.0 versioning protocol using make version-get and make version-set
alwaysApply: true
---

# Semantic Versioning (SemVer 2.0.0) Protocol

All releases in `cloudevents-nats-proxy` follow **SemVer 2.0.0** (`MAJOR.MINOR.PATCH` or `MAJOR.MINOR.PATCH-<prerelease>`).

## 1. CLI Commands (Mandatory)
- **Read current version:**
  ```bash
  make version-get
  ```
  *(Outputs: `Current version X.Y.Z`)*
- **Set new version in code and Kustomize manifests:**
  ```bash
  TAG=<NEW_VERSION> make version-set
  ```
  *(Never edit version strings in Go files or Kustomize YAML manually—always use `TAG=... make version-set`.)*

## 2. Role Responsibilities
- **`architect` (Decision):**
  1. Run `make version-get` to inspect the current version (`X.Y.Z`).
  2. Classify the change using SemVer 2.0.0 rules:
     - **`MAJOR` (`(X+1).0.0`):** Breaking changes to HTTP endpoints, CloudEvent envelope handling, NATS subject/payload contracts, or configuration schema.
     - **`MINOR` (`X.(Y+1).0`):** Backward-compatible new features, new configuration knobs with safe defaults, or new metrics/endpoints.
     - **`PATCH` (`X.Y.(Z+1)`):** Backward-compatible bug fixes, security hardening, dependency updates, or internal refactoring.
     - **`PRE-RELEASE` (`X.Y.Z-alpha.N` / `rc.N`):** Experimental or staged changes explicitly flagged for pre-release validation.
  3. Include an explicit **`## Version Bump`** section in the design spec stating:
     - **Current Version:** `X.Y.Z`
     - **Bump Type:** `MAJOR | MINOR | PATCH | PRE-RELEASE`
     - **Target Version:** `<NEW_VERSION>`
     - **Rationale:** 1-sentence justification.
- **`developer` (Execution):**
  1. Re-check `make version-get` on the feature branch (in case `master` bumped while in flight) and compute the final `<NEW_VERSION>` matching the Architect's bump type.
  2. Run `TAG=<NEW_VERSION> make version-set` and verify with `make version-get`.
  3. Commit the version bump cleanly (either in its own `chore(release): bump version to <NEW_VERSION>` commit or included in the PR branch) and record `<NEW_VERSION>` in `/gh-pause` checkpoints.
- **`reviewer` (Verification):**
  - Confirm `make version-get` matches the Architect's SemVer bump classification and that both code and Kustomize manifests were updated via `make version-set`.
