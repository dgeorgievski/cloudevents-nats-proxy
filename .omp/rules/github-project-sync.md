---
description: Single-script GitHub label and Project #5 sync protocol
alwaysApply: true
---

# GitHub Issue & Project #5 Sync (Strict)

**NEVER run `gh project field-list`, `gh project view`, `gh project item-edit`, `--help`, or GraphQL queries.** Always use `~/.omp/scripts/sync-project.sh`:

- **Change stage label + sync Project #5 + verify:**
  ```bash
  ~/.omp/scripts/sync-project.sh <ISSUE_NUM> <TARGET_LABEL>
  ```
  Valid labels: `agent:queued`, `agent:architect`, `agent:dev`, `agent:security`, `agent:review`.
- **Sync Project #5 to an issue's existing label/state:**
  ```bash
  ~/.omp/agent/scripts/sync-project.sh <ISSUE_NUM>
  ```
- **Bulk-sync all open issues:**
  ```bash
  ~/.omp/agent/scripts/sync-project.sh --all
  ```
