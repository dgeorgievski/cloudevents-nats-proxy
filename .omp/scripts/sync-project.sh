#!/usr/bin/env bash
set -xuo pipefail

OWNER="dgeorgievski"
PROJECT_NUM=5
PROJECT_ID="PVT_kwHOAGLNOs4Bt0Ln"
STAGE_FIELD_ID="PVTSSF_lAHOAGLNOs4Bt0Lnzhr7uTk"
STATUS_FIELD_ID="PVTSSF_lAHOAGLNOs4Bt0Lnzhr7t2w"

map_label_to_ids() {
  local label="$1"
  local state="${2:-OPEN}"

  if [[ "$state" == "CLOSED" ]]; then
    STAGE_OPT="d3d9add1"
    STATUS_OPT="98236657"
    return
  fi

  case "$label" in
    agent:queued)    STAGE_OPT="7a6332e7"; STATUS_OPT="f75ad846" ;;
    agent:architect) STAGE_OPT="b6ea9491"; STATUS_OPT="47fc9ee4" ;;
    agent:dev)       STAGE_OPT="9348db12"; STATUS_OPT="47fc9ee4" ;;
    agent:security)  STAGE_OPT="303f0db2"; STATUS_OPT="47fc9ee4" ;;
    agent:review)    STAGE_OPT="66b7a226"; STATUS_OPT="c6020cd2" ;;
    agent:blocked)   STAGE_OPT="a84b0339"; STATUS_OPT="f8473284" ;;
    *)               STAGE_OPT="7a6332e7"; STATUS_OPT="f75ad846" ;;
  esac
}

sync_one() {
  local num="$1"
  local target_label="${2:-}"

  # 1. Swap label if target_label was explicitly provided
  if [[ -n "$target_label" ]]; then
    local current_agent_labels
    current_agent_labels=$(gh issue view "$num" --json labels 2>/dev/null | jq -r '[.labels[]?.name | select(startswith("agent:"))] | join(" ")' 2>/dev/null || echo "")
    echo "current_agent_labels: $current_agent_labels"
    for lbl in $current_agent_labels; do
      gh issue edit "$num" --remove-label "$lbl" >/dev/null 2>&1
    done
    gh issue edit "$num" --remove-label paused >/dev/null 2>&1
    gh issue edit "$num" --add-label "$target_label" >/dev/null 2>&1
  fi

  # 2. Fetch current active agent:* label
  local active_label
  active_label=$(gh issue view "$num" --json labels 2>/dev/null | jq -r '[.labels[]?.name | select(startswith("agent:"))][0] // "agent:queued"' 2>/dev/null || echo "")
  echo "active_label: $active_label"
  if [[ -n "$target_label" && "$active_label" != "$target_label" ]]; then
    echo "ERROR: Expected label '$target_label' on #$num, found '$active_label'" >&2
    return 1
  fi

  # 3. Ensure issue is on Project #5 and resolve ITEM_ID
  local url item_id
  url=$(gh issue view "$num" --json url --jq '.url' 2>/dev/null)
  gh project item-add "$PROJECT_NUM" --owner "$OWNER" --url "$url" >/dev/null 2>&1
  item_id=$(gh project item-list "$PROJECT_NUM" --owner "$OWNER" --format json 2>/dev/null | jq -r ".items[] | select(.content.number == $num) | .id" 2>/dev/null)

  if [[ -z "$item_id" ]]; then
    echo "ERROR: Could not resolve Project #$PROJECT_NUM item ID for #$num" >&2
    return 1
  fi

  # 4. Update Agent Stage and Status columns
  local state
  state=$(gh issue view "$num" --json state --jq '.state' 2>/dev/null)
  map_label_to_ids "$active_label" "$state"

  gh project item-edit \
    --project-id "$PROJECT_ID" \
    --id "$item_id" \
    --field-id "$STAGE_FIELD_ID" \
    --single-select-option-id "$STAGE_OPT" || return 1

  if [[ -n "$STATUS_OPT" ]]; then
    gh project item-edit \
      --project-id "$PROJECT_ID" \
      --id "$item_id" \
      --field-id "$STATUS_FIELD_ID" \
      --single-select-option-id "$STATUS_OPT" || return 1
  fi

  echo "OK: #$num synced -> label=$active_label state=$state"
  return 0
}

if [[ "${1:-}" == "--all" ]]; then
  gh issue list --state open --limit 100 --json number --jq '.[].number' | while read -r n; do
    sync_one "$n"
  done
elif [[ -n "${1:-}" ]]; then
  sync_one "$1" "${2:-}"
else
  echo "Usage: $0 <issue_number> [target_label] | --all" >&2
  exit 1
fi
