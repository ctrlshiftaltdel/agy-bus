#!/usr/bin/env bash
# Bounded GitHub PR CI poller with fail-fast, multi-PR support, and exit-code-8 compatibility.
# Intended to be invoked via agy-bus run_host_command with read_only=True.
#
# Usage:
#   wait_pr_ci.sh [PR_NUMBER ...] [--pr N ...] [--interval SEC] [--max-polls N] [--required-only]
#
# Defaults:
#   --interval 15 --max-polls 36 (~540s of sleep alone; total wall time also includes gh request latency)
#
# Exit codes:
#   0   All checks passed for all specified PR(s)
#   1   One or more checks failed/cancelled, or gh invocation failed
#   2   Invalid arguments
#   124 Timed out (max polls reached while checks were still pending)

set -uo pipefail

PR_NUMS=()
INTERVAL=15
MAX_POLLS=36
REQUIRED_ONLY=0
GRACE_EMPTY_POLLS=3

is_non_negative_int() {
  [[ "$1" =~ ^[0-9]+$ ]]
}

add_pr_arg() {
  local raw="$1"
  local added=0
  local IFS=','
  local part
  for part in $raw; do
    part="${part#\#}"
    if [[ -n "$part" ]]; then
      if [[ "$part" == -* ]] || ! is_non_negative_int "$part" || (( 10#$part <= 0 )); then
        echo "Invalid PR number: $part" >&2
        exit 2
      fi
      PR_NUMS+=("$((10#$part))")
      added=1
    fi
  done
  if [[ "$added" -eq 0 ]]; then
    echo "Invalid PR argument: $raw" >&2
    exit 2
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pr)
      if [[ $# -lt 2 || -z "${2:-}" || "${2:-}" == -* ]]; then
        echo "Missing or invalid value for --pr" >&2
        exit 2
      fi
      add_pr_arg "$2"
      shift 2
      ;;
    --interval)
      if [[ $# -lt 2 || -z "${2:-}" ]] || ! is_non_negative_int "${2:-}"; then
        echo "Invalid value for --interval: '${2:-}' (expected non-negative integer)" >&2
        exit 2
      fi
      INTERVAL="$((10#$2))"
      shift 2
      ;;
    --max-polls)
      if [[ $# -lt 2 || -z "${2:-}" ]] || ! is_non_negative_int "${2:-}" || (( 10#$2 <= 0 )); then
        echo "Invalid value for --max-polls: '${2:-}' (expected positive integer)" >&2
        exit 2
      fi
      MAX_POLLS="$((10#$2))"
      shift 2
      ;;
    --required-only)
      REQUIRED_ONLY=1
      shift
      ;;
    -h|--help)
      sed -n '2,15p' "$0"
      exit 0
      ;;
    -*)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
    *)
      add_pr_arg "$1"
      shift
      ;;
  esac
done

if ! command -v gh >/dev/null 2>&1; then
  echo "ERROR: gh CLI not found in PATH" >&2
  exit 1
fi

if [[ ${#PR_NUMS[@]} -eq 0 ]]; then
  AUTO_PR="$(gh pr view --json number -q .number 2>/dev/null || true)"
  if [[ -z "$AUTO_PR" ]]; then
    echo "ERROR: PR number not provided and could not detect PR for current branch" >&2
    exit 2
  fi
  PR_NUMS=("$AUTO_PR")
fi

# Deduplicate PR numbers while preserving order
UNIQUE_PRS=()
for pr in "${PR_NUMS[@]}"; do
  seen=0
  for existing in "${UNIQUE_PRS[@]+"${UNIQUE_PRS[@]}"}"; do
    if [[ "$existing" == "$pr" ]]; then
      seen=1
      break
    fi
  done
  if [[ "$seen" -eq 0 ]]; then
    UNIQUE_PRS+=("$pr")
  fi
done
PR_NUMS=("${UNIQUE_PRS[@]}")

PR_LIST_DISPLAY=""
for pr in "${PR_NUMS[@]}"; do
  PR_LIST_DISPLAY+="#${pr} "
done
PR_LIST_DISPLAY="${PR_LIST_DISPLAY% }"

echo "=== Waiting for PR ${PR_LIST_DISPLAY} CI checks (interval=${INTERVAL}s, max_polls=${MAX_POLLS}, required_only=${REQUIRED_ONLY}) ==="

# Track remaining (not-yet-passed) PRs across polls
REMAINING_PRS=("${PR_NUMS[@]}")
LAST_PENDING_SUMMARY=""

for ((i = 1; i <= MAX_POLLS; i++)); do
  NEXT_REMAINING=()
  LAST_PENDING_SUMMARY=""

  for PR_NUM in "${REMAINING_PRS[@]}"; do
    GH_ARGS=(pr checks "$PR_NUM" --json name,state,bucket,link)
    if [[ "$REQUIRED_ONLY" -eq 1 ]]; then
      GH_ARGS+=(--required)
    fi

    # gh pr checks returns:
    #   0 = all checks passed
    #   1 = one or more checks failed (or CLI error)
    #   8 = checks are still pending
    RAW_OUT="$(gh "${GH_ARGS[@]}" 2>&1)"
    GH_RC=$?

    PARSE_OUT="$(RAW_JSON="$RAW_OUT" GH_RC="$GH_RC" python3 - <<'PY'
import json, os, sys

raw = os.environ.get("RAW_JSON", "").strip()
gh_rc = int(os.environ.get("GH_RC", "0"))

if not raw:
    print(f"EMPTY|{gh_rc}|")
    sys.exit(0)

try:
    data = json.loads(raw)
except json.JSONDecodeError:
    first_line = raw.splitlines()[0][:200] if raw else ""
    print(f"ERROR|{gh_rc}|{first_line}")
    sys.exit(0)

if not isinstance(data, list):
    print(f"ERROR|{gh_rc}|unexpected JSON payload")
    sys.exit(0)

total = len(data)
if total == 0:
    print(f"EMPTY|{gh_rc}|")
    sys.exit(0)

passed = []
pending = []
failed = []
skipped = []

for item in data:
    name = str(item.get("name") or "unknown")
    bucket = str(item.get("bucket") or "").lower()
    state = str(item.get("state") or "").upper()
    link = str(item.get("link") or "")
    if bucket == "pass":
        passed.append(name)
    elif bucket == "skipping":
        skipped.append(name)
    elif bucket in ("fail", "cancel"):
        failed.append(f"{name} ({state}){': ' + link if link else ''}")
    else:
        pending.append(name)

if failed:
    status = "FAIL"
    detail = "; ".join(failed)
elif pending:
    status = "PENDING"
    detail = ", ".join(pending[:6]) + (f" (+{len(pending)-6} more)" if len(pending) > 6 else "")
else:
    status = "PASS"
    detail = ""

print(f"{status}|{total}|{len(passed)}|{len(skipped)}|{len(pending)}|{len(failed)}|{detail}")
PY
)"

    IFS='|' read -r STATUS F1 F2 F3 F4 F5 F6 <<< "$PARSE_OUT"
    PR_TAG=""
    if [[ ${#PR_NUMS[@]} -gt 1 ]]; then
      PR_TAG=" PR #${PR_NUM}"
    fi

    case "$STATUS" in
      PASS)
        echo "[poll ${i}/${MAX_POLLS}]${PR_TAG} PASS: total=${F1} pass=${F2} skip=${F3} pending=0 fail=0"
        ;;
      FAIL)
        echo "[poll ${i}/${MAX_POLLS}]${PR_TAG} FAIL: total=${F1} pass=${F2} skip=${F3} pending=${F4} fail=${F5}"
        if [[ ${#PR_NUMS[@]} -gt 1 ]]; then
          echo "FAILED checks (PR #${PR_NUM}): ${F6}"
        else
          echo "FAILED checks: ${F6}"
        fi
        exit 1
        ;;
      PENDING)
        echo "[poll ${i}/${MAX_POLLS}]${PR_TAG} PENDING: total=${F1} pass=${F2} skip=${F3} pending=${F4} fail=0 (${F6})"
        NEXT_REMAINING+=("$PR_NUM")
        LAST_PENDING_SUMMARY+="PR #${PR_NUM}: ${F6}; "
        ;;
      EMPTY)
        if [[ "$i" -le "$GRACE_EMPTY_POLLS" ]]; then
          echo "[poll ${i}/${MAX_POLLS}]${PR_TAG} No checks reported yet (gh rc=${F1}); waiting for CI to register..."
          NEXT_REMAINING+=("$PR_NUM")
          LAST_PENDING_SUMMARY+="PR #${PR_NUM}: awaiting check registration; "
        else
          echo "[poll ${i}/${MAX_POLLS}]${PR_TAG} No CI checks found for PR #${PR_NUM} after ${GRACE_EMPTY_POLLS} polls (gh rc=${F1})." >&2
          exit 1
        fi
        ;;
      *)
        echo "[poll ${i}/${MAX_POLLS}]${PR_TAG} gh pr checks error (rc=${F1}): ${F2}" >&2
        if [[ "$i" -ge "$GRACE_EMPTY_POLLS" ]]; then
          exit 1
        fi
        NEXT_REMAINING+=("$PR_NUM")
        LAST_PENDING_SUMMARY+="PR #${PR_NUM}: gh error rc=${F1}; "
        ;;
    esac
  done

  if [[ ${#NEXT_REMAINING[@]} -eq 0 ]]; then
    if [[ ${#PR_NUMS[@]} -gt 1 ]]; then
      echo "ALL PASS: PR ${PR_LIST_DISPLAY}"
    fi
    exit 0
  fi

  REMAINING_PRS=("${NEXT_REMAINING[@]}")
  if [[ "$i" -lt "$MAX_POLLS" ]]; then
    sleep "$INTERVAL"
  fi
done

echo "Timed out after ${MAX_POLLS} polls waiting for PR ${PR_LIST_DISPLAY} CI checks. Remaining: ${LAST_PENDING_SUMMARY%; }" >&2
exit 124
