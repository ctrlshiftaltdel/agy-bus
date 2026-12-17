#!/usr/bin/env bash
# Bounded GitHub PR CI poller with fail-fast and exit-code-8 compatibility.
# Intended to be invoked via agy-bus run_host_command with read_only=True.
#
# Usage:
#   wait_pr_ci.sh [PR_NUMBER] [--interval SEC] [--max-polls N] [--required-only]
#
# Exit codes:
#   0   All checks passed
#   1   One or more checks failed/cancelled, or gh invocation failed
#   2   Invalid arguments
#   124 Timed out (max polls reached while checks were still pending)

set -uo pipefail

PR_NUM=""
INTERVAL=15
MAX_POLLS=40
REQUIRED_ONLY=0
GRACE_EMPTY_POLLS=3

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pr)
      PR_NUM="${2:-}"
      shift 2
      ;;
    --interval)
      INTERVAL="${2:-15}"
      shift 2
      ;;
    --max-polls)
      MAX_POLLS="${2:-40}"
      shift 2
      ;;
    --required-only)
      REQUIRED_ONLY=1
      shift
      ;;
    -h|--help)
      sed -n '2,12p' "$0"
      exit 0
      ;;
    -*)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
    *)
      if [[ -z "$PR_NUM" ]]; then
        PR_NUM="$1"
        shift
      else
        echo "Unexpected positional argument: $1" >&2
        exit 2
      fi
      ;;
  esac
done

if ! command -v gh >/dev/null 2>&1; then
  echo "ERROR: gh CLI not found in PATH" >&2
  exit 1
fi

if [[ -z "$PR_NUM" ]]; then
  PR_NUM="$(gh pr view --json number -q .number 2>/dev/null || true)"
  if [[ -z "$PR_NUM" ]]; then
    echo "ERROR: PR number not provided and could not detect PR for current branch" >&2
    exit 2
  fi
fi

GH_ARGS=(pr checks "$PR_NUM" --json name,state,bucket,link)
if [[ "$REQUIRED_ONLY" -eq 1 ]]; then
  GH_ARGS+=(--required)
fi

echo "=== Waiting for PR #${PR_NUM} CI checks (interval=${INTERVAL}s, max_polls=${MAX_POLLS}, required_only=${REQUIRED_ONLY}) ==="

for ((i = 1; i <= MAX_POLLS; i++)); do
  # gh pr checks returns:
  #   0 = all checks passed
  #   1 = one or more checks failed (or CLI error)
  #   8 = checks are still pending
  RAW_OUT="$(gh "${GH_ARGS[@]}" 2>&1)"
  GH_RC=$?

  # Extract JSON array if gh succeeded or returned 1/8 with valid JSON payload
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

  case "$STATUS" in
    PASS)
      echo "[poll ${i}/${MAX_POLLS}] PASS: total=${F1} pass=${F2} skip=${F3} pending=0 fail=0"
      exit 0
      ;;
    FAIL)
      echo "[poll ${i}/${MAX_POLLS}] FAIL: total=${F1} pass=${F2} skip=${F3} pending=${F4} fail=${F5}"
      echo "FAILED checks: ${F6}"
      exit 1
      ;;
    PENDING)
      echo "[poll ${i}/${MAX_POLLS}] PENDING: total=${F1} pass=${F2} skip=${F3} pending=${F4} fail=0 (${F6})"
      ;;
    EMPTY)
      if [[ "$i" -le "$GRACE_EMPTY_POLLS" ]]; then
        echo "[poll ${i}/${MAX_POLLS}] No checks reported yet (gh rc=${F1}); waiting for CI to register..."
      else
        echo "[poll ${i}/${MAX_POLLS}] No CI checks found for PR #${PR_NUM} after ${GRACE_EMPTY_POLLS} polls (gh rc=${F1})." >&2
        exit 1
      fi
      ;;
    *)
      echo "[poll ${i}/${MAX_POLLS}] gh pr checks error (rc=${F1}): ${F2}" >&2
      if [[ "$i" -ge "$GRACE_EMPTY_POLLS" ]]; then
        exit 1
      fi
      ;;
  esac

  if [[ "$i" -lt "$MAX_POLLS" ]]; then
    sleep "$INTERVAL"
  fi
done

echo "Timed out after ${MAX_POLLS} polls waiting for PR #${PR_NUM} CI checks." >&2
exit 124
