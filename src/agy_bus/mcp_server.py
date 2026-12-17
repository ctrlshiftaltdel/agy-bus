"""Stdio FastMCP server for agy-bus.

Runs inside the Gemini Desktop Local MCP sandbox. Only reads/writes SQLite and
reads log/capabilities files; never spawns `agy` directly.
"""

from __future__ import annotations

import asyncio
import json
import logging
from logging.handlers import RotatingFileHandler
import re
import shlex
import sys
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import Field

try:
    # mcp 2.x renamed FastMCP -> MCPServer
    from mcp.server.mcpserver import MCPServer as FastMCP
except ImportError:
    from mcp.server.fastmcp import FastMCP  # type: ignore[no-redef]

from mcp.types import ToolAnnotations

from agy_bus import db, worker as worker_mod

SERVER_INSTRUCTIONS = """\
agy-bus bridges this client with the local `agy` CLI through an asynchronous SQLite task queue.
Operating rules:
1. Gemini-first to save agy quota:
   - Handle reading, planning, code review, and normal file edits yourself in this Gemini Task chat (Connected Folders) — 0 agy tokens.
   - For deterministic host-side commands outside the sandbox (pytest/.venv/uv/Python 3.11+, builds, linters, git commit/push, gh pr, SSH), use `run_host_command` (0 agy tokens, 1-5s, inherits full host PATH/Keychain/gitconfig). Set `read_only=True` for non-mutating inspection/monitoring commands — especially multi-line scripts or loops, since automatic read-only detection only covers single-line safe commands (`git status/log/diff`, `gh pr checks/list/view`, `ls`, `cat`, `grep`, `rg`, `sed -n`, `wait_pr_ci.sh`). For PR CI waits, prefer `~/.agy-bus/scripts/wait_pr_ci.sh <PR>` (with `read_only=True`, `timeout_seconds=600`) over ad-hoc bash polling loops or `--watch`. For multi-line Python/JSON snippets, use single-quoted heredoc (`python3 - <<'PY'`) instead of nested `python3 -c "..."` quotes. For long-running mutating/batch scripts (e.g. audio/build pipelines), pass an explicit `timeout_seconds` (e.g. 600-900) instead of relying on the 120s default.
   - Use `enqueue_task` (spawns `agy` AI agent) only when you need autonomous multi-turn coding/debugging, cross-repo parallel refactors, or independent cross-check reviews. Batch commands into a single shell call when possible.
   - Call `get_agy_capabilities` first if you need to check Worker liveness, structured `models`/`agents`, or remaining `usage` quota. If `quota_low` is true or `quota_warnings` is non-empty, delay non-essential agy work or stay on a Gemini model with remaining quota.
2. Enqueue self-contained prompts (goal, scope, constraints, verification command) via `enqueue_task`.
   - Core parameters: `prompt`, `cwd`, `mode` (`accept-edits` | `auto` | `plan`), `model`, `conversation_id`, `timeout_seconds`, `skip_permissions`, `use_sandbox`, plus `extra_args` for occasional advanced flags (e.g. `["--add-dir", "/path"]`, `["--json-schema", "..."]`).
   - When the task needs to run shell commands headlessly (tests, builds, linters), pass `skip_permissions=True` (keeping `use_sandbox=True`, the default): in headless print mode, `mode="accept-edits"` only auto-approves file edits and auto-denies shell commands.
   - Keep targeted compile/unit checks inside `agy` so it can self-fix errors, but offload long full integration suites and CI pipelines to `run_host_command`. If a task adds new network dependencies (e.g. Cargo crates / Python packages), pre-fetch them on the host via `run_host_command` first (`cargo fetch`, `uv sync`) so `--sandbox` does not stall. Instruct `agy` to run verification commands synchronously in the foreground and avoid spawning detached/background commands (the Worker also enforces an automatic root-idle guard if `agy` stalls waiting on background tasks).
   - When `model` is omitted, a Gemini model is selected from the Worker capabilities cache so third-party (Claude/GPT) quota is not used by default.
   - Tasks in different `cwd`s run in parallel; tasks in the same `cwd` serialize automatically.
   - Every new agy task pays a ~25k-token fixed cost; resuming a `conversation_id` reuses agy's cache and cuts new input tokens dramatically. Always reuse the latest `conversation_id` for follow-ups in the same repo.
3. Poll with `get_task_status(task_id, wait_seconds=25)` — waiting is async and non-blocking across parallel calls (capped at 30s).
   - Coding tasks in Git repos automatically include `git_diff_stat` for quick review (including after timeouts or cancellations).
   - Finished tasks also include `token_usage` (this run) and `denied_actions` when agy reports them.
   - Logs stream in real time while `running`; keep `include_log_tail=False` unless checking live progress or debugging failures.
4. `cancel_task(task_id)` works on both `pending` and `running` tasks (terminates the running process group cleanly).
"""

QUOTA_LOW_PERCENT = 20.0


MCP_LOG_MAX_BYTES = 5 * 1024 * 1024
MCP_LOG_BACKUP_COUNT = 2


def _configure_logging(*, attach_file: bool = False) -> None:
    """Configure process logging.

    The file handler is attached only from `main()` so importing this module
    (including under pytest) cannot write the live `.agy_bus/logs/mcp_server.log`.
    """
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stderr)]
    if attach_file:
        try:
            logs_dir = db.get_logs_dir()
            logs_dir.mkdir(parents=True, exist_ok=True)
            handlers.append(
                RotatingFileHandler(
                    logs_dir / "mcp_server.log",
                    maxBytes=MCP_LOG_MAX_BYTES,
                    backupCount=MCP_LOG_BACKUP_COUNT,
                    encoding="utf-8",
                )
            )
        except OSError:
            pass
    logging.basicConfig(
        level=logging.INFO,
        handlers=handlers,
        format="%(asctime)s [agy-bus-mcp] %(levelname)s %(name)s: %(message)s",
        force=True,
    )


# Stderr only at import time — never touch the live log file here.
_configure_logging(attach_file=False)
logger = logging.getLogger("agy_bus.mcp_server")

mcp = FastMCP("agy-bus", instructions=SERVER_INSTRUCTIONS)

PROMPT_PREVIEW_CHARS = 120
WORKER_HEARTBEAT_STALE_SECONDS = 90.0


def _add_optional_fields(target: dict[str, Any], fields: dict[str, Any]) -> dict[str, Any]:
    """Add fields to `target`, omitting None, empty strings/containers and False (numeric 0 is kept)."""
    for key, value in fields.items():
        if value is None or value is False:
            continue
        if isinstance(value, (str, list, tuple, dict, set)) and not value:
            continue
        target[key] = value
    return target


def _parse_usage_remaining_percent(raw: Any) -> float | None:
    """Parse a usage `remaining` field such as '26%' into a float percentage."""
    if raw is None:
        return None
    text = str(raw).strip()
    if text.endswith("%"):
        text = text[:-1].strip()
    try:
        return float(text)
    except ValueError:
        return None


def _quota_warnings(usage: list[Any] | None) -> list[str]:
    """Return human-readable warnings for quota rows at or below QUOTA_LOW_PERCENT."""
    warnings: list[str] = []
    for row in usage or []:
        if not isinstance(row, dict):
            continue
        remaining = row.get("remaining")
        pct = _parse_usage_remaining_percent(remaining)
        if pct is None or pct > QUOTA_LOW_PERCENT:
            continue
        group = row.get("group") or "unknown group"
        metric = row.get("metric") or "quota"
        reset_at = row.get("reset_at")
        reset_note = f" Resets at {reset_at}." if reset_at else ""
        warnings.append(
            f"{group} {metric} is low ({remaining}). "
            f"Delay non-essential agy tasks or stay on Gemini models.{reset_note}"
        )
    return warnings


def _select_default_gemini_model(caps: dict[str, Any] | None = None) -> str | None:
    """Pick a Gemini model ID from the Worker capabilities cache, or None if unavailable."""
    if caps is None:
        caps = db.read_capabilities()
    if not caps:
        return None
    models = caps.get("models")
    if not isinstance(models, list) or not models:
        models = worker_mod.parse_models_output(caps.get("models_raw"))
    gemini_ids: list[str] = []
    for item in models or []:
        model_id = item.get("id") if isinstance(item, dict) else None
        if not isinstance(model_id, str):
            continue
        lowered = model_id.strip().lower()
        if not lowered.startswith("gemini-"):
            continue
        if "orchestrator" in lowered:
            continue
        gemini_ids.append(model_id.strip())
    if not gemini_ids:
        return None
    for suffix in ("-medium", "-low", "-high"):
        for model_id in gemini_ids:
            if model_id.lower().endswith(suffix):
                return model_id
    return gemini_ids[0]


def _read_log_tail(log_path: str, tail_lines: int) -> str:
    """Read the last N lines of a task log file safely."""
    safe_lines = max(1, min(int(tail_lines), 500))
    path = Path(log_path)
    if not path.exists():
        return "(log file not created yet)"
    try:
        with path.open("r", encoding="utf-8", errors="replace") as fh:
            tail = deque(fh, maxlen=safe_lines)
        return "".join(tail)
    except OSError as exc:
        return f"(failed to read log file: {exc})"


def _read_log_activity(log_path: str | None) -> tuple[float | None, str | None]:
    """Return (seconds_since_last_log_write, last_non_empty_line_preview) for a running task."""
    if not log_path:
        return None, None
    path = Path(log_path)
    try:
        st = path.stat()
        age_s = round(max(0.0, time.time() - st.st_mtime), 1)
        with path.open("rb") as fh:
            size = st.st_size
            fh.seek(max(0, size - 4096))
            chunk = fh.read().decode("utf-8", errors="replace")
        last_line: str | None = None
        for raw_line in reversed(chunk.splitlines()):
            cleaned = raw_line.strip()
            if cleaned:
                last_line = cleaned[:120]
                break
        return age_s, last_line
    except OSError:
        return None, None


def _is_corrupted_session_error(summary: str | None) -> bool:
    """Return True when failure summary indicates a corrupted/unresumable agy session."""
    if not summary:
        return False
    low = summary.lower()
    return any(
        marker in low
        for marker in (
            "tool call id",
            "not found in map",
            "conversation not found",
            "invalid conversation",
            "corrupted session",
        )
    )


def _parse_iso_utc(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def _compute_worker_liveness(caps: dict[str, Any] | None) -> tuple[bool, float | None]:
    """Return (worker_alive, heartbeat_age_seconds) from cached capabilities."""
    if not caps or not caps.get("heartbeat_at"):
        return False, None
    hb = _parse_iso_utc(caps.get("heartbeat_at"))
    if hb is None:
        return False, None
    age = max(0.0, (datetime.now(timezone.utc) - hb).total_seconds())
    return age <= WORKER_HEARTBEAT_STALE_SECONDS, round(age, 1)


def _compute_elapsed_seconds(task: dict[str, Any]) -> float | None:
    """Compute elapsed execution seconds for a running or finished task."""
    start_dt = _parse_iso_utc(task.get("started_at"))
    if start_dt is None:
        return None
    if task["status"] in ("done", "failed", "cancelled"):
        end_dt = _parse_iso_utc(task.get("updated_at")) or datetime.now(timezone.utc)
    else:
        end_dt = datetime.now(timezone.utc)
    return round(max(0.0, (end_dt - start_dt).total_seconds()), 1)


_SAFE_READONLY_BINS = frozenset(
    {
        "ls", "ll", "pwd", "cat", "head", "tail", "wc",
        "grep", "egrep", "fgrep", "rg", "fd", "ps", "which", "type",
        "stat", "file", "du", "df", "uname", "date", "env", "printenv",
        "echo", "printf", "true", "false", "sort", "uniq", "cut", "tr",
        "basename", "dirname", "realpath", "readlink", "id", "whoami", "hostname",
        "wait_pr_ci.sh",
    }
)
_READONLY_GIT_SUBCOMMANDS = frozenset(
    {
        "status", "log", "diff", "show", "rev-parse", "describe",
        "ls-files", "ls-tree", "blame", "shortlog", "cat-file",
        "merge-base", "name-rev", "for-each-ref", "show-ref", "rev-list",
    }
)
_READONLY_GIT_BRANCH_FLAGS = frozenset(
    {"-a", "--all", "-r", "--remotes", "-v", "-vv", "--verbose", "--show-current", "-l", "--list"}
)
_READONLY_GH_PAIRS = frozenset(
    {
        ("pr", "view"), ("pr", "list"), ("pr", "checks"), ("pr", "diff"), ("pr", "status"),
        ("issue", "list"), ("issue", "view"), ("issue", "status"),
        ("run", "list"), ("run", "view"),
        ("release", "list"), ("release", "view"),
        ("repo", "view"), ("repo", "list"),
    }
)
_UNSAFE_FIND_FLAGS = frozenset(
    {"-delete", "-exec", "-execdir", "-ok", "-okdir", "-fprint", "-fprintf", "-fls"}
)
_SAFE_STDERR_REDIR_RE = re.compile(r"(?:^|\s)2>(?:&1|/dev/null)(?=\s|$|&&|\|\||;|\|)")


def _split_shell_segments(command: str) -> list[str] | None:
    """Split a single-line shell command on &&, ||, ;, | outside quotes; return None on unsafe syntax."""
    if "\n" in command or "\r" in command:
        return None
    cleaned = _SAFE_STDERR_REDIR_RE.sub(" ", command.strip())
    if not cleaned:
        return None

    segments: list[str] = []
    buf: list[str] = []
    quote: str | None = None
    i = 0
    n = len(cleaned)
    while i < n:
        ch = cleaned[i]
        if quote == "'":
            if ch == "'":
                quote = None
            buf.append(ch)
            i += 1
            continue
        if quote == '"':
            if ch == "\\" and i + 1 < n:
                buf.append(ch)
                buf.append(cleaned[i + 1])
                i += 2
                continue
            if ch == "`" or (ch == "$" and i + 1 < n and cleaned[i + 1] == "("):
                return None
            if ch == '"':
                quote = None
            buf.append(ch)
            i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            buf.append(ch)
            i += 1
            continue
        if ch == "\\" and i + 1 < n:
            buf.append(ch)
            buf.append(cleaned[i + 1])
            i += 2
            continue
        if ch in (">", "<", "`", "(", ")", "{", "}"):
            return None
        if ch == "$" and i + 1 < n and cleaned[i + 1] == "(":
            return None
        if ch == ";":
            seg = "".join(buf).strip()
            if not seg:
                return None
            segments.append(seg)
            buf = []
            i += 1
            continue
        if ch == "&":
            if i + 1 < n and cleaned[i + 1] == "&":
                seg = "".join(buf).strip()
                if not seg:
                    return None
                segments.append(seg)
                buf = []
                i += 2
                continue
            return None
        if ch == "|":
            seg = "".join(buf).strip()
            if not seg:
                return None
            segments.append(seg)
            buf = []
            i += 2 if (i + 1 < n and cleaned[i + 1] == "|") else 1
            continue
        buf.append(ch)
        i += 1

    if quote is not None:
        return None
    tail = "".join(buf).strip()
    if not tail:
        return None
    segments.append(tail)
    return segments


def _is_readonly_segment(segment: str) -> bool:
    try:
        tokens = shlex.split(segment)
    except ValueError:
        return False
    if not tokens or "=" in tokens[0]:
        return False
    cmd = Path(tokens[0]).name
    args = tokens[1:]

    if cmd in _SAFE_READONLY_BINS:
        return True
    if cmd in ("bash", "sh") and args and Path(args[0]).name == "wait_pr_ci.sh":
        return True
    if cmd == "sed":
        has_quiet = False
        for tok in args:
            if tok == "--":
                break
            if tok in ("-n", "--quiet", "--silent"):
                has_quiet = True
            elif tok == "--in-place" or tok.startswith("--in-place="):
                return False
            elif tok.startswith("-") and not tok.startswith("--") and "i" in tok[1:]:
                return False
        return has_quiet
    if cmd == "find":
        return not any(tok in _UNSAFE_FIND_FLAGS for tok in args)
    if cmd == "git":
        idx = 0
        while idx < len(args):
            tok = args[idx]
            if tok in ("-C", "--git-dir", "--work-tree"):
                idx += 2
                continue
            if tok in ("--no-pager", "-P") or tok.startswith(("--git-dir=", "--work-tree=")):
                idx += 1
                continue
            break
        if idx >= len(args):
            return False
        sub = args[idx]
        rest = args[idx + 1 :]
        if sub in _READONLY_GIT_SUBCOMMANDS:
            return True
        if sub == "branch":
            if not rest:
                return True
            i = 0
            while i < len(rest):
                tok = rest[i]
                if tok in _READONLY_GIT_BRANCH_FLAGS:
                    i += 1
                elif tok in ("--merged", "--no-merged", "--contains"):
                    i += 2 if (i + 1 < len(rest) and not rest[i + 1].startswith("-")) else 1
                else:
                    return False
            return True
        if sub == "worktree":
            return bool(rest) and rest[0] == "list"
        if sub == "remote":
            return (not rest) or rest in (["-v"], ["--verbose"]) or rest[0] in ("show", "get-url")
        if sub == "tag":
            if not rest:
                return True
            return any(t in ("-l", "--list") for t in rest) and not any(
                t in ("-d", "--delete", "-a", "-s", "-f", "--force") for t in rest
            )
        return False
    if cmd == "gh":
        if len(args) >= 1 and args[0] == "status":
            return True
        if len(args) >= 2 and (args[0], args[1]) in _READONLY_GH_PAIRS:
            return True
        return False
    return False


def is_readonly_shell_command(command: str) -> bool:
    """Conservatively return True only when every segment of `command` is strictly read-only."""
    segments = _split_shell_segments(command)
    if not segments:
        return False
    return all(_is_readonly_segment(seg) for seg in segments)


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False),
)
def enqueue_task(
    prompt: Annotated[str, Field(description="Complete task instruction for agy (include goal, scope, constraints, and verification command).")],
    cwd: Annotated[str, Field(description="Absolute path to the target working directory (same cwd serializes, different cwds run concurrently).")],
    mode: Annotated[
        Literal["accept-edits", "auto", "plan"],
        Field(description="agy execution mode: 'accept-edits' (default), 'auto' (not available on all accounts), or 'plan' (read-only planning)."),
    ] = "accept-edits",
    model: Annotated[str, Field(description="Optional model ID for --model (call get_agy_capabilities for structured models list). When omitted, a Gemini model is selected from the Worker capabilities cache.")] = "",
    conversation_id: Annotated[str, Field(description="Optional existing conversation ID to resume via --conversation.")] = "",
    timeout_seconds: Annotated[int, Field(description="Optional per-task timeout in seconds (0 uses Worker default).")] = 0,
    skip_permissions: Annotated[bool, Field(description="Pass --dangerously-skip-permissions for headless shell/test commands (allowed by default on Worker).")] = False,
    use_sandbox: Annotated[bool, Field(description="Enable agy --sandbox terminal isolation (default True).")] = True,
    extra_args: Annotated[list[str], Field(description="Optional extra CLI flags forwarded to agy (e.g. ['--add-dir', '/path'] or ['--json-schema', '...']).")] = [],
) -> dict[str, Any]:
    """Enqueue an AI coding task for the host-side `agy` CLI Worker (async SQLite queue; same cwd serializes, different cwds run in parallel).
    Rules (Gemini-first): handle reading, planning, and normal local file edits yourself first (0 agy tokens). For deterministic host commands (pytest/.venv/Python/builds/git commit/push/gh), call `run_host_command` instead (0 agy tokens, 1-5s). Call `enqueue_task` only for autonomous multi-turn refactors, cross-repo parallel coding, or independent cross-checking.
    Pass skip_permissions=True (keep use_sandbox=True) whenever agy must run shell/test commands, and batch verification into a single foreground command (keep targeted compile/unit checks inside agy for self-fixing; offload long full integration suites and CI to `run_host_command`). Pre-fetch new network dependencies on the host via `run_host_command` before enqueueing so `--sandbox` does not stall, and instruct agy not to leave background commands running. Always reuse the previous conversation_id for follow-ups in the same repo to avoid the ~25k-token cold-start cost.
    """
    effective_model = model.strip() if model and model.strip() else (_select_default_gemini_model() or "")
    result = db.enqueue_task(
        prompt=prompt,
        cwd=cwd,
        mode=mode,
        use_sandbox=use_sandbox,
        conversation_id=conversation_id or None,
        model=effective_model or None,
        timeout_seconds=timeout_seconds if timeout_seconds > 0 else None,
        skip_permissions=skip_permissions,
        extra_args=extra_args or None,
    )
    logger.info(
        "Enqueued task %s (cwd=%s, mode=%s, model=%s, extra_args=%d)",
        result["task_id"],
        result["cwd"],
        mode,
        effective_model or "default",
        len(result["extra_args"]),
    )
    response: dict[str, Any] = {
        "task_id": result["task_id"],
        "status": result["status"],
        "log_path": result["log_path"],
        "cwd": result["cwd"],
        "mode": result["mode"],
        "use_sandbox": result["use_sandbox"],
    }
    return _add_optional_fields(
        response,
        {
            "conversation_id": result["conversation_id"],
            "model": result["model"],
            "timeout_seconds": result["timeout_seconds"],
            "skip_permissions": result["skip_permissions"],
            "extra_args": result["extra_args"],
        },
    )


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False),
)
async def run_host_command(
    command: Annotated[str, Field(description="Single shell command line to execute directly on the host via /bin/bash -lc (e.g. '.venv/bin/pytest -q' or 'git push').")],
    cwd: Annotated[str, Field(description="Absolute path to the target working directory (shares same-cwd mutex with agy tasks unless read_only=True or auto-detected as read-only).")],
    timeout_seconds: Annotated[int, Field(description="Per-command timeout in seconds (default 120; set explicitly e.g. 600-900 for long batch scripts).")] = 120,
    wait_seconds: Annotated[int, Field(description="Async wait up to N seconds (0..30, default 12) to return finished output in one call.")] = 12,
    read_only: Annotated[bool, Field(description="Set True for read-only inspection/diagnostic commands (e.g. git status, ps, ls, cat) to bypass same-cwd serialization. Common safe read-only commands are also auto-detected.")] = False,
) -> dict[str, Any]:
    """Run a deterministic shell command directly on the host Worker WITHOUT invoking the agy LLM (0 agy tokens, 1-5s).
    Prefer this over `enqueue_task` for running tests (.venv/pytest/unittest), builds, linters, git commit/push, or gh CLI.
    Inherits host PATH, ~/.gitconfig, SSH/Keychain, and shares per-cwd serialization and live logs with agy tasks (set `read_only=True` for multi-line/loop read-only diagnostics; single-line safe commands and `wait_pr_ci.sh` are auto-detected). For PR CI waits, prefer `~/.agy-bus/scripts/wait_pr_ci.sh <PR>` with `read_only=True` and `timeout_seconds=600`. For multi-line Python/JSON snippets, prefer `python3 - <<'PY'` over nested `python3 -c "..."`. For long mutating/batch scripts, pass an explicit `timeout_seconds` (e.g. 600-900).
    """
    auto_read_only = (not read_only) and is_readonly_shell_command(command)
    effective_read_only = bool(read_only or auto_read_only)
    result = db.enqueue_task(
        prompt=command,
        cwd=cwd,
        mode="plan" if effective_read_only else "accept-edits",
        use_sandbox=False,
        timeout_seconds=timeout_seconds if timeout_seconds > 0 else 120,
        kind="shell",
    )
    logger.info(
        "Enqueued host command %s (cwd=%s read_only=%s auto_read_only=%s)",
        result["task_id"],
        result["cwd"],
        effective_read_only,
        auto_read_only,
    )
    safe_wait = max(0, min(int(wait_seconds), 30))
    if safe_wait > 0:
        return await get_task_status(result["task_id"], wait_seconds=safe_wait)
    return {
        "task_id": result["task_id"],
        "kind": "shell",
        "status": result["status"],
        "log_path": result["log_path"],
        "cwd": result["cwd"],
    }


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
async def get_task_status(
    task_id: Annotated[str, Field(description="Task ID returned by enqueue_task.")],
    include_log_tail: Annotated[bool, Field(description="Include the last tail_lines of the live or finished task log (keep False unless checking progress or debugging).")] = False,
    tail_lines: Annotated[int, Field(description="Number of log lines to return when include_log_tail=True (max 500).")] = 40,
    wait_seconds: Annotated[int, Field(description="Async non-blocking wait up to N seconds (0..30) for the task to reach a terminal state.")] = 0,
) -> dict[str, Any]:
    """Query task status, elapsed time, live activity, exit code, concise summary (<=4000 chars), git_diff_stat, token_usage, denied_actions, and conversation_id.
    Poll with wait_seconds=20..30 for long tasks (async non-blocking, max 30s); keep include_log_tail=False unless inspecting full live progress or debugging failures.
    """
    call_start = time.monotonic()
    safe_wait = max(0, min(int(wait_seconds), 30))
    deadline = call_start + safe_wait
    task = db.get_task(task_id)
    while task is not None and task["status"] in ("pending", "running") and time.monotonic() < deadline:
        await asyncio.sleep(0.15)
        task = db.get_task(task_id)

    if task is None:
        return {
            "found": False,
            "task_id": task_id,
            "error": f"Task not found: {task_id}",
        }

    response: dict[str, Any] = {
        "found": True,
        "task_id": task["id"],
        "status": task["status"],
        "log_path": task["log_path"],
        "cwd": task["cwd"],
        "mode": task["mode"],
        "use_sandbox": task["use_sandbox"],
        "created_at": task["created_at"],
        "updated_at": task["updated_at"],
    }
    _add_optional_fields(
        response,
        {
            "kind": task.get("kind") if task.get("kind") not in (None, "agy") else None,
            "exit_code": task["exit_code"],
            "elapsed_seconds": _compute_elapsed_seconds(task),
            "cancel_requested": task.get("cancel_requested", False),
            "summary": task["summary"],
            "git_diff_stat": task.get("git_diff_stat"),
            "token_usage": task.get("token_usage"),
            "denied_actions": task.get("denied_actions"),
            "conversation_id": task["conversation_id"],
            "model": task.get("model"),
            "effort": task.get("effort"),
            "agent": task.get("agent"),
            "add_dirs": task.get("add_dirs"),
            "json_schema": task.get("json_schema"),
            "continue_latest": task.get("continue_latest", False),
            "timeout_seconds": task.get("timeout_seconds"),
            "project": task.get("project"),
            "remote_agent": task.get("remote_agent", False),
            "extra_args": task.get("extra_args"),
            "started_at": task.get("started_at"),
        }
    )

    if task["status"] == "pending":
        worker_alive, _ = _compute_worker_liveness(db.read_capabilities())
        if not worker_alive:
            response["hint"] = "Task is pending and background Worker heartbeat appears stale/offline. Run `agy-bus doctor` or `agy-bus restart`."
        else:
            response["hint"] = "Task is queued (waiting for worker slot or same-cwd mutex). Call get_task_status with wait_seconds=12."
    elif task["status"] == "running":
        last_log_age_s, last_activity = _read_log_activity(task.get("log_path"))
        _add_optional_fields(
            response,
            {
                "last_log_age_seconds": last_log_age_s,
                "last_activity": last_activity,
            },
        )
        if task.get("cancel_requested"):
            response["hint"] = "Cancellation requested; Worker is terminating the running process."
        else:
            response["hint"] = "Task is still running. Call get_task_status with wait_seconds=25, or set include_log_tail=True to inspect live output."
    elif task["status"] == "done" and task.get("conversation_id"):
        response["hint"] = f'Reuse conversation_id="{task["conversation_id"]}" for follow-ups in this repo.'
    elif task["status"] == "failed":
        if task.get("conversation_id") and _is_corrupted_session_error(task.get("summary")):
            response["hint"] = (
                "Session appears corrupted; retry WITHOUT conversation_id to start a fresh session (inspect details with include_log_tail=True)."
            )
        elif task.get("conversation_id"):
            response["hint"] = (
                f'Inspect failure with include_log_tail=True; reuse conversation_id="{task["conversation_id"]}" if retrying.'
            )
        else:
            response["hint"] = "Inspect failure with include_log_tail=True."

    if include_log_tail:
        response["log_tail"] = _read_log_tail(task["log_path"], tail_lines)
    wait_ms = int((time.monotonic() - call_start) * 1000)
    truncated_flag = 1 if "...[truncated;" in (task.get("summary") or "") else 0
    logger.info(
        "tool=get_task_status task_id=%s kind=%s status=%s wait_ms=%d tail=%d truncated=%d",
        task_id,
        task.get("kind") or "agy",
        task["status"],
        wait_ms,
        1 if include_log_tail else 0,
        truncated_flag,
    )
    return response


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def list_tasks(
    limit: Annotated[int, Field(description="Maximum number of tasks to return (1..200).")] = 10,
    status: Annotated[
        Literal["", "pending", "running", "done", "failed", "cancelled"],
        Field(description="Optional status filter; leave empty to list all statuses."),
    ] = "",
) -> list[dict[str, Any]]:
    """列出最近的任务概览（含截取后的 prompt 预览与耗时）。
    List recent tasks with truncated prompt previews and elapsed duration.
    """
    tasks = db.list_tasks(limit=limit, status=status or None)
    overview: list[dict[str, Any]] = []
    for t in tasks:
        raw_prompt = " ".join(t["prompt"].split())
        preview = (
            raw_prompt
            if len(raw_prompt) <= PROMPT_PREVIEW_CHARS
            else raw_prompt[: PROMPT_PREVIEW_CHARS - 1] + "…"
        )
        item: dict[str, Any] = {
            "task_id": t["id"],
            "status": t["status"],
            "cwd": t["cwd"],
            "mode": t["mode"],
            "prompt_preview": preview,
            "log_path": t["log_path"],
            "created_at": t["created_at"],
            "updated_at": t["updated_at"],
        }
        _add_optional_fields(
            item,
            {
                "kind": t.get("kind") if t.get("kind") not in (None, "agy") else None,
                "exit_code": t["exit_code"],
                "elapsed_seconds": _compute_elapsed_seconds(t),
                "conversation_id": t["conversation_id"],
            }
        )
        overview.append(item)
    return overview


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def cancel_task(
    task_id: Annotated[str, Field(description="Task ID to cancel (supports both 'pending' and 'running' tasks).")],
) -> dict[str, Any]:
    """取消处于 pending 或 running 状态的任务（运行中的任务将由后台 Worker 优雅终止进程树）。
    Cancel a 'pending' task immediately or request termination of a 'running' task.
    """
    result = db.cancel_task(task_id)
    logger.info("Cancel request for %s -> %s", task_id, result["status"])
    return result


@mcp.tool(
    structured_output=False,
    annotations=ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
)
def get_agy_capabilities() -> dict[str, Any]:
    """查询后台 Worker 心跳状态以及本机 agy CLI 的版本、结构化模型列表、Agent 与配额缓存。
    Inspect background Worker liveness and structured local agy CLI capabilities (version, models, agents, usage).
    """
    caps = db.read_capabilities()
    worker_alive, age_sec = _compute_worker_liveness(caps)
    if caps is None:
        return {
            "worker_alive": False,
            "heartbeat_age_seconds": None,
            "message": "No capabilities cache found yet. Start `agy-bus-worker` (or run `agy-bus doctor`) to populate local agy metadata.",
            "bus_dir": str(db.get_bus_dir()),
        }

    enriched = dict(caps)
    if "models" not in enriched:
        enriched["models"] = worker_mod.parse_models_output(enriched.get("models_raw"))
    if "agents" not in enriched:
        enriched["agents"] = worker_mod.parse_agents_output(enriched.get("agents_raw"))
    if "usage" not in enriched:
        enriched["usage"] = worker_mod.parse_usage_output(enriched.get("usage_raw"))
    for raw_key in ("models_raw", "agents_raw", "usage_raw"):
        enriched.pop(raw_key, None)

    quota_warnings = _quota_warnings(enriched.get("usage"))
    return {
        **enriched,
        "worker_alive": worker_alive,
        "heartbeat_age_seconds": age_sec,
        "bus_dir": str(db.get_bus_dir()),
        "quota_low": bool(quota_warnings),
        "quota_warnings": quota_warnings,
    }


@mcp.resource("agy://capabilities")
def capabilities_resource() -> str:
    """MCP resource exposing Worker liveness and cached local agy CLI capabilities."""
    return json.dumps(get_agy_capabilities(), ensure_ascii=False, indent=2)


def main() -> None:
    """Entry point for stdio MCP server."""
    import os

    _configure_logging(attach_file=True)
    logger.info("Starting agy-bus-mcp (pid=%s, bus_dir=%s)", os.getpid(), db.get_bus_dir())
    try:
        db.init_db()
        logger.info("SQLite initialized; entering stdio loop")
        mcp.run(transport="stdio")
    except Exception:
        logger.exception("Fatal error in agy-bus-mcp")
        raise
    finally:
        logger.info("agy-bus-mcp exiting")


if __name__ == "__main__":
    main()
