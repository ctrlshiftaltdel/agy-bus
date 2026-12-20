"""Background concurrent worker for agy-bus.

Polls the SQLite queue, spawns `agy` CLI subprocesses concurrently across
different working directories (while serializing tasks targeting the same cwd),
streams logs in real time, supports cancelling running tasks cleanly, collects
git diff summaries, writes concise summaries back to SQLite, and maintains a
cached `capabilities.json` (agy version, structured models/agents/usage, heartbeat).

Designed for macOS (compatible with POSIX environments).
"""

from __future__ import annotations

import json
import logging
from logging.handlers import RotatingFileHandler
import os
import platform
import shutil
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import IO, Any

from agy_bus import db

WORKER_LOG_MAX_BYTES = 5 * 1024 * 1024
WORKER_LOG_BACKUP_COUNT = 3

logging.basicConfig(
    level=logging.INFO,
    stream=sys.stderr,
    format="%(asctime)s [agy-bus-worker] %(levelname)s: %(message)s",
)
logger = logging.getLogger("agy_bus.worker")


def _configure_worker_logging(bus_dir: Path | None = None, *, attach_file: bool = True) -> None:
    """Configure rotating file logging for the background worker."""
    fmt = logging.Formatter("%(asctime)s [agy-bus-worker] %(levelname)s: %(message)s")
    root = logging.getLogger()
    root.setLevel(logging.INFO)

    for h in list(root.handlers):
        if getattr(h, "_agy_worker_handler", False):
            root.removeHandler(h)
            try:
                h.close()
            except OSError:
                pass

    if not attach_file:
        return

    try:
        logs_dir = db.get_logs_dir(bus_dir)
        logs_dir.mkdir(parents=True, exist_ok=True)
        fh = RotatingFileHandler(
            logs_dir / "worker.log",
            maxBytes=WORKER_LOG_MAX_BYTES,
            backupCount=WORKER_LOG_BACKUP_COUNT,
            encoding="utf-8",
        )
        fh.setLevel(logging.INFO)
        fh.setFormatter(fmt)
        setattr(fh, "_agy_worker_handler", True)
        root.addHandler(fh)
        # Keep launchd stderr clean for fatal errors while tty runs still show INFO.
        if not sys.stderr.isatty():
            for h in root.handlers:
                if isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler):
                    h.setLevel(logging.ERROR)
    except OSError:
        pass


def _default_agy_bin() -> str:
    found = shutil.which("agy")
    if found:
        return found
    home = Path.home()
    candidates = (
        Path("/opt/homebrew/bin/agy"),
        Path("/usr/local/bin/agy"),
        home / ".local" / "bin" / "agy",
    )
    for candidate in candidates:
        if candidate.exists():
            return str(candidate)
    return "agy"


DEFAULT_AGY_BIN = _default_agy_bin()
DEFAULT_POLL_INTERVAL = 0.2
DEFAULT_MAX_WORKERS = 3
DEFAULT_MAX_SHELL_WORKERS = 5
DEFAULT_TASK_TIMEOUT = 1800
DEFAULT_IDLE_TIMEOUT = 600
DEFAULT_ROOT_IDLE_TIMEOUT = 75
DEFAULT_STARTUP_RETRY_MAX = 2
DEFAULT_STARTUP_RETRY_DELAY = 3.0
DEFAULT_CAPABILITIES_INTERVAL = 600.0
DEFAULT_HEARTBEAT_INTERVAL = 20.0
DEFAULT_PRUNE_INTERVAL = 21600.0
DEFAULT_PRUNE_EVERY_N_TASKS = 100
DEFAULT_RETENTION_DAYS = 7
DEFAULT_RETENTION_MIN = 50
DEFAULT_RETENTION_MAX = 500
DEFAULT_TASK_LOG_MAX_BYTES = 2 * 1024 * 1024
DEFAULT_SHELL_NOTIFY_THRESHOLD_SECONDS = 60.0
MAX_SUMMARY_CHARS = 4000
MAX_GIT_DIFF_CHARS = 600


def _env_bool(name: str, default: bool = True) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off", "")


@dataclass
class WorkerConfig:
    bus_dir: Path
    agy_bin: str = DEFAULT_AGY_BIN
    poll_interval: float = DEFAULT_POLL_INTERVAL
    max_workers: int = DEFAULT_MAX_WORKERS
    max_shell_workers: int = DEFAULT_MAX_SHELL_WORKERS
    task_timeout: int = DEFAULT_TASK_TIMEOUT
    idle_timeout: int = DEFAULT_IDLE_TIMEOUT
    root_idle_timeout: int = DEFAULT_ROOT_IDLE_TIMEOUT
    startup_retry_max: int = DEFAULT_STARTUP_RETRY_MAX
    startup_retry_delay: float = DEFAULT_STARTUP_RETRY_DELAY
    notify: bool = True
    allow_skip_permissions: bool = True
    allow_host_commands: bool = True
    capabilities_interval: float = DEFAULT_CAPABILITIES_INTERVAL
    heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL
    prune_interval: float = DEFAULT_PRUNE_INTERVAL
    prune_every_n_tasks: int = DEFAULT_PRUNE_EVERY_N_TASKS
    retention_days: int = DEFAULT_RETENTION_DAYS
    retention_min: int = DEFAULT_RETENTION_MIN
    retention_max: int = DEFAULT_RETENTION_MAX
    task_log_max_bytes: int = DEFAULT_TASK_LOG_MAX_BYTES

    @classmethod
    def from_env(cls) -> "WorkerConfig":
        return cls(
            bus_dir=db.get_bus_dir(),
            agy_bin=os.environ.get("AGY_BIN", DEFAULT_AGY_BIN),
            poll_interval=max(0.1, float(os.environ.get("AGY_POLL_INTERVAL", str(DEFAULT_POLL_INTERVAL)))),
            max_workers=max(1, int(os.environ.get("AGY_MAX_WORKERS", str(DEFAULT_MAX_WORKERS)))),
            max_shell_workers=max(
                1,
                int(os.environ.get("AGY_MAX_SHELL_WORKERS", str(DEFAULT_MAX_SHELL_WORKERS))),
            ),
            task_timeout=max(1, int(os.environ.get("AGY_TASK_TIMEOUT", str(DEFAULT_TASK_TIMEOUT)))),
            idle_timeout=max(0, int(os.environ.get("AGY_IDLE_TIMEOUT", str(DEFAULT_IDLE_TIMEOUT)))),
            root_idle_timeout=max(
                0,
                int(os.environ.get("AGY_ROOT_IDLE_TIMEOUT", str(DEFAULT_ROOT_IDLE_TIMEOUT))),
            ),
            startup_retry_max=max(0, int(os.environ.get("AGY_STARTUP_RETRY_MAX", str(DEFAULT_STARTUP_RETRY_MAX)))),
            startup_retry_delay=max(
                0.0,
                float(os.environ.get("AGY_STARTUP_RETRY_DELAY", str(DEFAULT_STARTUP_RETRY_DELAY))),
            ),
            notify=_env_bool("AGY_NOTIFY", default=True),
            allow_skip_permissions=_env_bool("AGY_ALLOW_SKIP_PERMISSIONS", default=True),
            allow_host_commands=_env_bool("AGY_ALLOW_HOST_COMMANDS", default=True),
            capabilities_interval=max(
                30.0,
                float(os.environ.get("AGY_CAPABILITIES_INTERVAL", str(DEFAULT_CAPABILITIES_INTERVAL))),
            ),
            prune_interval=max(
                60.0,
                float(os.environ.get("AGY_PRUNE_INTERVAL", str(DEFAULT_PRUNE_INTERVAL))),
            ),
            prune_every_n_tasks=max(
                0,
                int(os.environ.get("AGY_PRUNE_EVERY_N_TASKS", str(DEFAULT_PRUNE_EVERY_N_TASKS))),
            ),
            retention_days=max(0, int(os.environ.get("AGY_RETENTION_DAYS", str(DEFAULT_RETENTION_DAYS)))),
            retention_min=max(0, int(os.environ.get("AGY_RETENTION_MIN", str(DEFAULT_RETENTION_MIN)))),
            retention_max=max(0, int(os.environ.get("AGY_RETENTION_MAX", str(DEFAULT_RETENTION_MAX)))),
            task_log_max_bytes=max(
                0,
                int(os.environ.get("AGY_TASK_LOG_MAX_BYTES", str(DEFAULT_TASK_LOG_MAX_BYTES))),
            ),
        )


def truncate_summary(text: str, max_chars: int = MAX_SUMMARY_CHARS) -> str:
    """Trim whitespace and truncate summary cleanly within max_chars."""
    cleaned = text.strip()
    if len(cleaned) <= max_chars:
        return cleaned
    suffix = "\n...[truncated; see log_path for full output]"
    budget = max(0, max_chars - len(suffix))
    return cleaned[:budget].rstrip() + suffix


def truncate_git_diff_stat(text: str, max_chars: int = MAX_GIT_DIFF_CHARS) -> str:
    """Truncate git status/diff stat while preserving the trailing summary line (e.g. N files changed)."""
    cleaned = text.strip()
    if len(cleaned) <= max_chars:
        return cleaned
    lines = cleaned.splitlines()
    last_line = lines[-1].strip() if lines else ""
    looks_like_stat_tail = (
        len(lines) >= 2
        and "changed" in last_line
        and any(tok in last_line for tok in ("file", "insertion", "deletion"))
    )
    if not looks_like_stat_tail:
        return truncate_summary(cleaned, max_chars)

    marker = "\n...[truncated; see log_path for full diff]\n"
    tail_block = marker + last_line
    head_budget = max_chars - len(tail_block)
    if head_budget < 40:
        return truncate_summary(cleaned, max_chars)
    head_text = "\n".join(lines[:-1])[:head_budget].rstrip()
    return head_text + tail_block


def truncate_tail_summary(text: str, max_chars: int = MAX_SUMMARY_CHARS) -> str:
    """Keep the trailing output (final conclusions, test results, tracebacks) within max_chars."""
    cleaned = text.strip()
    if len(cleaned) <= max_chars:
        return cleaned
    prefix = "...[truncated; showing tail; see log_path for full output]\n"
    budget = max(0, max_chars - len(prefix))
    return prefix + cleaned[-budget:].lstrip()


def format_shell_summary(header: str | None, output: str, max_chars: int = MAX_SUMMARY_CHARS) -> str:
    """Preserve a leading status/error header while keeping the trailing shell output."""
    if not header:
        return truncate_tail_summary(output, max_chars)
    clean_header = header.strip()
    clean_out = output.strip()
    if not clean_out:
        return truncate_summary(clean_header, max_chars)
    combined = f"{clean_header}\n{clean_out}"
    if len(combined) <= max_chars:
        return combined
    tail_budget = max_chars - len(clean_header) - 1
    if tail_budget < 120:
        return truncate_tail_summary(combined, max_chars)
    return f"{clean_header}\n{truncate_tail_summary(clean_out, tail_budget)}"


def finished_task_log_level(kind: str, status: str, exit_code: int | None) -> int:
    """Return WARNING for timeouts, internal/signal failures, or agy failures; INFO for routine shell non-zero exits."""
    if exit_code == 124:
        return logging.WARNING
    if status == "failed":
        if kind != "shell":
            return logging.WARNING
        if exit_code is None or exit_code < 0:
            return logging.WARNING
    return logging.INFO


def _extract_conversation_id(obj: Any) -> str | None:
    """Recursively look for conversation/session ID fields in a JSON object."""
    if not isinstance(obj, dict):
        return None
    for key in ("conversation_id", "conversationId", "session_id", "sessionId"):
        val = obj.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    for nested_key in ("metadata", "meta", "result", "data", "session"):
        nested = obj.get(nested_key)
        if isinstance(nested, dict):
            found = _extract_conversation_id(nested)
            if found:
                return found
    return None


def _extract_summary_text(obj: Any) -> str | None:
    """Extract human-readable summary text from a parsed JSON response object."""
    if not isinstance(obj, dict):
        return None
    for key in ("result", "response", "output", "text", "summary", "message", "content", "error"):
        val = obj.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
        if isinstance(val, dict):
            nested = _extract_summary_text(val)
            if nested:
                return nested
        if isinstance(val, list):
            parts: list[str] = []
            for item in val:
                if isinstance(item, str) and item.strip():
                    parts.append(item.strip())
                elif isinstance(item, dict):
                    part = _extract_summary_text(item)
                    if part:
                        parts.append(part)
            if parts:
                return "\n".join(parts)
    return None


def parse_agy_error(stdout: str, stderr: str) -> str | None:
    """Extract the primary failure reason from agy stream-json result or AGY_ERROR stderr."""
    result_error: str | None = None
    for obj in _iter_json_lines(stdout):
        if obj.get("event") == "result" and isinstance(obj.get("result"), dict):
            err = obj["result"].get("error")
            if isinstance(err, str) and err.strip():
                result_error = err.strip()
        elif isinstance(obj.get("error"), str) and obj["error"].strip():
            result_error = obj["error"].strip()

    stderr_error: str | None = None
    for line in stderr.splitlines():
        marker = "AGY_ERROR:"
        if marker in line:
            raw_json = line.split(marker, 1)[1].strip()
            try:
                payload = json.loads(raw_json)
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict):
                for key in ("short_error", "error", "message"):
                    val = payload.get(key)
                    if isinstance(val, str) and val.strip():
                        stderr_error = val.strip()
                        break

    if stderr_error:
        return stderr_error
    if result_error:
        return result_error
    if stderr.strip():
        return stderr.strip()
    return None


def is_quota_exhausted_error(stdout: str, stderr: str) -> bool:
    """Return True when agy failed due to a 429 / RESOURCE_EXHAUSTED quota error."""
    combined = f"{parse_agy_error(stdout, stderr) or ''}\n{stderr}".lower()
    return any(
        token in combined
        for token in ("resource_exhausted", "code 429", "\"error_code\":429", "\"error_code\": 429", "quota reached")
    )


def is_root_agent_idle_line(line: str) -> bool:
    """Return True when stderr reports that the root agy agent is idle waiting on background tasks."""
    return "root agent idle; waiting for" in line.lower()


def _is_progress_stream_line(line: str) -> bool:
    """Return True when a stdout stream-json line represents new agent progress."""
    line_s = line.strip()
    if not line_s.startswith("{"):
        return False
    try:
        obj = json.loads(line_s)
    except json.JSONDecodeError:
        return False
    return isinstance(obj, dict) and obj.get("event") in ("step_update", "result")


def is_transient_startup_error(stdout: str, stderr: str) -> bool:
    """Return True when agy failed on a transient network/proxy hiccup before running any turn."""
    if is_quota_exhausted_error(stdout, stderr):
        return False
    combined = f"{parse_agy_error(stdout, stderr) or ''}\n{stderr}\n{stdout}".lower()
    if "invalid_argument" in combined:
        return False
    return any(
        token in combined
        for token in (
            "eligibility check failed",
            "unexpected eof",
            ": eof",
            "connection reset by peer",
            "tls handshake timeout",
            "i/o timeout",
            "temporary failure in name resolution",
            "dial tcp",
        )
    )


def parse_agy_output(stdout: str, stderr: str, *, prefer_error: bool = False) -> tuple[str | None, str]:
    """Parse agy stdout/stderr supporting single JSON, NDJSON, and plain-text fallback.

    When ``prefer_error`` is True (non-zero exit), structured error payloads from
    ``result.error`` or ``AGY_ERROR`` on stderr take precedence over earlier assistant text.

    Returns:
        (conversation_id, truncated_summary)
    """
    conv_id: str | None = None
    summary_text: str | None = None
    stripped = stdout.strip()

    if stripped:
        # 1. Try parsing the entire stdout as a single JSON object.
        try:
            parsed = json.loads(stripped)
            if isinstance(parsed, dict):
                conv_id = _extract_conversation_id(parsed)
                summary_text = _extract_summary_text(parsed) or json.dumps(parsed, ensure_ascii=False)
        except json.JSONDecodeError:
            # 2. Try NDJSON (stream-json): scan lines, capture the latest conversation_id
            #    and latest non-empty text/result so trailing stats/done events don't mask summary.
            last_obj: dict[str, Any] | None = None
            last_text: str | None = None
            for line in stripped.splitlines():
                line_s = line.strip()
                if not line_s or not line_s.startswith("{"):
                    continue
                try:
                    obj = json.loads(line_s)
                except json.JSONDecodeError:
                    continue
                if isinstance(obj, dict):
                    last_obj = obj
                    found_id = _extract_conversation_id(obj)
                    if found_id:
                        conv_id = found_id
                    found_text = _extract_summary_text(obj)
                    if found_text:
                        last_text = found_text
            if last_text:
                summary_text = last_text
            elif last_obj is not None:
                summary_text = json.dumps(last_obj, ensure_ascii=False)

    if prefer_error:
        err_text = parse_agy_error(stdout, stderr)
        if err_text:
            summary_text = err_text

    # 3. Plain-text fallback
    if not summary_text:
        if stripped:
            summary_text = stripped
        elif stderr.strip():
            summary_text = stderr.strip()
        else:
            summary_text = "(no output)"

    if prefer_error:
        return conv_id, truncate_summary(summary_text, MAX_SUMMARY_CHARS)
    return conv_id, truncate_tail_summary(summary_text, MAX_SUMMARY_CHARS)


USAGE_KEYS = ("input_tokens", "output_tokens", "cache_read_tokens", "total_tokens")


def _iter_json_lines(stdout: str) -> Any:
    for line in stdout.splitlines():
        line_s = line.strip()
        if not line_s.startswith("{"):
            continue
        try:
            obj = json.loads(line_s)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict):
            yield obj


def parse_run_stats(stdout: str) -> tuple[dict[str, int] | None, list[str]]:
    """Extract this run's agy token usage and auto-denied tool actions from stream-json output.

    agy reports cumulative conversation usage on the final `result` event, so for resumed
    conversations the per-run cost is the sum of usage on this run's finished steps.
    """
    step_total = dict.fromkeys(USAGE_KEYS, 0)
    has_steps = False
    result_usage: dict[str, int] | None = None
    denied: list[str] = []
    for obj in _iter_json_lines(stdout):
        step = obj.get("step_update")
        if isinstance(step, dict) and step.get("state") == "DONE" and isinstance(step.get("usage"), dict):
            has_steps = True
            for key in USAGE_KEYS:
                step_total[key] += int(step["usage"].get(key) or 0)
        result = obj.get("result")
        if obj.get("event") == "result" and isinstance(result, dict):
            if isinstance(result.get("usage"), dict):
                result_usage = {key: int(result["usage"].get(key) or 0) for key in USAGE_KEYS}
            for item in result.get("denied_actions") or ():
                if isinstance(item, dict) and item.get("action"):
                    denied.append(str(item["action"]))
    return (step_total if has_steps else result_usage), denied


def _short_params(params: Any, limit: int = 120) -> str:
    if not isinstance(params, dict):
        return ""
    text = " ".join(f"{k}={v}" for k, v in params.items())
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def format_stream_line(line: str) -> str:
    """Render one agy stream-json line as human-readable log text ("" to skip it)."""
    line_s = line.strip()
    if not line_s.startswith("{"):
        return line
    try:
        obj = json.loads(line_s)
    except json.JSONDecodeError:
        return line
    if not isinstance(obj, dict):
        return line
    event = obj.get("event")
    if event == "init":
        return f"[init] conversation_id={obj.get('conversation_id')}\n"
    if event == "step_update":
        step = obj.get("step_update") or {}
        if step.get("text_delta"):
            return str(step["text_delta"])
        if step.get("step_type") == "tool" and step.get("state") in ("DONE", "ERROR"):
            info = step.get("tool_info") or {}
            name = step.get("tool_name") or info.get("name") or "tool"
            params = _short_params(info.get("parameters"))
            if step.get("state") == "ERROR":
                err = info.get("error") or {}
                msg = str(err.get("message") if isinstance(err, dict) else err).splitlines()[0][:200]
                return f"✗ {name} {params} -> {msg}\n"
            return f"→ {name} {params}\n"
        return ""
    if event == "result":
        result = obj.get("result") or {}
        usage = result.get("usage") or {}
        parts = [f"[result] status={result.get('status')}", f"turns={result.get('num_turns')}"]
        if usage:
            parts.append(f"conversation_tokens={usage.get('total_tokens')}")
        denied = [d.get("action") for d in result.get("denied_actions") or () if isinstance(d, dict)]
        if denied:
            parts.append(f"denied_actions={','.join(map(str, denied))}")
        if result.get("error"):
            parts.append(f"error={result['error']}")
        return " ".join(parts) + "\n"
    return line


def parse_models_output(raw: str | None) -> list[dict[str, str]]:
    """Parse `agy models` TSV or plain-line output into structured model entries."""
    if not raw:
        return []
    models: list[dict[str, str]] = []
    for line in raw.splitlines():
        line_s = line.strip()
        if not line_s:
            continue
        if "\t" in line_s:
            model_id, label = line_s.split("\t", 1)
            models.append({"id": model_id.strip(), "label": label.strip()})
        else:
            models.append({"id": line_s, "label": line_s})
    return models


def parse_agents_output(raw: str | None) -> list[str]:
    """Parse `agy agents` output into a clean list of agent names."""
    if not raw:
        return []
    agents: list[str] = []
    for line in raw.splitlines():
        line_s = line.strip()
        if not line_s:
            continue
        name = line_s.split("\t", 1)[0].strip()
        if name:
            agents.append(name)
    return agents


def parse_usage_output(raw: str | None) -> list[dict[str, str]]:
    """Parse `agy usage` TSV output into structured quota rows."""
    if not raw:
        return []
    rows: list[dict[str, str]] = []
    for line in raw.splitlines():
        line_s = line.strip()
        if not line_s:
            continue
        parts = [p.strip() for p in line_s.split("\t")]
        if len(parts) >= 3:
            entry = {
                "group": parts[0],
                "metric": parts[1],
                "remaining": parts[2],
            }
            if len(parts) >= 4 and parts[3]:
                entry["reset_at"] = parts[3]
            rows.append(entry)
        else:
            rows.append({"raw": line_s})
    return rows


def build_agy_command(
    task: dict[str, Any],
    agy_bin: str,
    allow_skip_permissions: bool = False,
) -> list[str]:
    """Build the agy CLI command line for non-interactive execution."""
    if task.get("skip_permissions") and not allow_skip_permissions:
        raise PermissionError(
            "Task requested skip_permissions (--dangerously-skip-permissions), "
            "which is disabled on the Worker (AGY_ALLOW_SKIP_PERMISSIONS=0). "
            "Unset it or set AGY_ALLOW_SKIP_PERMISSIONS=1 on the Worker to allow it."
        )

    cmd = [
        agy_bin,
        "-p",
        task["prompt"],
        "--output-format",
        "stream-json",
        "--mode",
        task["mode"],
    ]
    if task.get("use_sandbox", True):
        cmd.append("--sandbox")
    conv_id = task.get("conversation_id")
    if conv_id:
        cmd.extend(["--conversation", str(conv_id)])
    elif task.get("continue_latest"):
        cmd.append("--continue")
    model = task.get("model")
    if model:
        cmd.extend(["--model", str(model)])
    effort = task.get("effort")
    if effort:
        cmd.extend(["--effort", str(effort)])
    agent = task.get("agent")
    if agent:
        cmd.extend(["--agent", str(agent)])
    for extra_dir in task.get("add_dirs") or ():
        if extra_dir:
            cmd.extend(["--add-dir", str(extra_dir)])
    json_schema = task.get("json_schema")
    if json_schema:
        cmd.extend(["--json-schema", str(json_schema)])
    timeout_seconds = task.get("timeout_seconds")
    if timeout_seconds and int(timeout_seconds) > 0:
        cmd.extend(["--print-timeout", f"{int(timeout_seconds)}s"])
    # agy implements plan mode via slash-command expansion; with this flag agy warns
    # "--mode plan has no effect" and runs without plan mode.
    if task.get("disable_slash_commands") and task["mode"] != "plan":
        cmd.append("--disable-slash-commands")
    settings = task.get("settings")
    if settings:
        cmd.extend(["--settings", str(settings)])
    project = task.get("project")
    if project:
        cmd.extend(["--project", str(project)])
    if task.get("remote_agent"):
        cmd.append("--remote-agent")
    if task.get("skip_permissions") and allow_skip_permissions:
        cmd.append("--dangerously-skip-permissions")
    for raw_arg in task.get("extra_args") or ():
        arg = str(raw_arg).strip()
        if not arg:
            continue
        if arg == "--dangerously-skip-permissions" and not allow_skip_permissions:
            raise PermissionError(
                "Task requested --dangerously-skip-permissions via extra_args, "
                "which is disabled on the Worker (AGY_ALLOW_SKIP_PERMISSIONS=0)."
            )
        if arg == "--disable-slash-commands" and task["mode"] == "plan":
            continue
        cmd.append(arg)
    return cmd


def build_shell_command(
    task: dict[str, Any],
    allow_host_commands: bool = True,
) -> list[str]:
    """Build a direct host-side shell command line without invoking the agy LLM."""
    if not allow_host_commands:
        raise PermissionError(
            "Host shell commands are disabled on the Worker (AGY_ALLOW_HOST_COMMANDS=0). "
            "Unset it or set AGY_ALLOW_HOST_COMMANDS=1 on the Worker to allow run_host_command."
        )
    shell_bin = "/bin/bash" if Path("/bin/bash").exists() else (shutil.which("bash") or "/bin/sh")
    return [shell_bin, "-lc", task["prompt"]]


def _probe_agy_subcommand(agy_bin: str, args: list[str], timeout: float = 8.0) -> str | None:
    """Run a read-only agy subcommand and return trimmed output, or None on failure."""
    try:
        proc = subprocess.run(
            [agy_bin, *args],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        out = (proc.stdout or "").strip()
        if proc.returncode == 0 and out:
            return out
        return None
    except Exception:
        return None


def collect_agy_capabilities(config: WorkerConfig, started_at: str) -> dict[str, Any]:
    """Probe local agy CLI metadata so MCP clients can inspect models/agents without breaking sandbox."""
    now = db.utc_now_iso()
    version_out = _probe_agy_subcommand(config.agy_bin, ["--version"])
    models_out = _probe_agy_subcommand(config.agy_bin, ["models"])
    agents_out = _probe_agy_subcommand(config.agy_bin, ["agents"])
    usage_out = _probe_agy_subcommand(config.agy_bin, ["usage"])

    return {
        "worker_pid": os.getpid(),
        "worker_started_at": started_at,
        "heartbeat_at": now,
        "capabilities_refreshed_at": now,
        "platform": platform.system(),
        "agy_bin": config.agy_bin,
        "agy_version": version_out,
        "max_workers": config.max_workers,
        "max_shell_workers": config.max_shell_workers,
        "default_task_timeout": config.task_timeout,
        "root_idle_timeout": config.root_idle_timeout,
        "allow_skip_permissions": config.allow_skip_permissions,
        "allow_host_commands": config.allow_host_commands,
        "models": parse_models_output(models_out),
        "agents": parse_agents_output(agents_out),
        "usage": parse_usage_output(usage_out),
        "models_raw": truncate_summary(models_out, 2000) if models_out else None,
        "agents_raw": truncate_summary(agents_out, 2000) if agents_out else None,
        "usage_raw": truncate_summary(usage_out, 1000) if usage_out else None,
    }


def _get_git_head(cwd: str) -> str | None:
    """Return current HEAD commit SHA if cwd is inside a git repository, else None."""
    git_bin = shutil.which("git")
    if not git_bin or not Path(cwd).is_dir():
        return None
    try:
        proc = subprocess.run(
            [git_bin, "rev-parse", "HEAD"],
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
        if proc.returncode == 0:
            sha = (proc.stdout or "").strip()
            return sha or None
        return None
    except Exception:
        return None


def _compute_queue_wait_ms(created_at: str | None, started_at: str | None) -> int:
    """Compute queue wait duration in milliseconds between created_at and started_at."""
    if not created_at or not started_at:
        return -1
    try:
        c_dt = datetime.fromisoformat(created_at)
        s_dt = datetime.fromisoformat(started_at)
        if c_dt.tzinfo is None:
            c_dt = c_dt.replace(tzinfo=timezone.utc)
        if s_dt.tzinfo is None:
            s_dt = s_dt.replace(tzinfo=timezone.utc)
        return max(0, int((s_dt - c_dt).total_seconds() * 1000))
    except ValueError:
        return -1


def collect_git_diff_stat(cwd: str, start_head: str | None = None) -> str | None:
    """Collect a compact git status + diff stat snapshot (or committed delta if HEAD advanced)."""
    git_bin = shutil.which("git")
    if not git_bin or not Path(cwd).is_dir():
        return None
    try:
        status_proc = subprocess.run(
            [git_bin, "status", "--short"],
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
        if status_proc.returncode != 0:
            return None
        diff_proc = subprocess.run(
            [git_bin, "diff", "--stat"],
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
        parts: list[str] = []
        status_out = (status_proc.stdout or "").strip()
        diff_out = (diff_proc.stdout or "").strip() if diff_proc.returncode == 0 else ""
        if status_out:
            parts.append(status_out)
        if diff_out:
            parts.append(diff_out)
        if not parts and start_head:
            cur_head = _get_git_head(cwd)
            if cur_head and cur_head != start_head:
                commit_diff = subprocess.run(
                    [git_bin, "diff", "--stat", f"{start_head}..{cur_head}"],
                    cwd=cwd,
                    capture_output=True,
                    text=True,
                    timeout=3,
                    check=False,
                )
                commit_out = (commit_diff.stdout or "").strip() if commit_diff.returncode == 0 else ""
                if commit_out:
                    parts.append(f"commits {start_head[:7]}..{cur_head[:7]}:\n{commit_out}")
        if not parts:
            return None
        return truncate_git_diff_stat("\n\n".join(parts), MAX_GIT_DIFF_CHARS)
    except Exception:
        return None


def _terminate_process_tree(proc: subprocess.Popen[str], grace_seconds: float = 3.0) -> None:
    """Gracefully terminate a subprocess and its process group, escalating to kill if needed."""
    if proc.poll() is not None:
        return
    try:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        except OSError:
            proc.terminate()

        deadline = time.monotonic() + grace_seconds
        while proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.1)

        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                return
            except OSError:
                proc.kill()
    except Exception as exc:
        logger.debug("Process termination error for pid=%s: %s", proc.pid, exc)


def _cleanup_process_group(pgid: int) -> None:
    """Best-effort cleanup of any lingering child processes in a finished task's session."""
    try:
        os.killpg(pgid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError):
        pass


def send_notification(title: str, message: str) -> None:
    """Send a macOS desktop notification via osascript; never raises."""
    if sys.platform != "darwin":
        return
    try:
        safe_title = title.replace("\\", "\\\\").replace('"', '\\"')
        safe_msg = message.replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")[:180]
        script = f'display notification "{safe_msg}" with title "{safe_title}"'
        subprocess.run(
            ["/usr/bin/osascript", "-e", script],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except Exception as exc:
        logger.debug("Desktop notification skipped/failed: %s", exc)





class AgyBusWorker:
    """Concurrent background worker with per-cwd mutual exclusion."""

    def __init__(self, config: WorkerConfig | None = None) -> None:
        self.config = config or WorkerConfig.from_env()
        self._lock = threading.Lock()
        self._busy_cwds: set[str] = set()
        self._active_agy_futures: set[Future[None]] = set()
        self._active_shell_futures: set[Future[None]] = set()
        self._shutdown = threading.Event()
        self._started_at = db.utc_now_iso()
        self._cached_capabilities: dict[str, Any] = {}
        self._last_capabilities_ts = 0.0
        self._last_heartbeat_ts = 0.0
        self._last_prune_ts = 0.0
        self._tasks_since_prune = 0

    def stop(self) -> None:
        """Signal the polling loop to stop claiming new tasks."""
        self._shutdown.set()

    def _invalidate_capabilities_cache(self) -> None:
        """Force the next main-loop tick to refresh capabilities/usage immediately."""
        with self._lock:
            self._last_capabilities_ts = 0.0

    def _refresh_capabilities_if_needed(self, force: bool = False) -> None:
        now_mono = time.monotonic()
        with self._lock:
            last_caps_ts = self._last_capabilities_ts
            last_hb_ts = self._last_heartbeat_ts
        if force or (now_mono - last_caps_ts >= self.config.capabilities_interval):
            try:
                self._cached_capabilities = collect_agy_capabilities(self.config, self._started_at)
                db.write_capabilities(self._cached_capabilities, bus_dir=self.config.bus_dir)
                with self._lock:
                    self._last_capabilities_ts = now_mono
                    self._last_heartbeat_ts = now_mono
            except Exception as exc:
                logger.debug("Failed to refresh capabilities: %s", exc)
        elif now_mono - last_hb_ts >= self.config.heartbeat_interval:
            try:
                if self._cached_capabilities:
                    self._cached_capabilities["heartbeat_at"] = db.utc_now_iso()
                    db.write_capabilities(self._cached_capabilities, bus_dir=self.config.bus_dir)
                    with self._lock:
                        self._last_heartbeat_ts = now_mono
            except Exception as exc:
                logger.debug("Failed to update worker heartbeat: %s", exc)

    def _prune_if_needed(self) -> None:
        now_mono = time.monotonic()
        with self._lock:
            tasks_since = self._tasks_since_prune
        interval_due = (now_mono - self._last_prune_ts) >= self.config.prune_interval
        count_due = self.config.prune_every_n_tasks > 0 and tasks_since >= self.config.prune_every_n_tasks
        if not interval_due and not count_due:
            return
        self._last_prune_ts = now_mono
        with self._lock:
            self._tasks_since_prune = 0
        try:
            res = db.prune_tasks(
                keep_days=self.config.retention_days,
                keep_min=self.config.retention_min,
                max_tasks=self.config.retention_max,
                bus_dir=self.config.bus_dir,
            )
            if res["deleted_tasks"] > 0:
                logger.info(
                    "Auto-pruned %d old task(s) and %d log file(s) (%d bytes).",
                    res["deleted_tasks"],
                    res["deleted_logs"],
                    res["freed_bytes"],
                )
        except Exception as exc:
            logger.debug("Auto-prune skipped/failed: %s", exc)

    def _open_log_file(self, log_path: str, task: dict[str, Any], cmd: list[str]) -> IO[str] | None:
        try:
            path = Path(log_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            fh = path.open("w", encoding="utf-8", buffering=1)
            fh.write(
                "\n".join(
                    [
                        f"=== agy-bus task: {task['id']} ===",
                        f"started_at: {db.utc_now_iso()}",
                        f"cwd: {task['cwd']}",
                        f"mode: {task['mode']} | use_sandbox: {task['use_sandbox']} | conversation_id: {task.get('conversation_id')}",
                        f"command: {cmd!r}",
                        "",
                        "--- STREAM OUTPUT ---",
                        "",
                    ]
                )
            )
            fh.flush()
            return fh
        except OSError as exc:
            logger.error("Failed opening log file for %s: %s", task["id"], exc)
            return None

    def execute_task(self, task: dict[str, Any]) -> None:
        """Execute a single claimed task with real-time log streaming and cancellation support."""
        task_id = task["id"]
        cwd = task["cwd"]
        canonical_cwd = db.canonicalize_cwd(cwd)
        log_path = task["log_path"]
        effective_timeout = int(task["timeout_seconds"]) if task.get("timeout_seconds") else self.config.task_timeout

        kind = task.get("kind") or "agy"
        is_shell = kind == "shell"
        is_readonly_shell = is_shell and task.get("mode") == "plan"
        exec_start_mono = time.monotonic()
        queue_ms = _compute_queue_wait_ms(task.get("created_at"), task.get("started_at"))
        start_git_head = _get_git_head(cwd) if (not is_shell and task.get("mode") != "plan") else None

        logger.info(
            "Starting task %s kind=%s in %s (timeout=%ds queue_ms=%d)",
            task_id,
            kind,
            cwd,
            effective_timeout,
            queue_ms,
        )

        status = "failed"
        exit_code: int | None = None
        summary = ""
        conv_id: str | None = None
        git_diff_stat: str | None = None
        token_usage: dict[str, int] | None = None
        denied_actions: list[str] = []
        stdout_chunks: list[str] = []
        stderr_chunks: list[str] = []
        note: str | None = None
        cmd: list[str] = []
        log_fh: IO[str] | None = None
        log_lock = threading.Lock()
        log_at_line_start = True
        log_bytes_written = 0
        log_truncated = False
        log_omitted_lines = 0
        log_max_bytes = self.config.task_log_max_bytes

        def _append_log(line: str, *, force: bool = False) -> None:
            nonlocal log_at_line_start, log_bytes_written, log_truncated, log_omitted_lines
            if log_fh is None or not line:
                return
            with log_lock:
                # Streamed text deltas leave lines open; start tool/stderr lines on a fresh line.
                if not log_at_line_start and line.startswith(("→", "✗", "[")):
                    line = "\n" + line
                if not force and log_max_bytes > 0:
                    if log_truncated:
                        log_omitted_lines += 1
                        return
                    line_bytes = len(line.encode("utf-8", errors="replace"))
                    if log_bytes_written + line_bytes > log_max_bytes:
                        log_truncated = True
                        log_omitted_lines += 1
                        marker = (
                            f"\n...[log output truncated at {log_max_bytes} bytes; "
                            "remaining stream omitted from disk]\n"
                        )
                        try:
                            log_fh.write(marker)
                            log_fh.flush()
                        except OSError:
                            pass
                        log_at_line_start = True
                        return
                    log_bytes_written += line_bytes
                try:
                    log_fh.write(line)
                    log_fh.flush()
                except OSError:
                    pass
                log_at_line_start = line.endswith("\n")
        try:
            if is_shell:
                cmd = build_shell_command(
                    task,
                    allow_host_commands=self.config.allow_host_commands,
                )
            else:
                cmd = build_agy_command(
                    task,
                    self.config.agy_bin,
                    allow_skip_permissions=self.config.allow_skip_permissions,
                )
            log_fh = self._open_log_file(log_path, task, cmd)

            if not Path(cwd).is_dir():
                note = f"Working directory does not exist: {cwd}"
                summary = truncate_summary(note)
                exit_code = -2
            elif db.is_cancel_requested(task_id, bus_dir=self.config.bus_dir):
                status = "cancelled"
                exit_code = -15
                note = "Task cancelled by user before process launch."
                summary = truncate_summary(note)
            else:
                max_attempts = 1 if is_shell else 1 + max(0, self.config.startup_retry_max)
                effective_idle_timeout = self.config.idle_timeout
                effective_root_idle_timeout = self.config.root_idle_timeout
                cancelled_by_user = False
                timed_out = False
                idle_timed_out = False
                root_idle_timed_out = False
                proc_rc: int | None = None
                stdout = ""
                stderr = ""

                for attempt in range(max_attempts):
                    stdout_chunks = []
                    stderr_chunks = []
                    cancelled_by_user = False
                    timed_out = False
                    idle_timed_out = False
                    root_idle_timed_out = False
                    state_lock = threading.Lock()
                    last_output_mono = time.monotonic()
                    root_idle_since_mono: float | None = None

                    proc = subprocess.Popen(
                        cmd,
                        cwd=cwd,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        bufsize=1,
                        start_new_session=True,
                    )
                    db.set_task_pid(task_id, proc.pid, bus_dir=self.config.bus_dir)

                    def _pump(pipe: IO[str] | None, target: list[str], prefix: str) -> None:
                        nonlocal last_output_mono, root_idle_since_mono
                        if pipe is None:
                            return
                        try:
                            for line in pipe:
                                now_p = time.monotonic()
                                with state_lock:
                                    last_output_mono = now_p
                                    if not is_shell:
                                        if prefix and is_root_agent_idle_line(line):
                                            if root_idle_since_mono is None:
                                                root_idle_since_mono = now_p
                                        elif not prefix and _is_progress_stream_line(line):
                                            root_idle_since_mono = None
                                target.append(line)
                                if prefix:
                                    _append_log(f"{prefix}{line}")
                                else:
                                    _append_log(line if is_shell else format_stream_line(line))
                        finally:
                            try:
                                pipe.close()
                            except OSError:
                                pass

                    t_out = threading.Thread(target=_pump, args=(proc.stdout, stdout_chunks, ""), daemon=True)
                    t_err = threading.Thread(target=_pump, args=(proc.stderr, stderr_chunks, "[stderr] "), daemon=True)
                    t_out.start()
                    t_err.start()

                    start_mono = time.monotonic()
                    while proc.poll() is None:
                        if db.is_cancel_requested(task_id, bus_dir=self.config.bus_dir):
                            cancelled_by_user = True
                            _terminate_process_tree(proc)
                            break
                        now_mono = time.monotonic()
                        with state_lock:
                            cur_last_out = last_output_mono
                            cur_root_idle_since = root_idle_since_mono
                        if now_mono - start_mono >= effective_timeout:
                            timed_out = True
                            _terminate_process_tree(proc)
                            break
                        if (
                            not is_shell
                            and effective_root_idle_timeout > 0
                            and cur_root_idle_since is not None
                            and (now_mono - cur_root_idle_since) >= effective_root_idle_timeout
                        ):
                            root_idle_timed_out = True
                            logger.warning(
                                "Root agent idle guard triggered on %s after %ds waiting on background task(s); terminating process group",
                                task_id,
                                effective_root_idle_timeout,
                            )
                            _append_log(
                                f"\n[root-idle-guard] root agent stayed idle waiting for background task(s) for {effective_root_idle_timeout}s; terminating process group...\n",
                                force=True,
                            )
                            _terminate_process_tree(proc)
                            break
                        if effective_idle_timeout > 0 and (now_mono - cur_last_out) >= effective_idle_timeout:
                            idle_timed_out = True
                            _terminate_process_tree(proc)
                            break
                        time.sleep(0.2)

                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        _terminate_process_tree(proc, grace_seconds=0.5)
                        proc.wait(timeout=2)
                    finally:
                        _cleanup_process_group(proc.pid)

                    t_out.join(timeout=5)
                    t_err.join(timeout=5)

                    proc_rc = proc.returncode
                    stdout = "".join(stdout_chunks)
                    stderr = "".join(stderr_chunks)

                    if (
                        not is_shell
                        and not cancelled_by_user
                        and not timed_out
                        and not idle_timed_out
                        and not root_idle_timed_out
                        and proc_rc != 0
                        and attempt + 1 < max_attempts
                    ):
                        attempt_usage, _ = parse_run_stats(stdout)
                        zero_tokens = attempt_usage is None or attempt_usage.get("total_tokens", 0) == 0
                        if zero_tokens and is_transient_startup_error(stdout, stderr):
                            logger.warning(
                                "Transient startup failure on %s (attempt %d/%d, 0 tokens); retrying in %.1fs",
                                task_id,
                                attempt + 1,
                                max_attempts,
                                self.config.startup_retry_delay,
                            )
                            _append_log(
                                f"\n[retry] transient startup error (0 tokens); retrying attempt {attempt + 2}/{max_attempts} in {self.config.startup_retry_delay:.1f}s...\n",
                                force=True,
                            )
                            sleep_deadline = time.monotonic() + self.config.startup_retry_delay
                            while time.monotonic() < sleep_deadline:
                                if db.is_cancel_requested(task_id, bus_dir=self.config.bus_dir):
                                    cancelled_by_user = True
                                    break
                                if self._shutdown.wait(timeout=min(0.2, max(0.0, sleep_deadline - time.monotonic()))):
                                    break
                            if not cancelled_by_user and not self._shutdown.is_set():
                                continue
                    break

                if is_shell:
                    combined = stdout.strip()
                    if stderr.strip():
                        combined = f"{combined}\n[stderr]\n{stderr.strip()}" if combined else stderr.strip()
                    shell_output = combined or "(no output)"
                    if cancelled_by_user:
                        status = "cancelled"
                        exit_code = proc_rc if proc_rc is not None else -15
                        note = "Command cancelled by user while running."
                        summary = format_shell_summary(note, shell_output)
                    elif timed_out:
                        status = "failed"
                        exit_code = 124
                        note = f"Command timed out after {effective_timeout}s."
                        summary = format_shell_summary(note, shell_output)
                    elif idle_timed_out:
                        status = "failed"
                        exit_code = 124
                        note = f"Command stalled with no output for {effective_idle_timeout}s."
                        summary = format_shell_summary(note, shell_output)
                    else:
                        exit_code = proc_rc
                        if exit_code == 0:
                            status = "done"
                            summary = format_shell_summary(None, shell_output)
                        else:
                            status = "failed"
                            summary = format_shell_summary(f"Command exited with code {exit_code}.", shell_output)
                else:
                    token_usage, denied_actions = parse_run_stats(stdout)

                    if cancelled_by_user:
                        status = "cancelled"
                        exit_code = proc_rc if proc_rc is not None else -15
                        note = "Task cancelled by user while running."
                        conv_id, partial = parse_agy_output(stdout, stderr)
                        summary = truncate_summary(f"{note}\n{partial}" if partial and partial != "(no output)" else note)
                        if task.get("mode") != "plan":
                            git_diff_stat = collect_git_diff_stat(cwd, start_head=start_git_head)
                    elif root_idle_timed_out:
                        status = "failed"
                        exit_code = 124
                        note = (
                            f"Root agent stayed idle waiting for background task(s) for {effective_root_idle_timeout}s; "
                            "terminated cleanly to prevent hang. Inspect git_diff_stat and run verification via run_host_command."
                        )
                        conv_id, partial = parse_agy_output(stdout, stderr)
                        summary = truncate_summary(f"{note}\n{partial}" if partial and partial != "(no output)" else note)
                        if task.get("mode") != "plan":
                            git_diff_stat = collect_git_diff_stat(cwd, start_head=start_git_head)
                    elif timed_out:
                        status = "failed"
                        exit_code = 124
                        note = f"Task timed out after {effective_timeout}s."
                        conv_id, partial = parse_agy_output(stdout, stderr)
                        summary = truncate_summary(f"{note}\n{partial}" if partial and partial != "(no output)" else note)
                        if task.get("mode") != "plan":
                            git_diff_stat = collect_git_diff_stat(cwd, start_head=start_git_head)
                    elif idle_timed_out:
                        status = "failed"
                        exit_code = 124
                        note = f"Task stalled with no output for {effective_idle_timeout}s."
                        conv_id, partial = parse_agy_output(stdout, stderr)
                        summary = truncate_summary(f"{note}\n{partial}" if partial and partial != "(no output)" else note)
                        if task.get("mode") != "plan":
                            git_diff_stat = collect_git_diff_stat(cwd, start_head=start_git_head)
                    else:
                        exit_code = proc_rc
                        if exit_code == 0:
                            conv_id, parsed_summary = parse_agy_output(stdout, stderr)
                            status = "done"
                            summary = parsed_summary
                            if denied_actions:
                                # Headless agy cannot prompt for permission, so these tools were skipped.
                                note = (
                                    f"agy auto-denied tool permission for: {', '.join(sorted(set(denied_actions)))}. "
                                    "Those actions did NOT run; allow them via settings permissions.allow "
                                    "or a different mode."
                                )
                                summary = truncate_summary(f"WARNING: {note}\n{parsed_summary}")
                            if task.get("mode") != "plan":
                                git_diff_stat = collect_git_diff_stat(cwd, start_head=start_git_head)
                        else:
                            conv_id, parsed_summary = parse_agy_output(stdout, stderr, prefer_error=True)
                            status = "failed"
                            prefix = f"agy exited with code {exit_code}."
                            summary = truncate_summary(f"{prefix}\n{parsed_summary}" if parsed_summary else prefix)
                            if is_quota_exhausted_error(stdout, stderr):
                                logger.warning(
                                    "Quota exhausted on %s; forcing capabilities/usage refresh",
                                    task_id,
                                )
                                self._invalidate_capabilities_cache()
        except PermissionError as exc:
            exit_code = -3
            note = str(exc)
            summary = truncate_summary(note)
        except Exception as exc:
            exit_code = -1
            note = f"Failed to launch agy: {exc}"
            summary = truncate_summary(note)
        finally:
            if log_fh is None:
                log_fh = self._open_log_file(log_path, task, cmd)
            if log_fh is not None:
                footer_lines = [
                    "",
                    "--- RESULT ---",
                    f"finished_at: {db.utc_now_iso()}",
                    f"status: {status}",
                    f"exit_code: {exit_code}",
                ]
                if note:
                    footer_lines.append(f"note: {note}")
                if log_truncated:
                    footer_lines.append(
                        f"log_truncated: true (max_bytes={log_max_bytes}, omitted_lines={log_omitted_lines})"
                    )
                if token_usage:
                    footer_lines.append(f"token_usage: {json.dumps(token_usage, ensure_ascii=False)}")
                if denied_actions:
                    footer_lines.append(f"denied_actions: {', '.join(denied_actions)}")
                if git_diff_stat:
                    footer_lines.extend(["", "--- GIT DIFF STAT ---", git_diff_stat])
                footer_lines.append("")
                _append_log("\n".join(footer_lines), force=True)
                try:
                    log_fh.close()
                except OSError:
                    pass

            db.complete_task(
                task_id=task_id,
                status=status,
                exit_code=exit_code,
                summary=summary,
                conversation_id=conv_id,
                git_diff_stat=git_diff_stat,
                token_usage=token_usage,
                denied_actions=denied_actions or None,
                bus_dir=self.config.bus_dir,
            )

            run_s = round(max(0.0, time.monotonic() - exec_start_mono), 2)
            should_notify = self.config.notify and (
                not is_shell or run_s >= DEFAULT_SHELL_NOTIFY_THRESHOLD_SECONDS
            )
            truncated_flag = 1 if "...[truncated;" in summary else 0
            diff_stat_flag = 1 if git_diff_stat else 0

            with self._lock:
                if not is_readonly_shell:
                    self._busy_cwds.discard(canonical_cwd)
                self._tasks_since_prune += 1
                active_agy = len(self._active_agy_futures)
                active_shell = len(self._active_shell_futures)

            log_level = finished_task_log_level(kind, status, exit_code)
            logger.log(
                log_level,
                "Finished task %s kind=%s status=%s exit_code=%s queue_ms=%d run_s=%.2f "
                "truncated=%d diff_stat=%d notify=%d active_agy=%d/%d active_shell=%d/%d",
                task_id,
                kind,
                status,
                exit_code,
                queue_ms,
                run_s,
                truncated_flag,
                diff_stat_flag,
                1 if should_notify else 0,
                active_agy,
                self.config.max_workers,
                active_shell,
                self.config.max_shell_workers,
            )

            if should_notify:
                send_notification(
                    title=f"agy-bus: {status}",
                    message=f"{task_id} ({Path(cwd).name}) exit={exit_code}",
                )

    def _poll_and_dispatch(self, executor: ThreadPoolExecutor) -> int:
        """Claim and dispatch up to available per-kind worker capacity. Returns count dispatched."""
        dispatched = 0
        while not self._shutdown.is_set():
            with self._lock:
                allowed_kinds: list[str] = []
                if len(self._active_agy_futures) < self.config.max_workers:
                    allowed_kinds.append("agy")
                if len(self._active_shell_futures) < self.config.max_shell_workers:
                    allowed_kinds.append("shell")
                if not allowed_kinds:
                    break
                busy_snapshot = set(self._busy_cwds)

            task = db.claim_next_task(
                busy_cwds=busy_snapshot,
                bus_dir=self.config.bus_dir,
                allowed_kinds=allowed_kinds,
            )
            if task is None:
                break

            canonical_cwd = db.canonicalize_cwd(task["cwd"])
            is_shell = (task.get("kind") or "agy") == "shell"
            is_readonly_shell = is_shell and task.get("mode") == "plan"
            if not is_readonly_shell:
                with self._lock:
                    self._busy_cwds.add(canonical_cwd)

            fut = executor.submit(self.execute_task, task)
            target_pool = self._active_shell_futures if is_shell else self._active_agy_futures
            with self._lock:
                target_pool.add(fut)

            def _on_done(done_fut: Future[None], pool: set[Future[None]] = target_pool) -> None:
                with self._lock:
                    pool.discard(done_fut)
                exc = done_fut.exception()
                if exc is not None:
                    logger.error("Unhandled exception in worker thread: %s", exc)

            fut.add_done_callback(_on_done)
            dispatched += 1

        return dispatched

    def run_forever(self) -> None:
        """Recover stale tasks, publish capabilities, and poll until stop() or SIGINT/SIGTERM."""
        db.init_db(self.config.bus_dir)
        recovered = db.recover_stale_tasks(bus_dir=self.config.bus_dir)
        if recovered:
            logger.warning("Recovered %d stale 'running' task(s) as 'failed'.", recovered)

        self._refresh_capabilities_if_needed(force=True)
        self._prune_if_needed()

        total_workers = self.config.max_workers + self.config.max_shell_workers
        logger.info(
            "Worker started (bus_dir=%s, agy_bin=%s, max_workers=%d, max_shell_workers=%d, poll=%.2fs, timeout=%ds, notify=%s, allow_skip_permissions=%s)",
            self.config.bus_dir,
            self.config.agy_bin,
            self.config.max_workers,
            self.config.max_shell_workers,
            self.config.poll_interval,
            self.config.task_timeout,
            self.config.notify,
            self.config.allow_skip_permissions,
        )

        with ThreadPoolExecutor(max_workers=total_workers, thread_name_prefix="agy-worker") as executor:
            while not self._shutdown.is_set():
                self._refresh_capabilities_if_needed(force=False)
                self._prune_if_needed()
                try:
                    dispatched = self._poll_and_dispatch(executor)
                except Exception as exc:
                    logger.exception("Error in worker poll loop: %s", exc)
                    dispatched = 0

                if dispatched == 0:
                    self._shutdown.wait(timeout=self.config.poll_interval)
                else:
                    self._shutdown.wait(timeout=0.05)

            logger.info("Shutdown requested; waiting for in-flight tasks to finish...")
        logger.info("Worker stopped cleanly.")


def main() -> None:
    """CLI entry point for the background worker."""
    worker = AgyBusWorker()
    _configure_worker_logging(worker.config.bus_dir, attach_file=True)

    def _handle_signal(signum: int, _frame: Any) -> None:
        try:
            sig_name = signal.Signals(signum).name
        except ValueError:
            sig_name = str(signum)
        logger.info("Received %s; stopping new task claims...", sig_name)
        worker.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)
    worker.run_forever()


if __name__ == "__main__":
    main()
