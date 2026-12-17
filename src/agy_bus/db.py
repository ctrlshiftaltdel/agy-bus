"""SQLite WAL state layer, atomic task claiming, retention pruning, and capabilities cache for agy-bus."""

from __future__ import annotations

from contextlib import contextmanager
import json
import os
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator

VALID_STATUSES = ("pending", "running", "done", "failed", "cancelled")
VALID_MODES = ("accept-edits", "auto", "plan")
VALID_EFFORTS = ("low", "medium", "high", "xhigh", "max")
VALID_KINDS = ("agy", "shell")

_INIT_LOCK = threading.Lock()
_INITIALIZED_DB_PATHS: set[Path] = set()


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format with millisecond precision."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def canonicalize_cwd(cwd: str) -> str:
    """Normalize a working directory path so equivalent paths match reliably across OSes."""
    expanded = os.path.expanduser(cwd.strip())
    return os.path.realpath(expanded)


DEFAULT_BUS_DIR = Path(__file__).resolve().parents[2] / ".agy_bus"


def get_bus_dir(bus_dir: str | Path | None = None) -> Path:
    """Resolve the agy-bus data directory from argument or AGY_BUS_DIR env var.

    Defaults to `<project_root>/.agy_bus` so that sandboxed Local MCP servers
    (which can only access connected folders) and the background Worker share
    the same SQLite database without requiring Full File Access.
    """
    if bus_dir is not None:
        return Path(os.path.expanduser(str(bus_dir))).resolve()
    env_dir = os.environ.get("AGY_BUS_DIR")
    if env_dir and env_dir.strip():
        return Path(os.path.expanduser(env_dir.strip())).resolve()
    return DEFAULT_BUS_DIR


def get_db_path(bus_dir: str | Path | None = None) -> Path:
    """Return the path to bus.db."""
    return get_bus_dir(bus_dir) / "bus.db"


def get_logs_dir(bus_dir: str | Path | None = None) -> Path:
    """Return the path to the logs directory."""
    return get_bus_dir(bus_dir) / "logs"


def get_capabilities_path(bus_dir: str | Path | None = None) -> Path:
    """Return the path to the Worker-maintained capabilities & heartbeat JSON file."""
    return get_bus_dir(bus_dir) / "capabilities.json"


def write_capabilities(payload: dict[str, Any], bus_dir: str | Path | None = None) -> Path:
    """Atomically write Worker capabilities and heartbeat metadata to capabilities.json."""
    path = get_capabilities_path(bus_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_path, path)
    return path


def read_capabilities(bus_dir: str | Path | None = None) -> dict[str, Any] | None:
    """Read cached Worker capabilities metadata, or return None if unavailable."""
    path = get_capabilities_path(bus_dir)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


def connect_db(bus_dir: str | Path | None = None) -> sqlite3.Connection:
    """Open a lightweight SQLite connection with per-connection pragmas.

    WAL mode is persisted on the database file once during `init_db()` so hot
    polling paths avoid repeated `PRAGMA journal_mode=WAL` write checks.
    """
    base = get_bus_dir(bus_dir)
    db_path = base / "bus.db"
    if db_path not in _INITIALIZED_DB_PATHS:
        base.mkdir(parents=True, exist_ok=True)
        (base / "logs").mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(
        str(db_path),
        timeout=10.0,
        isolation_level=None,  # Explicit transaction management (BEGIN IMMEDIATE)
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=10000;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


@contextmanager
def _db_conn(bus_dir: str | Path | None = None) -> Iterator[sqlite3.Connection]:
    """Ensure the DB is initialized (cached per process) and yield a managed connection."""
    init_db(bus_dir)
    conn = connect_db(bus_dir)
    try:
        yield conn
    finally:
        conn.close()


def _migrate_schema(conn: sqlite3.Connection) -> None:
    """Add newer optional columns to existing bus.db files safely."""
    existing = {row["name"] for row in conn.execute("PRAGMA table_info(tasks);").fetchall()}
    migrations = (
        ("model", "TEXT"),
        ("effort", "TEXT"),
        ("agent", "TEXT"),
        ("add_dirs", "TEXT"),
        ("json_schema", "TEXT"),
        ("continue_latest", "INTEGER NOT NULL DEFAULT 0"),
        ("timeout_seconds", "INTEGER"),
        ("disable_slash_commands", "INTEGER NOT NULL DEFAULT 0"),
        ("settings", "TEXT"),
        ("project", "TEXT"),
        ("remote_agent", "INTEGER NOT NULL DEFAULT 0"),
        ("skip_permissions", "INTEGER NOT NULL DEFAULT 0"),
        ("started_at", "TEXT"),
        ("pid", "INTEGER"),
        ("cancel_requested", "INTEGER NOT NULL DEFAULT 0"),
        ("git_diff_stat", "TEXT"),
        ("token_usage", "TEXT"),
        ("denied_actions", "TEXT"),
        ("kind", "TEXT NOT NULL DEFAULT 'agy'"),
        ("extra_args", "TEXT"),
    )
    for col, col_type in migrations:
        if col not in existing:
            conn.execute(f"ALTER TABLE tasks ADD COLUMN {col} {col_type};")


def init_db(bus_dir: str | Path | None = None) -> Path:
    """Ensure bus directories, WAL mode, and the tasks table exist (idempotent per process)."""
    db_path = get_db_path(bus_dir)
    if db_path in _INITIALIZED_DB_PATHS and db_path.is_file():
        return db_path

    with _INIT_LOCK:
        if db_path in _INITIALIZED_DB_PATHS and db_path.is_file():
            return db_path
        _INITIALIZED_DB_PATHS.discard(db_path)

        base = db_path.parent
        base.mkdir(parents=True, exist_ok=True)
        (base / "logs").mkdir(parents=True, exist_ok=True)

        conn = connect_db(bus_dir)
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL DEFAULT 'agy',
                    prompt TEXT NOT NULL,
                    cwd TEXT NOT NULL,
                    mode TEXT NOT NULL DEFAULT 'accept-edits',
                    use_sandbox INTEGER NOT NULL DEFAULT 1,
                    conversation_id TEXT,
                    model TEXT,
                    effort TEXT,
                    agent TEXT,
                    add_dirs TEXT,
                    json_schema TEXT,
                    continue_latest INTEGER NOT NULL DEFAULT 0,
                    timeout_seconds INTEGER,
                    disable_slash_commands INTEGER NOT NULL DEFAULT 0,
                    settings TEXT,
                    project TEXT,
                    remote_agent INTEGER NOT NULL DEFAULT 0,
                    skip_permissions INTEGER NOT NULL DEFAULT 0,
                    extra_args TEXT,
                    status TEXT NOT NULL DEFAULT 'pending',
                    exit_code INTEGER,
                    summary TEXT,
                    log_path TEXT NOT NULL,
                    started_at TEXT,
                    pid INTEGER,
                    cancel_requested INTEGER NOT NULL DEFAULT 0,
                    git_diff_stat TEXT,
                    token_usage TEXT,
                    denied_actions TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                """
            )
            _migrate_schema(conn)
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_tasks_status_created
                ON tasks (status, created_at);
                """
            )
        finally:
            conn.close()
        _INITIALIZED_DB_PATHS.add(db_path)
    return db_path


def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    data = dict(row)
    data["kind"] = data.get("kind") or "agy"
    data["use_sandbox"] = bool(data["use_sandbox"])
    data["continue_latest"] = bool(data.get("continue_latest", 0))
    data["disable_slash_commands"] = bool(data.get("disable_slash_commands", 0))
    data["remote_agent"] = bool(data.get("remote_agent", 0))
    data["skip_permissions"] = bool(data.get("skip_permissions", 0))
    data["cancel_requested"] = bool(data.get("cancel_requested", 0))
    raw_dirs = data.get("add_dirs")
    if isinstance(raw_dirs, str) and raw_dirs:
        try:
            data["add_dirs"] = json.loads(raw_dirs)
        except json.JSONDecodeError:
            data["add_dirs"] = []
    else:
        data["add_dirs"] = []
    data["token_usage"] = _parse_json_column(data.get("token_usage"), default=None)
    data["denied_actions"] = _parse_json_column(data.get("denied_actions"), default=[])
    if data["denied_actions"] is None:
        data["denied_actions"] = []
    raw_extra = _parse_json_column(data.get("extra_args"), default=[])
    data["extra_args"] = raw_extra if isinstance(raw_extra, list) else []
    return data


def _parse_json_column(raw: Any, default: Any) -> Any:
    """Decode a JSON text column, returning default when empty or invalid."""
    if raw is None or raw == "":
        return default
    if not isinstance(raw, str):
        return raw
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return default


def _validate_inline_json_or_path(value: str | None, field_name: str) -> str | None:
    if not value or not value.strip():
        return None
    cleaned = value.strip()
    if cleaned.startswith("{"):
        try:
            parsed = json.loads(cleaned)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{field_name} looks like inline JSON but is invalid: {exc}") from exc
        if not isinstance(parsed, dict):
            raise ValueError(f"{field_name} inline JSON must be a JSON object")
    return cleaned


def enqueue_task(
    prompt: str,
    cwd: str,
    mode: str = "accept-edits",
    use_sandbox: bool = True,
    conversation_id: str | None = None,
    model: str | None = None,
    effort: str | None = None,
    agent: str | None = None,
    add_dirs: Iterable[str] | None = None,
    json_schema: str | None = None,
    continue_latest: bool = False,
    timeout_seconds: int | None = None,
    disable_slash_commands: bool = False,
    settings: str | None = None,
    project: str | None = None,
    remote_agent: bool = False,
    skip_permissions: bool = False,
    extra_args: Iterable[str] | None = None,
    kind: str = "agy",
    bus_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Validate inputs and enqueue a new pending task."""
    if kind not in VALID_KINDS:
        raise ValueError(f"kind must be one of {VALID_KINDS}, got: {kind!r}")
    if not prompt or not prompt.strip():
        raise ValueError("prompt must be a non-empty string")
    if not cwd or not cwd.strip():
        raise ValueError("cwd must be a non-empty directory path")
    if mode not in VALID_MODES:
        raise ValueError(f"mode must be one of {VALID_MODES}, got: {mode!r}")

    clean_conv_id = conversation_id.strip() if conversation_id and conversation_id.strip() else None
    if continue_latest and clean_conv_id:
        raise ValueError("continue_latest and conversation_id are mutually exclusive; specify only one")

    clean_effort = effort.strip() if effort and effort.strip() else None
    if clean_effort is not None and clean_effort not in VALID_EFFORTS:
        raise ValueError(f"effort must be one of {VALID_EFFORTS}, got: {effort!r}")

    clean_timeout: int | None = None
    if timeout_seconds is not None and int(timeout_seconds) != 0:
        if int(timeout_seconds) < 0:
            raise ValueError(f"timeout_seconds must be >= 0, got: {timeout_seconds!r}")
        clean_timeout = int(timeout_seconds)

    clean_model = model.strip() if model and model.strip() else None
    clean_agent = agent.strip() if agent and agent.strip() else None
    clean_project = project.strip() if project and project.strip() else None
    clean_schema = _validate_inline_json_or_path(json_schema, "json_schema")
    clean_settings = _validate_inline_json_or_path(settings, "settings")
    clean_dirs = [canonicalize_cwd(d) for d in (add_dirs or ()) if d and d.strip()]
    dirs_json = json.dumps(clean_dirs, ensure_ascii=False) if clean_dirs else None
    clean_extra_args: list[str] = []
    for arg in extra_args or ():
        if not isinstance(arg, str):
            raise ValueError(f"extra_args items must be strings, got: {type(arg).__name__}")
        stripped_arg = arg.strip()
        if stripped_arg:
            clean_extra_args.append(stripped_arg)
    extra_args_json = json.dumps(clean_extra_args, ensure_ascii=False) if clean_extra_args else None

    normalized_cwd = canonicalize_cwd(cwd)

    task_id = f"task_{int(time.time())}_{uuid.uuid4().hex[:8]}"
    log_path = str(get_logs_dir(bus_dir) / f"{task_id}.log")
    now = utc_now_iso()

    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO tasks (
                    id, kind, prompt, cwd, mode, use_sandbox, conversation_id,
                    model, effort, agent, add_dirs,
                    json_schema, continue_latest, timeout_seconds,
                    disable_slash_commands, settings, project,
                    remote_agent, skip_permissions, extra_args,
                    status, exit_code, summary, log_path,
                    started_at, pid, cancel_requested, git_diff_stat,
                    created_at, updated_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, ?,
                    'pending', NULL, NULL, ?,
                    NULL, NULL, 0, NULL,
                    ?, ?
                );
                """,
                (
                    task_id,
                    kind,
                    prompt,
                    normalized_cwd,
                    mode,
                    1 if use_sandbox else 0,
                    clean_conv_id,
                    clean_model,
                    clean_effort,
                    clean_agent,
                    dirs_json,
                    clean_schema,
                    1 if continue_latest else 0,
                    clean_timeout,
                    1 if disable_slash_commands else 0,
                    clean_settings,
                    clean_project,
                    1 if remote_agent else 0,
                    1 if skip_permissions else 0,
                    extra_args_json,
                    log_path,
                    now,
                    now,
                ),
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise

    return {
        "task_id": task_id,
        "kind": kind,
        "status": "pending",
        "log_path": log_path,
        "cwd": normalized_cwd,
        "mode": mode,
        "use_sandbox": bool(use_sandbox),
        "conversation_id": clean_conv_id,
        "model": clean_model,
        "effort": clean_effort,
        "agent": clean_agent,
        "add_dirs": clean_dirs,
        "json_schema": clean_schema,
        "continue_latest": bool(continue_latest),
        "timeout_seconds": clean_timeout,
        "disable_slash_commands": bool(disable_slash_commands),
        "settings": clean_settings,
        "project": clean_project,
        "remote_agent": bool(remote_agent),
        "skip_permissions": bool(skip_permissions),
        "extra_args": clean_extra_args,
        "created_at": now,
    }


def claim_next_task(
    busy_cwds: Iterable[str] = (),
    bus_dir: str | Path | None = None,
    allowed_kinds: Iterable[str] | None = None,
) -> dict[str, Any] | None:
    """Atomically claim the oldest pending task whose cwd is not currently busy.

    When ``allowed_kinds`` is provided, only tasks whose ``kind`` is in that set
    are eligible to be claimed.
    """
    allowed_set: set[str] | None = None
    if allowed_kinds is not None:
        allowed_set = {k for k in allowed_kinds if k in VALID_KINDS}
        if not allowed_set:
            return None

    busy_set = {canonicalize_cwd(c) for c in busy_cwds if c}

    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")

            # Also guard against any running task already recorded in SQLite
            # (read-only shell diagnostics with mode='plan' do not hold a cwd lock).
            running_rows = conn.execute(
                """
                SELECT DISTINCT cwd FROM tasks
                WHERE status = 'running'
                  AND NOT (COALESCE(kind, 'agy') = 'shell' AND mode = 'plan');
                """
            ).fetchall()
            for r in running_rows:
                busy_set.add(canonicalize_cwd(r["cwd"]))

            pending_rows = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = 'pending'
                ORDER BY created_at ASC, rowid ASC;
                """
            ).fetchall()

            selected: sqlite3.Row | None = None
            for row in pending_rows:
                row_kind = row["kind"] or "agy"
                if allowed_set is not None and row_kind not in allowed_set:
                    continue
                is_readonly_shell = row_kind == "shell" and row["mode"] == "plan"
                if is_readonly_shell or canonicalize_cwd(row["cwd"]) not in busy_set:
                    selected = row
                    break

            if selected is None:
                conn.execute("COMMIT;")
                return None

            now = utc_now_iso()
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = 'running',
                    started_at = ?,
                    updated_at = ?
                WHERE id = ? AND status = 'pending';
                """,
                (now, now, selected["id"]),
            )
            if cur.rowcount != 1:
                conn.execute("ROLLBACK;")
                return None

            claimed = conn.execute(
                "SELECT * FROM tasks WHERE id = ?;",
                (selected["id"],),
            ).fetchone()
            conn.execute("COMMIT;")
            return _row_to_dict(claimed) if claimed is not None else None
        except Exception:
            conn.execute("ROLLBACK;")
            raise


def set_task_pid(
    task_id: str,
    pid: int | None,
    bus_dir: str | Path | None = None,
) -> None:
    """Record or clear the active subprocess PID for a running task."""
    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                UPDATE tasks
                SET pid = ?, updated_at = ?
                WHERE id = ?;
                """,
                (pid, now, task_id),
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise


def is_cancel_requested(
    task_id: str,
    bus_dir: str | Path | None = None,
) -> bool:
    """Return True if cancellation has been requested for the given task."""
    with _db_conn(bus_dir) as conn:
        row = conn.execute(
            "SELECT cancel_requested FROM tasks WHERE id = ?;",
            (task_id,),
        ).fetchone()
        return bool(row["cancel_requested"]) if row is not None else False


def complete_task(
    task_id: str,
    status: str,
    exit_code: int | None,
    summary: str,
    conversation_id: str | None = None,
    git_diff_stat: str | None = None,
    token_usage: dict[str, Any] | None = None,
    denied_actions: list[str] | None = None,
    bus_dir: str | Path | None = None,
) -> None:
    """Mark a running task as done, failed, or cancelled and persist summary/diff metadata."""
    if status not in ("done", "failed", "cancelled"):
        raise ValueError(f"Terminal status must be 'done', 'failed', or 'cancelled', got: {status!r}")

    usage_json = json.dumps(token_usage, ensure_ascii=False) if token_usage else None
    denied_json = json.dumps(denied_actions, ensure_ascii=False) if denied_actions else None

    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                UPDATE tasks
                SET status = ?,
                    exit_code = ?,
                    summary = ?,
                    conversation_id = COALESCE(?, conversation_id),
                    git_diff_stat = COALESCE(?, git_diff_stat),
                    token_usage = COALESCE(?, token_usage),
                    denied_actions = COALESCE(?, denied_actions),
                    pid = NULL,
                    updated_at = ?
                WHERE id = ?;
                """,
                (status, exit_code, summary, conversation_id, git_diff_stat, usage_json, denied_json, now, task_id),
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise


def get_task(task_id: str, bus_dir: str | Path | None = None) -> dict[str, Any] | None:
    """Fetch a single task record by ID."""
    with _db_conn(bus_dir) as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id = ?;", (task_id,)).fetchone()
        return _row_to_dict(row) if row is not None else None


def list_tasks(
    limit: int = 10,
    status: str | None = None,
    bus_dir: str | Path | None = None,
) -> list[dict[str, Any]]:
    """List recent tasks ordered by creation time descending."""
    if status is not None and status not in VALID_STATUSES:
        raise ValueError(f"status must be one of {VALID_STATUSES}, got: {status!r}")
    safe_limit = max(1, min(int(limit), 200))

    with _db_conn(bus_dir) as conn:
        if status is not None:
            rows = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status = ?
                ORDER BY created_at DESC, rowid DESC
                LIMIT ?;
                """,
                (status, safe_limit),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT * FROM tasks
                ORDER BY created_at DESC, rowid DESC
                LIMIT ?;
                """,
                (safe_limit,),
            ).fetchall()
        return [_row_to_dict(r) for r in rows]


def cancel_task(task_id: str, bus_dir: str | Path | None = None) -> dict[str, Any]:
    """Cancel a pending task immediately, or signal the Worker to terminate a running task."""
    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            row = conn.execute(
                "SELECT id, status, cancel_requested FROM tasks WHERE id = ?;",
                (task_id,),
            ).fetchone()
            if row is None:
                conn.execute("COMMIT;")
                return {
                    "task_id": task_id,
                    "cancelled": False,
                    "status": None,
                    "message": f"Task not found: {task_id}",
                }

            if row["status"] == "pending":
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'cancelled',
                        cancel_requested = 1,
                        summary = 'Cancelled by user before execution.',
                        updated_at = ?
                    WHERE id = ? AND status = 'pending';
                    """,
                    (now, task_id),
                )
                conn.execute("COMMIT;")
                return {
                    "task_id": task_id,
                    "cancelled": True,
                    "status": "cancelled",
                    "message": "Task cancelled before execution.",
                }

            if row["status"] == "running":
                conn.execute(
                    """
                    UPDATE tasks
                    SET cancel_requested = 1,
                        updated_at = ?
                    WHERE id = ? AND status = 'running';
                    """,
                    (now, task_id),
                )
                conn.execute("COMMIT;")
                return {
                    "task_id": task_id,
                    "cancelled": True,
                    "status": "cancelling",
                    "message": "Cancellation requested for running task; Worker will terminate the process shortly.",
                }

            conn.execute("COMMIT;")
            return {
                "task_id": task_id,
                "cancelled": False,
                "status": row["status"],
                "message": f"Cannot cancel task in '{row['status']}' state (already finished).",
            }
        except Exception:
            conn.execute("ROLLBACK;")
            raise


def recover_stale_tasks(
    reason: str = "Worker restarted while task was running; marked as failed for safety.",
    bus_dir: str | Path | None = None,
) -> int:
    """Mark any leftover 'running' tasks from a crashed worker as 'failed'."""
    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = 'failed',
                    pid = NULL,
                    summary = COALESCE(NULLIF(summary, ''), ?),
                    updated_at = ?
                WHERE status = 'running';
                """,
                (reason, now),
            )
            count = cur.rowcount
            conn.execute("COMMIT;")
            return count
        except Exception:
            conn.execute("ROLLBACK;")
            raise


def prune_tasks(
    keep_days: int = 14,
    keep_min: int = 50,
    max_tasks: int | None = None,
    dry_run: bool = False,
    bus_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Prune old terminal tasks and their log files while preserving at least keep_min recent tasks.

    When ``max_tasks`` is set (> 0), terminal tasks beyond the newest ``max(max_tasks, keep_min)``
    tasks are also pruned even if they are newer than ``keep_days``.
    """
    safe_days = max(0, int(keep_days))
    safe_min = max(0, int(keep_min))
    safe_max = max(0, int(max_tasks)) if max_tasks is not None else 0
    cutoff = (datetime.now(timezone.utc) - timedelta(days=safe_days)).isoformat(timespec="milliseconds")

    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            keep_rows = conn.execute(
                """
                SELECT id FROM tasks
                ORDER BY created_at DESC, rowid DESC
                LIMIT ?;
                """,
                (safe_min,),
            ).fetchall()
            keep_ids = {r["id"] for r in keep_rows}

            candidates = conn.execute(
                """
                SELECT id, log_path FROM tasks
                WHERE status IN ('done', 'failed', 'cancelled')
                  AND updated_at < ?;
                """,
                (cutoff,),
            ).fetchall()

            to_delete_map: dict[str, sqlite3.Row] = {
                r["id"]: r for r in candidates if r["id"] not in keep_ids
            }

            if safe_max > 0:
                effective_cap = max(safe_max, safe_min)
                overflow = conn.execute(
                    """
                    SELECT id, log_path FROM tasks
                    WHERE status IN ('done', 'failed', 'cancelled')
                      AND id NOT IN (
                          SELECT id FROM tasks
                          ORDER BY created_at DESC, rowid DESC
                          LIMIT ?
                      );
                    """,
                    (effective_cap,),
                ).fetchall()
                for row in overflow:
                    if row["id"] not in keep_ids:
                        to_delete_map[row["id"]] = row

            to_delete = list(to_delete_map.values())
            deleted_tasks = len(to_delete)
            deleted_logs = 0
            freed_bytes = 0

            for row in to_delete:
                log_file = Path(row["log_path"])
                if log_file.is_file():
                    try:
                        size = log_file.stat().st_size
                    except OSError:
                        size = 0
                    freed_bytes += size
                    deleted_logs += 1
                    if not dry_run:
                        try:
                            log_file.unlink()
                        except OSError:
                            pass

            if not dry_run and to_delete:
                conn.executemany(
                    "DELETE FROM tasks WHERE id = ?;",
                    [(r["id"],) for r in to_delete],
                )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise

    return {
        "deleted_tasks": deleted_tasks,
        "deleted_logs": deleted_logs,
        "freed_bytes": freed_bytes,
        "dry_run": bool(dry_run),
        "keep_days": safe_days,
        "keep_min": safe_min,
        "max_tasks": safe_max if safe_max > 0 else None,
    }
