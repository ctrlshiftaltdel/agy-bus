"""SQLite WAL state layer, atomic task claiming, retention pruning, and capabilities cache for agy-bus."""

from __future__ import annotations

from contextlib import contextmanager
import json
import os
import re
import shlex
import sqlite3
import stat
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, IO, Iterable, Iterator

VALID_STATUSES = ("pending", "pending_isolated", "running", "done", "failed", "cancelled")
VALID_MODES = ("accept-edits", "auto", "plan")
VALID_EFFORTS = ("low", "medium", "high", "xhigh", "max")
VALID_KINDS = ("agy", "shell")
VALID_WRITE_POLICIES = ("readonly", "workspace", "host")

_INIT_LOCK = threading.Lock()
_INITIALIZED_DB_PATHS: set[Path] = set()


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format with millisecond precision."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def canonicalize_cwd(cwd: str) -> str:
    """Normalize a working directory path so equivalent paths match reliably across OSes."""
    expanded = os.path.expanduser(cwd.strip())
    return os.path.realpath(expanded)


def _git_ceiling_dirs() -> set[Path]:
    raw = os.environ.get("GIT_CEILING_DIRECTORIES", "")
    if not raw:
        return set()
    ceilings: set[Path] = set()
    for entry in raw.split(os.pathsep):
        cleaned = entry.strip()
        if cleaned:
            try:
                ceilings.add(Path(canonicalize_cwd(cleaned)))
            except OSError:
                continue
    return ceilings


def resolve_project_root(cwd: str, configured_root: str | Path | None = None) -> str:
    """Resolve the canonical project root for an existing working directory without spawning git.

    Priority:
    1. Nearest ancestor (including cwd) containing a `.git` directory or `.git` file (worktree),
       respecting `GIT_CEILING_DIRECTORIES` when set.
    2. `configured_root` if it exists and is an ancestor of (or equal to) cwd.
    3. Nearest ancestor (within `GIT_CEILING_DIRECTORIES`) containing `go.work` or `go.mod`.
    4. Canonicalized cwd.

    Raises FileNotFoundError if cwd does not exist or is not a directory.
    """
    canonical = Path(canonicalize_cwd(cwd))
    if not canonical.is_dir():
        raise FileNotFoundError(f"Working directory does not exist: {cwd}")

    ceilings = _git_ceiling_dirs()
    ancestors: list[Path] = []
    for candidate in (canonical, *canonical.parents):
        if candidate in ceilings and candidate != canonical:
            break
        ancestors.append(candidate)
        if candidate in ceilings:
            break

    for candidate in ancestors:
        if (candidate / ".git").exists():
            return str(candidate)

    if configured_root is not None and str(configured_root).strip():
        cfg_path = Path(canonicalize_cwd(str(configured_root)))
        if cfg_path.is_dir() and (canonical == cfg_path or cfg_path in canonical.parents):
            return str(cfg_path)

    for candidate in ancestors:
        if (candidate / "go.work").is_file() or (candidate / "go.mod").is_file():
            return str(candidate)

    return str(canonical)


def resolve_mutex_key(cwd: str, configured_root: str | Path | None = None) -> str:
    """Return the canonical project-level mutex key for scheduling, falling back to canonical cwd."""
    try:
        return resolve_project_root(cwd, configured_root=configured_root)
    except OSError:
        return canonicalize_cwd(cwd)


DEFAULT_BUS_DIR = Path(__file__).resolve().parents[2] / ".agy_bus"
TASK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def is_valid_task_id(task_id: Any) -> bool:
    """Return True only if task_id is a safe single-component identifier without traversal."""
    if not isinstance(task_id, str) or not task_id:
        return False
    if ".." in task_id or "/" in task_id or "\\" in task_id or "\x00" in task_id:
        return False
    return bool(TASK_ID_RE.match(task_id))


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


def get_trusted_task_log_path(task_id: str, bus_dir: str | Path | None = None) -> Path:
    """Derive the sole trusted task log path under `<bus_dir>/logs/<task_id>.log`."""
    if not is_valid_task_id(task_id):
        raise ValueError(f"Invalid task_id for log path: {task_id!r}")
    return get_logs_dir(bus_dir) / f"{task_id}.log"


def check_trusted_task_log_path(
    task_id: str,
    stored_log_path: str | None = None,
    bus_dir: str | Path | None = None,
) -> tuple[Path | None, str | None]:
    """Validate task_id and check whether stored_log_path matches the trusted log path."""
    if not is_valid_task_id(task_id):
        return None, f"invalid task_id: {task_id!r}"
    trusted = get_trusted_task_log_path(task_id, bus_dir=bus_dir)
    if stored_log_path:
        norm_stored = os.path.normpath(os.path.expanduser(str(stored_log_path).strip()))
        if norm_stored != str(trusted):
            return trusted, "stored log_path does not match trusted task log location"
    return trusted, None


def open_trusted_logs_dir_fd(bus_dir: str | Path | None = None, *, create: bool = False) -> int:
    """Open `<bus_dir>/logs` without following symlinks and verify it is a real directory."""
    base = get_bus_dir(bus_dir)
    logs_dir = base / "logs"
    if create:
        base.mkdir(parents=True, exist_ok=True)
        if logs_dir.is_symlink():
            raise PermissionError(f"Refusing symlink logs directory: {logs_dir}")
        logs_dir.mkdir(exist_ok=True)
    elif logs_dir.is_symlink():
        raise PermissionError(f"Refusing symlink logs directory: {logs_dir}")

    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        dir_fd = os.open(str(logs_dir), flags)
    except OSError as exc:
        if exc.errno in (getattr(os, "ELOOP", 62), getattr(os, "ENOTDIR", 20)):
            raise PermissionError(f"Refusing untrusted logs directory: {logs_dir}") from exc
        raise
    try:
        st = os.fstat(dir_fd)
        if not stat.S_ISDIR(st.st_mode):
            raise PermissionError(f"Logs path is not a directory: {logs_dir}")
    except Exception:
        os.close(dir_fd)
        raise
    return dir_fd


def open_trusted_log_for_write(task_id: str, bus_dir: str | Path | None = None) -> tuple[IO[str], Path]:
    """Create and open a new trusted task log without following symlinks or truncating existing files."""
    if not is_valid_task_id(task_id):
        raise PermissionError(f"Refusing invalid task_id for log write: {task_id!r}")
    trusted_path = get_trusted_task_log_path(task_id, bus_dir=bus_dir)
    dir_fd = open_trusted_logs_dir_fd(bus_dir, create=True)
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(trusted_path.name, flags, 0o600, dir_fd=dir_fd)
    finally:
        os.close(dir_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise PermissionError(f"Refusing non-regular log target: {trusted_path}")
        return os.fdopen(fd, "w", encoding="utf-8", buffering=1), trusted_path
    except Exception:
        os.close(fd)
        raise


def open_trusted_log_for_read(
    task_id: str,
    bus_dir: str | Path | None = None,
    *,
    binary: bool = False,
) -> tuple[IO[Any], Path]:
    """Open an existing trusted task log for reading without following symlinks."""
    if not is_valid_task_id(task_id):
        raise PermissionError(f"Refusing invalid task_id for log read: {task_id!r}")
    trusted_path = get_trusted_task_log_path(task_id, bus_dir=bus_dir)
    dir_fd = open_trusted_logs_dir_fd(bus_dir, create=False)
    try:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(trusted_path.name, flags, dir_fd=dir_fd)
        except OSError as exc:
            if exc.errno == getattr(os, "ELOOP", 62):
                raise PermissionError(f"Refusing symlink log file: {trusted_path}") from exc
            raise
    finally:
        os.close(dir_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise PermissionError(f"Refusing non-regular log file: {trusted_path}")
        if binary:
            return os.fdopen(fd, "rb"), trusted_path
        return os.fdopen(fd, "r", encoding="utf-8", errors="replace"), trusted_path
    except Exception:
        os.close(fd)
        raise


def verify_trusted_service_log_target(
    filename: str,
    bus_dir: str | Path | None = None,
    *,
    create_dir: bool = False,
) -> Path:
    """Verify that `<bus_dir>/logs/<filename>` is inside a non-symlink logs dir and not a symlink."""
    if not filename or "/" in filename or "\\" in filename or ".." in filename or "\x00" in filename:
        raise PermissionError(f"Invalid service log filename: {filename!r}")
    dir_fd = open_trusted_logs_dir_fd(bus_dir, create=create_dir)
    try:
        try:
            st = os.lstat(filename, dir_fd=dir_fd)
        except FileNotFoundError:
            return get_logs_dir(bus_dir) / filename
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            raise PermissionError(f"Refusing untrusted service log file: {filename}")
        return get_logs_dir(bus_dir) / filename
    finally:
        os.close(dir_fd)


_SAFE_READONLY_BINS = frozenset(
    {
        "ls", "ll", "pwd", "cat", "head", "tail", "wc",
        "grep", "egrep", "fgrep", "ps", "which", "type",
        "stat", "file", "du", "df", "uname", "date", "printenv",
        "echo", "printf", "true", "false", "cut", "tr",
        "basename", "dirname", "realpath", "readlink", "id", "whoami", "hostname",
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


def _trusted_wait_pr_ci_paths() -> set[Path]:
    """Return canonical paths of trusted wait_pr_ci.sh scripts in the install directory."""
    candidates: set[Path] = set()
    default_script = (Path(__file__).resolve().parents[2] / "scripts" / "wait_pr_ci.sh").resolve()
    if default_script.is_file():
        candidates.add(default_script)
    env_install = os.environ.get("AGY_BUS_INSTALL_DIR")
    if env_install and env_install.strip():
        custom_script = (Path(os.path.expanduser(env_install.strip())) / "scripts" / "wait_pr_ci.sh").resolve()
        if custom_script.is_file():
            candidates.add(custom_script)
    return candidates


def _is_trusted_wait_pr_ci_script(raw_path: str) -> bool:
    """Return True only when raw_path resolves to the installed wait_pr_ci.sh script."""
    if not raw_path or not raw_path.strip():
        return False
    if Path(raw_path).name != "wait_pr_ci.sh":
        return False
    try:
        resolved = Path(os.path.expanduser(raw_path.strip())).resolve()
    except OSError:
        return False
    return resolved in _trusted_wait_pr_ci_paths()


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


def _is_readonly_segment(segment: str) -> tuple[bool, str | None]:
    try:
        tokens = shlex.split(segment)
    except ValueError:
        return False, "unbalanced shell quotes"
    if not tokens or "=" in tokens[0]:
        return False, "environment assignment or empty command"
    raw_cmd = tokens[0]
    cmd = Path(raw_cmd).name
    args = tokens[1:]

    if cmd in _SAFE_READONLY_BINS:
        return True, None
    if cmd == "wait_pr_ci.sh":
        if _is_trusted_wait_pr_ci_script(raw_cmd):
            return True, None
        return False, "untrusted wait_pr_ci.sh path"
    if cmd in ("bash", "sh") and args and Path(args[0]).name == "wait_pr_ci.sh":
        if _is_trusted_wait_pr_ci_script(args[0]):
            return True, None
        return False, "untrusted wait_pr_ci.sh path"
    if cmd == "env":
        if not args or all(tok in ("-0", "--null") for tok in args):
            return True, None
        return False, "env with arguments may execute another command"
    if cmd == "uniq":
        positional = 0
        idx = 0
        after_dashdash = False
        while idx < len(args):
            tok = args[idx]
            if after_dashdash:
                positional += 1
                idx += 1
                continue
            if tok == "--":
                after_dashdash = True
                idx += 1
                continue
            if tok in ("-f", "-s", "-w", "--skip-fields", "--skip-chars", "--check-chars"):
                if idx + 1 >= len(args):
                    return False, f"uniq option {tok} is missing its argument"
                idx += 2
                continue
            if tok.startswith(("--skip-fields=", "--skip-chars=", "--check-chars=")):
                idx += 1
                continue
            if tok.startswith("--"):
                idx += 1
                continue
            if tok.startswith("-") and len(tok) > 1:
                cluster = tok[1:]
                consumed_next = False
                for ci, ch in enumerate(cluster):
                    if ch in ("f", "s", "w"):
                        if ci == len(cluster) - 1:
                            consumed_next = True
                        break
                if consumed_next and idx + 1 >= len(args):
                    return False, f"uniq option {tok} is missing its argument"
                idx += 2 if consumed_next else 1
                continue
            positional += 1
            idx += 1
        if positional >= 2:
            return False, "uniq with output file argument can write files"
        return True, None
    if cmd == "sort":
        for tok in args:
            if tok == "--":
                break
            if tok in ("-o", "--output", "--compress-program", "-T", "--temporary-directory"):
                return False, f"sort option {tok} can write files or execute commands"
            if tok.startswith(("--output=", "--compress-program=", "--temporary-directory=")):
                return False, "sort option can write files or execute commands"
            if tok.startswith("-") and not tok.startswith("--") and ("o" in tok[1:] or "T" in tok[1:]):
                return False, f"sort option {tok} can write files"
        return True, None
    if cmd == "rg":
        for tok in args:
            if tok == "--":
                break
            if tok in ("--pre", "--pre-glob") or tok.startswith(("--pre=", "--pre-glob=")):
                return False, "rg preprocessor option can execute external commands"
        return True, None
    if cmd == "fd":
        for tok in args:
            if tok == "--":
                break
            if tok in ("-x", "--exec", "-X", "--exec-batch"):
                return False, "fd exec option can execute external commands"
        return True, None
    if cmd == "sed":
        has_quiet = False
        for tok in args:
            if tok == "--":
                break
            if tok in ("-n", "--quiet", "--silent"):
                has_quiet = True
            elif tok == "--in-place" or tok.startswith("--in-place="):
                return False, "sed in-place option modifies files"
            elif tok.startswith("-") and not tok.startswith("--") and "i" in tok[1:]:
                return False, "sed in-place option modifies files"
        if has_quiet:
            return True, None
        return False, "sed without -n/--quiet is not classified as read-only"
    if cmd == "find":
        if any(tok in _UNSAFE_FIND_FLAGS for tok in args):
            return False, "find contains mutating or exec option"
        return True, None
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
            if tok in ("-c", "--config-env", "--exec-path") or tok.startswith(
                ("-c", "--config-env=", "--exec-path=")
            ):
                return False, f"git global option {tok} is not classified as read-only"
            break
        if idx >= len(args):
            return False, "missing git subcommand"
        sub = args[idx]
        rest = args[idx + 1 :]
        for tok in rest:
            if tok in ("--ext-diff", "--output", "--textconv") or tok.startswith("--output="):
                return False, f"git option {tok} can write files or run external helpers"
        if sub in _READONLY_GIT_SUBCOMMANDS:
            return True, None
        if sub == "branch":
            if not rest:
                return True, None
            i = 0
            while i < len(rest):
                tok = rest[i]
                if tok in _READONLY_GIT_BRANCH_FLAGS:
                    i += 1
                elif tok in ("--merged", "--no-merged", "--contains"):
                    i += 2 if (i + 1 < len(rest) and not rest[i + 1].startswith("-")) else 1
                else:
                    return False, f"git branch option {tok} is not classified as read-only"
            return True, None
        if sub == "worktree":
            if bool(rest) and rest[0] == "list":
                return True, None
            return False, "only git worktree list is read-only"
        if sub == "remote":
            if (not rest) or rest in (["-v"], ["--verbose"]) or rest[0] in ("show", "get-url"):
                return True, None
            return False, "git remote subcommand is not read-only"
        if sub == "tag":
            if not rest:
                return True, None
            if any(t in ("-l", "--list") for t in rest) and not any(
                t in ("-d", "--delete", "-a", "-s", "-f", "--force") for t in rest
            ):
                return True, None
            return False, "git tag mutation option is not read-only"
        return False, f"git {sub} is not classified as read-only"
    if cmd == "gh":
        if len(args) >= 1 and args[0] == "status":
            return True, None
        if len(args) >= 2 and (args[0], args[1]) in _READONLY_GH_PAIRS:
            return True, None
        return False, "gh subcommand is not classified as read-only"
    return False, f"command '{cmd}' is not in the verified read-only allowlist"


def classify_readonly_shell_command(command: str) -> tuple[bool, str | None]:
    """Return (is_verified_readonly, reason_if_not) for a shell command string."""
    if "\n" in command or "\r" in command:
        return False, "multi-line shell scripts are serialized conservatively"
    segments = _split_shell_segments(command)
    if not segments:
        return False, "shell command uses redirection, subshell, or unsupported syntax"
    for seg in segments:
        ok, reason = _is_readonly_segment(seg)
        if not ok:
            return False, reason
    return True, None


def is_readonly_shell_command(command: str) -> bool:
    """Conservatively return True only when every segment of `command` is strictly read-only."""
    ok, _ = classify_readonly_shell_command(command)
    return ok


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
        ("write_policy", "TEXT"),
        ("effective_write_policy", "TEXT"),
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
                    write_policy TEXT,
                    effective_write_policy TEXT,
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
    write_policy: str | None = None,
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
    clean_write_policy: str | None = None
    if write_policy is not None and str(write_policy).strip():
        clean_write_policy = str(write_policy).strip().lower()
        if clean_write_policy not in VALID_WRITE_POLICIES:
            raise ValueError(
                f"write_policy must be one of {VALID_WRITE_POLICIES}, got: {write_policy!r}"
            )

    normalized_cwd = canonicalize_cwd(cwd)

    task_id = f"task_{int(time.time())}_{uuid.uuid4().hex[:8]}"
    log_path = str(get_logs_dir(bus_dir) / f"{task_id}.log")
    now = utc_now_iso()
    # Queue-level compatibility guard: restricted tasks use 'pending_isolated' so legacy Workers
    # (which only query status = 'pending') can never claim and execute them without isolation.
    initial_status = "pending_isolated" if clean_write_policy in ("readonly", "workspace") else "pending"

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
                    remote_agent, skip_permissions, extra_args, write_policy,
                    status, exit_code, summary, log_path,
                    started_at, pid, cancel_requested, git_diff_stat,
                    created_at, updated_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, ?, ?,
                    ?, NULL, NULL, ?,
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
                    clean_write_policy,
                    initial_status,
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
        "status": initial_status,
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
        "write_policy": clean_write_policy,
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

    busy_set = {resolve_mutex_key(c) for c in busy_cwds if c}

    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")

            # Re-verify running tasks with the same read-only classifier so
            # legacy or tampered shell mode='plan' rows still hold the project mutex.
            running_rows = conn.execute(
                """
                SELECT cwd, kind, mode, prompt FROM tasks
                WHERE status = 'running';
                """
            ).fetchall()
            for r in running_rows:
                r_kind = r["kind"] or "agy"
                r_readonly = (
                    r_kind == "shell"
                    and r["mode"] == "plan"
                    and is_readonly_shell_command(r["prompt"] or "")
                )
                if not r_readonly:
                    busy_set.add(resolve_mutex_key(r["cwd"]))

            pending_rows = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status IN ('pending', 'pending_isolated')
                ORDER BY created_at ASC, rowid ASC;
                """
            ).fetchall()

            selected: sqlite3.Row | None = None
            selected_mode: str | None = None
            for row in pending_rows:
                row_kind = row["kind"] or "agy"
                if allowed_set is not None and row_kind not in allowed_set:
                    continue
                if row_kind == "shell":
                    verified_readonly = (
                        row["mode"] == "plan"
                        and is_readonly_shell_command(row["prompt"] or "")
                    )
                    effective_mode = "plan" if verified_readonly else "accept-edits"
                    if verified_readonly or resolve_mutex_key(row["cwd"]) not in busy_set:
                        selected = row
                        selected_mode = effective_mode
                        break
                else:
                    if resolve_mutex_key(row["cwd"]) not in busy_set:
                        selected = row
                        selected_mode = row["mode"]
                        break

            if selected is None:
                conn.execute("COMMIT;")
                return None

            now = utc_now_iso()
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = 'running',
                    mode = ?,
                    started_at = ?,
                    updated_at = ?
                WHERE id = ? AND status IN ('pending', 'pending_isolated');
                """,
                (selected_mode, now, now, selected["id"]),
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


def set_task_effective_write_policy(
    task_id: str,
    effective_write_policy: str | None,
    bus_dir: str | Path | None = None,
) -> None:
    """Record the resolved effective write policy enforced by the Worker."""
    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                UPDATE tasks
                SET effective_write_policy = ?, updated_at = ?
                WHERE id = ?;
                """,
                (effective_write_policy, now, task_id),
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
    effective_write_policy: str | None = None,
    bus_dir: str | Path | None = None,
) -> bool:
    """Mark an active (running/pending) task as done, failed, or cancelled.

    Uses a conditional WHERE clause so late completions cannot overwrite a task
    that was already recovered or finalized. Returns True if updated, False otherwise.
    """
    if status not in ("done", "failed", "cancelled"):
        raise ValueError(f"Terminal status must be 'done', 'failed', or 'cancelled', got: {status!r}")

    usage_json = json.dumps(token_usage, ensure_ascii=False) if token_usage else None
    denied_json = json.dumps(denied_actions, ensure_ascii=False) if denied_actions else None

    now = utc_now_iso()
    with _db_conn(bus_dir) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            cur = conn.execute(
                """
                UPDATE tasks
                SET status = ?,
                    exit_code = ?,
                    summary = ?,
                    conversation_id = COALESCE(?, conversation_id),
                    git_diff_stat = COALESCE(?, git_diff_stat),
                    token_usage = COALESCE(?, token_usage),
                    denied_actions = COALESCE(?, denied_actions),
                    effective_write_policy = COALESCE(?, effective_write_policy),
                    pid = NULL,
                    updated_at = ?
                WHERE id = ? AND status IN ('running', 'pending', 'pending_isolated');
                """,
                (
                    status,
                    exit_code,
                    summary,
                    conversation_id,
                    git_diff_stat,
                    usage_json,
                    denied_json,
                    effective_write_policy,
                    now,
                    task_id,
                ),
            )
            updated = cur.rowcount == 1
            conn.execute("COMMIT;")
            return updated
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
        if status == "pending":
            rows = conn.execute(
                """
                SELECT * FROM tasks
                WHERE status IN ('pending', 'pending_isolated')
                ORDER BY created_at DESC, rowid DESC
                LIMIT ?;
                """,
                (safe_limit,),
            ).fetchall()
        elif status is not None:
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

            if row["status"] in ("pending", "pending_isolated"):
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'cancelled',
                        cancel_requested = 1,
                        summary = 'Cancelled by user before execution.',
                        updated_at = ?
                    WHERE id = ? AND status IN ('pending', 'pending_isolated');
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
            planned_logs = len(to_delete)
            deleted_logs = 0
            missing_logs = 0
            rejected_logs = 0
            failed_logs = 0
            freed_bytes = 0

            dir_fd: int | None = None
            logs_dir_rejected = False
            logs_dir_missing = False
            if to_delete:
                try:
                    dir_fd = open_trusted_logs_dir_fd(bus_dir, create=False)
                except FileNotFoundError:
                    logs_dir_missing = True
                except (PermissionError, OSError):
                    logs_dir_rejected = True

            try:
                for row in to_delete:
                    tid = row["id"]
                    trusted_path, mismatch_warn = check_trusted_task_log_path(
                        tid,
                        row["log_path"],
                        bus_dir=bus_dir,
                    )
                    if trusted_path is None or mismatch_warn is not None:
                        rejected_logs += 1
                        continue
                    if logs_dir_rejected:
                        rejected_logs += 1
                        continue
                    if logs_dir_missing or dir_fd is None:
                        missing_logs += 1
                        continue
                    try:
                        st = os.lstat(trusted_path.name, dir_fd=dir_fd)
                    except FileNotFoundError:
                        missing_logs += 1
                        continue
                    except OSError:
                        failed_logs += 1
                        continue
                    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
                        rejected_logs += 1
                        continue
                    if dry_run:
                        freed_bytes += st.st_size
                        deleted_logs += 1
                        continue
                    try:
                        os.unlink(trusted_path.name, dir_fd=dir_fd)
                        freed_bytes += st.st_size
                        deleted_logs += 1
                    except FileNotFoundError:
                        missing_logs += 1
                    except OSError:
                        failed_logs += 1
            finally:
                if dir_fd is not None:
                    os.close(dir_fd)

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
        "planned_logs": planned_logs,
        "deleted_logs": deleted_logs,
        "missing_logs": missing_logs,
        "rejected_logs": rejected_logs,
        "failed_logs": failed_logs,
        "freed_bytes": freed_bytes,
        "dry_run": bool(dry_run),
        "keep_days": safe_days,
        "keep_min": safe_min,
        "max_tasks": safe_max if safe_max > 0 else None,
    }
