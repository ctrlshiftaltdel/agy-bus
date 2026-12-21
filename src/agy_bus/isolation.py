"""macOS OS-level project write isolation via Seatbelt (`sandbox-exec`) with fail-closed policy enforcement."""

from __future__ import annotations

from dataclasses import dataclass
import logging
import os
from pathlib import Path
import shutil
import stat
import sys
from typing import Any

logger = logging.getLogger("agy_bus.isolation")

VALID_WRITE_POLICIES = ("readonly", "workspace", "host")
POLICY_RANK: dict[str, int] = {
    "readonly": 0,
    "workspace": 1,
    "host": 2,
}
DEFAULT_SANDBOX_EXEC_BIN = "/usr/bin/sandbox-exec"


class IsolationError(RuntimeError):
    """Raised when write isolation policy cannot be authorized or enforced (fail-closed)."""


def _parse_path_list(raw: str | None) -> tuple[str, ...]:
    if not raw or not raw.strip():
        return ()
    roots: list[str] = []
    for entry in raw.split(os.pathsep):
        cleaned = entry.strip()
        if not cleaned:
            continue
        roots.append(os.path.realpath(os.path.expanduser(cleaned)))
    return tuple(dict.fromkeys(roots))


def _parse_env_bool_strict(name: str) -> tuple[bool | None, str | None]:
    raw = os.environ.get(name)
    if raw is None:
        return None, None
    cleaned = raw.strip().lower()
    if cleaned in ("1", "true", "yes", "on"):
        return True, None
    if cleaned in ("0", "false", "no", "off"):
        return False, None
    return None, f"Invalid {name}={raw!r}; expected boolean (1/0/true/false/yes/no/on/off)"


def _broad_forbidden_roots() -> set[Path]:
    """Return overly broad directories that must never serve as a restricted workspace root."""
    candidates = [
        "/",
        "/Users",
        "/home",
        "/var",
        "/private",
        "/private/var",
        "/tmp",
        "/private/tmp",
        "/etc",
        "/private/etc",
        "/usr",
        "/System",
        "/Library",
        "/Applications",
        os.path.expanduser("~"),
    ]
    roots: set[Path] = set()
    for item in candidates:
        if not item:
            continue
        try:
            roots.add(Path(os.path.realpath(item)))
        except OSError:
            continue
    return roots


def is_overly_broad_root(path: str | Path) -> bool:
    """Return True if path resolves to filesystem root, HOME, /Users, /tmp, or other broad system roots."""
    try:
        resolved = Path(os.path.realpath(str(path)))
    except OSError:
        return True
    return resolved in _broad_forbidden_roots()


@dataclass(frozen=True)
class IsolationConfig:
    default_policy: str = "host"
    max_policy: str | None = None
    allow_host_policy: bool = True
    allowed_project_roots: tuple[str, ...] = ()
    host_allowed_roots: tuple[str, ...] = ()
    sandbox_exec_bin: str = DEFAULT_SANDBOX_EXEC_BIN
    config_error: str | None = None

    def effective_max_policy(self) -> str:
        """Return the effective ceiling policy when max_policy was omitted in programmatic construction."""
        if self.max_policy is not None:
            return self.max_policy
        if self.allow_host_policy:
            return "host"
        if self.default_policy in VALID_WRITE_POLICIES and self.default_policy != "host":
            return self.default_policy
        return "workspace"

    @classmethod
    def from_env(cls) -> "IsolationConfig":
        errors: list[str] = []

        raw_default_env = os.environ.get("AGY_DEFAULT_WRITE_POLICY")
        if raw_default_env is None:
            default_policy = "host"
        else:
            cleaned_default = raw_default_env.strip().lower()
            if cleaned_default in VALID_WRITE_POLICIES:
                default_policy = cleaned_default
            else:
                default_policy = raw_default_env
                errors.append(
                    f"Invalid AGY_DEFAULT_WRITE_POLICY={raw_default_env!r}; must be one of {VALID_WRITE_POLICIES}"
                )

        explicit_allow_host, allow_host_err = _parse_env_bool_strict("AGY_ALLOW_HOST_POLICY")
        if allow_host_err:
            errors.append(allow_host_err)

        raw_max_env = os.environ.get("AGY_MAX_WRITE_POLICY")
        explicit_max: str | None = None
        if raw_max_env is not None:
            cleaned_max = raw_max_env.strip().lower()
            if cleaned_max in VALID_WRITE_POLICIES:
                explicit_max = cleaned_max
            else:
                errors.append(
                    f"Invalid AGY_MAX_WRITE_POLICY={raw_max_env!r}; must be one of {VALID_WRITE_POLICIES}"
                )

        if errors:
            # Fail-closed: never fall back to host or allow_host_policy=True on config errors.
            return cls(
                default_policy=default_policy,
                max_policy="readonly",
                allow_host_policy=False,
                allowed_project_roots=_parse_path_list(os.environ.get("AGY_ALLOWED_PROJECT_ROOTS")),
                host_allowed_roots=_parse_path_list(os.environ.get("AGY_HOST_ALLOWED_ROOTS")),
                sandbox_exec_bin=(os.environ.get("AGY_SANDBOX_EXEC_BIN") or DEFAULT_SANDBOX_EXEC_BIN).strip()
                or DEFAULT_SANDBOX_EXEC_BIN,
                config_error="; ".join(errors),
            )

        if explicit_allow_host is None:
            allow_host = (default_policy == "host") or (explicit_max == "host")
        else:
            allow_host = explicit_allow_host

        if explicit_max is not None:
            max_policy = explicit_max
            if max_policy == "host" and explicit_allow_host is False:
                errors.append(
                    "Conflicting config: AGY_MAX_WRITE_POLICY='host' with AGY_ALLOW_HOST_POLICY=0"
                )
            elif max_policy != "host":
                allow_host = False
        else:
            if allow_host:
                max_policy = "host"
            else:
                max_policy = default_policy

        if default_policy == "host" and not allow_host:
            errors.append(
                "Conflicting config: AGY_DEFAULT_WRITE_POLICY='host' with AGY_ALLOW_HOST_POLICY=0"
            )
        if default_policy in POLICY_RANK and max_policy in POLICY_RANK:
            if POLICY_RANK[default_policy] > POLICY_RANK[max_policy]:
                errors.append(
                    f"Conflicting config: AGY_DEFAULT_WRITE_POLICY={default_policy!r} exceeds max_policy={max_policy!r}"
                )

        sandbox_bin = (os.environ.get("AGY_SANDBOX_EXEC_BIN") or DEFAULT_SANDBOX_EXEC_BIN).strip()
        if errors:
            return cls(
                default_policy=default_policy,
                max_policy="readonly",
                allow_host_policy=False,
                allowed_project_roots=_parse_path_list(os.environ.get("AGY_ALLOWED_PROJECT_ROOTS")),
                host_allowed_roots=_parse_path_list(os.environ.get("AGY_HOST_ALLOWED_ROOTS")),
                sandbox_exec_bin=sandbox_bin or DEFAULT_SANDBOX_EXEC_BIN,
                config_error="; ".join(errors),
            )

        return cls(
            default_policy=default_policy,
            max_policy=max_policy,
            allow_host_policy=allow_host,
            allowed_project_roots=_parse_path_list(os.environ.get("AGY_ALLOWED_PROJECT_ROOTS")),
            host_allowed_roots=_parse_path_list(os.environ.get("AGY_HOST_ALLOWED_ROOTS")),
            sandbox_exec_bin=sandbox_bin or DEFAULT_SANDBOX_EXEC_BIN,
            config_error=None,
        )


def _is_within_root(target: Path, root: Path) -> bool:
    try:
        t = Path(os.path.realpath(str(target)))
        r = Path(os.path.realpath(str(root)))
    except OSError:
        return False
    return t == r or r in t.parents


def _sbpl_escape(path: str) -> str:
    if "\x00" in path or "\n" in path or "\r" in path:
        raise IsolationError(f"Path contains unsafe control character for SBPL policy: {path!r}")
    return path.replace("\\", "\\\\").replace('"', '\\"')


def validate_config(config: IsolationConfig) -> None:
    """Validate an IsolationConfig instance fail-closed."""
    if config.config_error:
        raise IsolationError(f"Invalid isolation configuration: {config.config_error}")
    if config.default_policy not in VALID_WRITE_POLICIES:
        raise IsolationError(
            f"Invalid default_policy={config.default_policy!r}; must be one of {VALID_WRITE_POLICIES}"
        )
    if config.default_policy == "host" and not config.allow_host_policy:
        raise IsolationError(
            "Conflicting isolation configuration: default_policy='host' with allow_host_policy=False"
        )
    max_pol = config.effective_max_policy()
    if max_pol not in VALID_WRITE_POLICIES:
        raise IsolationError(
            f"Invalid max_policy={max_pol!r}; must be one of {VALID_WRITE_POLICIES}"
        )
    if POLICY_RANK[config.default_policy] > POLICY_RANK[max_pol]:
        raise IsolationError(
            f"default_policy={config.default_policy!r} exceeds max_policy={max_pol!r}"
        )
    for root_entry in config.allowed_project_roots:
        if is_overly_broad_root(root_entry):
            raise IsolationError(
                f"Refusing overly broad authorized project root in AGY_ALLOWED_PROJECT_ROOTS: {root_entry}"
            )


def resolve_effective_policy(
    requested_policy: str | None,
    project_root: str | Path,
    config: IsolationConfig,
    *,
    cwd: str | Path | None = None,
) -> str:
    """Resolve and authorize the effective write policy for a task (fail-closed)."""
    validate_config(config)

    canonical_root = Path(os.path.realpath(str(project_root)))
    if not canonical_root.is_dir():
        raise IsolationError(f"Project root does not exist: {project_root}")

    if cwd is not None:
        canonical_cwd = Path(os.path.realpath(str(cwd)))
        if not canonical_cwd.is_dir():
            raise IsolationError(f"Working directory does not exist: {cwd}")
        if not _is_within_root(canonical_cwd, canonical_root):
            raise IsolationError(
                f"Working directory {canonical_cwd} resolves outside project root {canonical_root}"
            )

    policy = (requested_policy or "").strip().lower() or config.default_policy
    if policy not in VALID_WRITE_POLICIES:
        raise IsolationError(
            f"Unsupported write_policy {policy!r}; must be one of {VALID_WRITE_POLICIES}"
        )

    max_pol = config.effective_max_policy()
    if POLICY_RANK[policy] > POLICY_RANK[max_pol]:
        raise IsolationError(
            f"Requested write_policy {policy!r} exceeds Worker max_policy {max_pol!r}"
        )

    if config.allowed_project_roots:
        for root_entry in config.allowed_project_roots:
            if is_overly_broad_root(root_entry):
                raise IsolationError(
                    f"Refusing overly broad authorized project root in AGY_ALLOWED_PROJECT_ROOTS: {root_entry}"
                )
        if not any(_is_within_root(canonical_root, Path(r)) for r in config.allowed_project_roots):
            raise IsolationError(
                f"Project root {canonical_root} is outside Worker authorized roots (AGY_ALLOWED_PROJECT_ROOTS)"
            )
    elif policy in ("readonly", "workspace"):
        raise IsolationError(
            f"Restricted write policy {policy!r} requires non-empty AGY_ALLOWED_PROJECT_ROOTS on Worker"
        )

    if policy in ("readonly", "workspace") and is_overly_broad_root(canonical_root):
        raise IsolationError(
            f"Refusing overly broad project root for restricted write policy {policy!r}: {canonical_root}"
        )

    if policy == "host":
        if not config.allow_host_policy:
            raise IsolationError(
                "Host write policy is disabled on this Worker (set AGY_ALLOW_HOST_POLICY=1 to authorize)"
            )
        if config.host_allowed_roots:
            if not any(_is_within_root(canonical_root, Path(r)) for r in config.host_allowed_roots):
                raise IsolationError(
                    f"Project root {canonical_root} is not authorized for host write policy (AGY_HOST_ALLOWED_ROOTS)"
                )

    return policy


def check_isolation_backend_ready(policy: str, config: IsolationConfig) -> Path | None:
    """Verify the isolation backend binary is supported and executable before creating temp dirs."""
    if policy == "host":
        return None
    if sys.platform != "darwin":
        raise IsolationError(
            f"Write isolation policy '{policy}' requires macOS sandbox-exec (current platform: {sys.platform})"
        )
    sandbox_bin = Path(config.sandbox_exec_bin)
    if not sandbox_bin.is_file() or not os.access(str(sandbox_bin), os.X_OK):
        raise IsolationError(
            f"Isolation backend unavailable or not executable: {config.sandbox_exec_bin}"
        )
    return sandbox_bin


def _open_trusted_task_tmp_parent_fd(bus_dir: str | Path, *, create: bool) -> tuple[int, Path]:
    """Open `<realpath(bus_dir)>/task_tmp` without following symlinks on `task_tmp`."""
    bus_real = Path(os.path.realpath(str(bus_dir)))
    parent = bus_real / "task_tmp"
    if create:
        bus_real.mkdir(parents=True, exist_ok=True)
        if parent.is_symlink():
            raise IsolationError(f"Refusing symlink task_tmp parent directory: {parent}")
        parent.mkdir(exist_ok=True)
    elif parent.is_symlink():
        raise IsolationError(f"Refusing symlink task_tmp parent directory: {parent}")

    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        parent_fd = os.open(str(parent), flags)
    except OSError as exc:
        raise IsolationError(f"Refusing untrusted task_tmp parent directory {parent}: {exc}") from exc
    try:
        st = os.fstat(parent_fd)
        if not stat.S_ISDIR(st.st_mode):
            raise IsolationError(f"task_tmp parent is not a directory: {parent}")
    except Exception:
        os.close(parent_fd)
        raise
    return parent_fd, parent


def create_private_task_tmp(bus_dir: str | Path, task_id: str) -> tuple[Path, tuple[int, int]]:
    """Exclusively create `<bus_dir>/task_tmp/<task_id>` and return (path, (st_dev, st_ino)).

    Refuses invalid task_ids, symlink parents, and pre-existing directories so cleanup
    can only ever remove a directory created by this exact invocation.
    """
    from agy_bus import db

    if not db.is_valid_task_id(task_id):
        raise IsolationError(f"Refusing invalid task_id for private task_tmp: {task_id!r}")

    parent_fd, parent = _open_trusted_task_tmp_parent_fd(bus_dir, create=True)
    try:
        try:
            os.mkdir(task_id, 0o700, dir_fd=parent_fd)
        except FileExistsError as exc:
            raise IsolationError(
                f"Refusing to reuse pre-existing task_tmp directory: {parent / task_id}"
            ) from exc
        except OSError as exc:
            raise IsolationError(
                f"Failed to create private task_tmp directory {parent / task_id}: {exc}"
            ) from exc

        st = os.lstat(task_id, dir_fd=parent_fd)
        if not stat.S_ISDIR(st.st_mode) or stat.S_ISLNK(st.st_mode):
            raise IsolationError(f"Created task_tmp entry is not a real directory: {parent / task_id}")
        return parent / task_id, (st.st_dev, st.st_ino)
    finally:
        os.close(parent_fd)


def cleanup_private_task_tmp(
    bus_dir: str | Path,
    task_id: str,
    expected_identity: tuple[int, int] | None,
) -> bool:
    """Remove `<bus_dir>/task_tmp/<task_id>` ONLY if its (st_dev, st_ino) matches expected_identity."""
    from agy_bus import db

    if expected_identity is None or not db.is_valid_task_id(task_id):
        return False

    try:
        parent_fd, parent = _open_trusted_task_tmp_parent_fd(bus_dir, create=False)
    except (IsolationError, OSError):
        return False

    try:
        try:
            st = os.lstat(task_id, dir_fd=parent_fd)
        except OSError:
            return False
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            return False
        if (st.st_dev, st.st_ino) != expected_identity:
            return False
        target = parent / task_id
        had_error = False
        try:
            shutil.rmtree(target)
        except OSError as exc:
            had_error = True
            logger.warning("Failed to clean up private task_tmp %s: %s", target, exc)
        if target.exists():
            if not had_error:
                logger.warning("Private task_tmp still exists after cleanup: %s", target)
            return False
        return not had_error
    finally:
        os.close(parent_fd)


def build_sbpl_profile(
    *,
    policy: str,
    project_root: str | Path,
    task_tmp_dir: str | Path,
    bus_dir: str | Path,
    writable_cache_dirs: tuple[str | Path, ...] = (),
    extra_deny_dirs: tuple[str | Path, ...] = (),
) -> str:
    """Generate a macOS Seatbelt SBPL profile restricting file writes.

    In Apple SBPL, later matching rules take precedence over earlier rules:
    1. Deny all file-write* globally.
    2. Allow standard null/tty pseudo-devices.
    3. For `workspace`, allow project_root and project-scoped cache directories.
    4. Explicitly deny bus_dir (bus.db, worker.lock, capabilities.json, logs, other tasks)
       and extra control directories.
    5. Re-allow ONLY this project's cache subdirs (if inside bus_dir) and this task's private task_tmp_dir.
    """
    if policy not in ("readonly", "workspace"):
        raise IsolationError(f"SBPL profile only applies to restricted policies, got: {policy!r}")

    real_project = os.path.realpath(str(project_root))
    real_task_tmp = os.path.realpath(str(task_tmp_dir))
    real_bus = os.path.realpath(str(bus_dir))

    lines: list[str] = [
        "(version 1)",
        "(allow default)",
        "(deny file-write*)",
        '(allow file-write* (literal "/dev/null") (literal "/dev/zero") (literal "/dev/tty") (literal "/dev/dtracehelper"))',
    ]

    validated_cache_dirs: list[str] = []
    if policy == "workspace" and writable_cache_dirs:
        bus_real_path = Path(real_bus)
        bus_cache_base = bus_real_path / "cache"
        if bus_cache_base.is_symlink():
            raise IsolationError(f"Refusing symlink bus cache root: {bus_cache_base}")
        real_bus_cache = os.path.realpath(str(bus_cache_base))
        for cache_dir in writable_cache_dirs:
            raw_cache = Path(os.path.expanduser(str(cache_dir)))
            if raw_cache.is_symlink():
                raise IsolationError(f"Refusing symlink writable cache directory: {raw_cache}")
            # Check intermediate components when lexically under bus_dir or real_bus
            for anchor in (Path(os.path.expanduser(str(bus_dir))), bus_real_path):
                try:
                    rel = raw_cache.relative_to(anchor)
                except ValueError:
                    continue
                cur = anchor
                for part in rel.parts:
                    cur = cur / part
                    if cur.is_symlink():
                        raise IsolationError(f"Refusing symlink component in cache path: {cur}")
            real_cache = os.path.realpath(str(raw_cache))
            if real_cache in (real_bus, real_bus_cache):
                raise IsolationError(f"Refusing overly broad cache directory: {real_cache}")
            in_project = _is_within_root(Path(real_cache), Path(real_project))
            in_bus_cache = _is_within_root(Path(real_cache), Path(real_bus_cache)) and _is_within_root(
                Path(real_cache), bus_real_path
            )
            if not (in_project or in_bus_cache):
                raise IsolationError(
                    f"Writable cache directory resolves outside project and trusted bus cache: {real_cache}"
                )
            validated_cache_dirs.append(real_cache)

    if policy == "workspace":
        lines.append(f'(allow file-write* (subpath "{_sbpl_escape(real_project)}"))')
        for real_cache in validated_cache_dirs:
            lines.append(f'(allow file-write* (subpath "{_sbpl_escape(real_cache)}"))')

    # Protect Worker control plane even if project_root contains bus_dir (e.g. agy-bus itself).
    lines.append(f'(deny file-write* (subpath "{_sbpl_escape(real_bus)}"))')

    for deny_dir in extra_deny_dirs:
        real_deny = os.path.realpath(str(deny_dir))
        if real_deny != real_project and not _is_within_root(Path(real_project), Path(real_deny)):
            lines.append(f'(deny file-write* (subpath "{_sbpl_escape(real_deny)}"))')

    if policy == "workspace":
        for real_cache in validated_cache_dirs:
            if _is_within_root(Path(real_cache), Path(real_bus)) and real_cache != real_bus:
                lines.append(f'(allow file-write* (subpath "{_sbpl_escape(real_cache)}"))')

    # Private per-task temp directory is always writable in both readonly and workspace.
    lines.append(f'(allow file-write* (subpath "{_sbpl_escape(real_task_tmp)}"))')
    return "\n".join(lines)


def wrap_command_with_isolation(
    cmd: list[str],
    *,
    policy: str,
    project_root: str | Path,
    task_tmp_dir: str | Path,
    bus_dir: str | Path,
    config: IsolationConfig,
    writable_cache_dirs: tuple[str | Path, ...] = (),
    extra_deny_dirs: tuple[str | Path, ...] = (),
) -> tuple[list[str], str | None]:
    """Wrap subprocess argv with macOS `sandbox-exec` when policy is restricted (fail-closed)."""
    if policy == "host":
        return list(cmd), None

    sandbox_bin = check_isolation_backend_ready(policy, config)
    assert sandbox_bin is not None

    profile = build_sbpl_profile(
        policy=policy,
        project_root=project_root,
        task_tmp_dir=task_tmp_dir,
        bus_dir=bus_dir,
        writable_cache_dirs=writable_cache_dirs,
        extra_deny_dirs=extra_deny_dirs,
    )
    return [str(sandbox_bin), "-p", profile, *cmd], profile


def probe_isolation_backend(config: IsolationConfig) -> dict[str, Any]:
    """Return structured isolation backend status for capabilities.json and `agy-bus doctor`."""
    is_macos = sys.platform == "darwin"
    sandbox_bin = Path(config.sandbox_exec_bin)
    available = is_macos and sandbox_bin.is_file() and os.access(str(sandbox_bin), os.X_OK)
    max_pol = config.effective_max_policy()
    valid = config.config_error is None and config.default_policy in VALID_WRITE_POLICIES
    return {
        "backend": "macos-sandbox-exec" if is_macos else "none",
        "sandbox_exec_bin": config.sandbox_exec_bin,
        "available": available,
        "deprecated_api": is_macos,
        "valid": valid,
        "config_error": config.config_error,
        "default_policy": config.default_policy,
        "max_policy": max_pol,
        "allow_host_policy": config.allow_host_policy,
        "enforced_by_default": valid and config.default_policy in ("readonly", "workspace"),
        "allowed_project_roots_count": len(config.allowed_project_roots),
        "host_allowed_roots_count": len(config.host_allowed_roots),
    }
