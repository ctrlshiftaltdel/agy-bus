"""macOS OS-level project write isolation via Seatbelt (`sandbox-exec`) with fail-closed policy enforcement."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import sys
from typing import Any

VALID_WRITE_POLICIES = ("readonly", "workspace", "host")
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


def _env_bool_opt(name: str) -> bool | None:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return None
    return raw.strip().lower() not in ("0", "false", "no", "off")


@dataclass(frozen=True)
class IsolationConfig:
    default_policy: str = "host"
    allow_host_policy: bool = True
    allowed_project_roots: tuple[str, ...] = ()
    host_allowed_roots: tuple[str, ...] = ()
    sandbox_exec_bin: str = DEFAULT_SANDBOX_EXEC_BIN

    @classmethod
    def from_env(cls) -> "IsolationConfig":
        raw_default = (os.environ.get("AGY_DEFAULT_WRITE_POLICY") or "host").strip().lower()
        if raw_default not in VALID_WRITE_POLICIES:
            raw_default = "host"
        explicit_allow_host = _env_bool_opt("AGY_ALLOW_HOST_POLICY")
        if explicit_allow_host is None:
            allow_host = raw_default == "host"
        else:
            allow_host = explicit_allow_host
        sandbox_bin = (os.environ.get("AGY_SANDBOX_EXEC_BIN") or DEFAULT_SANDBOX_EXEC_BIN).strip()
        return cls(
            default_policy=raw_default,
            allow_host_policy=allow_host,
            allowed_project_roots=_parse_path_list(os.environ.get("AGY_ALLOWED_PROJECT_ROOTS")),
            host_allowed_roots=_parse_path_list(os.environ.get("AGY_HOST_ALLOWED_ROOTS")),
            sandbox_exec_bin=sandbox_bin or DEFAULT_SANDBOX_EXEC_BIN,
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


def resolve_effective_policy(
    requested_policy: str | None,
    project_root: str | Path,
    config: IsolationConfig,
) -> str:
    """Resolve and authorize the effective write policy for a task (fail-closed)."""
    canonical_root = Path(os.path.realpath(str(project_root)))
    if not canonical_root.is_dir():
        raise IsolationError(f"Project root does not exist: {project_root}")

    if config.allowed_project_roots:
        if not any(_is_within_root(canonical_root, Path(r)) for r in config.allowed_project_roots):
            raise IsolationError(
                f"Project root {canonical_root} is outside Worker authorized roots (AGY_ALLOWED_PROJECT_ROOTS)"
            )

    policy = (requested_policy or "").strip().lower() or config.default_policy
    if policy not in VALID_WRITE_POLICIES:
        raise IsolationError(
            f"Unsupported write_policy {policy!r}; must be one of {VALID_WRITE_POLICIES}"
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

    if policy == "workspace":
        lines.append(f'(allow file-write* (subpath "{_sbpl_escape(real_project)}"))')
        for cache_dir in writable_cache_dirs:
            real_cache = os.path.realpath(str(cache_dir))
            if real_cache == real_bus:
                raise IsolationError("Refusing to grant write access to entire bus_dir as cache")
            lines.append(f'(allow file-write* (subpath "{_sbpl_escape(real_cache)}"))')

    # Protect Worker control plane even if project_root contains bus_dir (e.g. agy-bus itself).
    lines.append(f'(deny file-write* (subpath "{_sbpl_escape(real_bus)}"))')

    for deny_dir in extra_deny_dirs:
        real_deny = os.path.realpath(str(deny_dir))
        if real_deny != real_project and not _is_within_root(Path(real_project), Path(real_deny)):
            lines.append(f'(deny file-write* (subpath "{_sbpl_escape(real_deny)}"))')

    if policy == "workspace":
        for cache_dir in writable_cache_dirs:
            real_cache = os.path.realpath(str(cache_dir))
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

    if sys.platform != "darwin":
        raise IsolationError(
            f"Write isolation policy '{policy}' requires macOS sandbox-exec (current platform: {sys.platform})"
        )

    sandbox_bin = Path(config.sandbox_exec_bin)
    if not sandbox_bin.is_file() or not os.access(str(sandbox_bin), os.X_OK):
        raise IsolationError(
            f"Isolation backend unavailable or not executable: {config.sandbox_exec_bin}"
        )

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
    return {
        "backend": "macos-sandbox-exec" if is_macos else "none",
        "sandbox_exec_bin": config.sandbox_exec_bin,
        "available": available,
        "deprecated_api": is_macos,
        "default_policy": config.default_policy,
        "allow_host_policy": config.allow_host_policy,
        "enforced_by_default": config.default_policy in ("readonly", "workspace"),
        "allowed_project_roots_count": len(config.allowed_project_roots),
        "host_allowed_roots_count": len(config.host_allowed_roots),
    }
