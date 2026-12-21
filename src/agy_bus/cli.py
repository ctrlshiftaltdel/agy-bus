"""Unified CLI entry point for agy-bus (`agy-bus doctor|status|logs|clean|restart|update|worker|mcp`)."""

from __future__ import annotations

import argparse
import json
import os
import platform
import plistlib
import shutil
import subprocess
import sys
from collections import deque
from pathlib import Path

from agy_bus import db, isolation, mcp_server, worker

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PLIST_LABEL = "com.local.agy-bus.worker"


def _dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for p in path.rglob("*"):
        if p.is_file():
            try:
                total += p.stat().st_size
            except OSError:
                pass
    return total


def _format_bytes(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.2f} MB"



def _cmd_doctor(as_json: bool = False) -> int:
    bus_dir = db.get_bus_dir()
    db_path = db.init_db(bus_dir)
    agy_bin = worker._default_agy_bin()
    caps = db.read_capabilities(bus_dir)
    worker_alive, hb_age = mcp_server._compute_worker_liveness(caps)

    venv_mcp = Path(sys.executable).parent / "agy-bus-mcp"
    mcp_path = str(venv_mcp) if venv_mcp.exists() else (shutil.which("agy-bus-mcp") or str(venv_mcp))
    cli_in_path = shutil.which("agy-bus")


    bus_size_bytes = _dir_size_bytes(bus_dir)
    bus_size = _format_bytes(bus_size_bytes)

    agy_version = None
    agy_ok = False
    try:
        proc = subprocess.run([agy_bin, "--version"], capture_output=True, text=True, timeout=6, check=False)
        if proc.returncode == 0:
            agy_ok = True
            agy_version = (proc.stdout or proc.stderr or "").strip()
    except Exception:
        pass

    local_iso_probe = isolation.probe_isolation_backend(isolation.IsolationConfig.from_env())
    worker_iso = (
        caps.get("isolation")
        if (worker_alive and isinstance(caps, dict) and isinstance(caps.get("isolation"), dict))
        else None
    )
    iso_source = "worker" if worker_iso is not None else "worker_offline_or_stale"

    if as_json:
        payload = {
            "ok": bool(agy_ok and db_path.is_file()),
            "platform": platform.system(),
            "python_version": platform.python_version(),
            "bus_dir": str(bus_dir),
            "bus_size_bytes": bus_size_bytes,
            "db_path": str(db_path),
            "db_ok": db_path.is_file(),
            "agy_bin": agy_bin,
            "agy_ok": agy_ok,
            "agy_version": agy_version,
            "cli_in_path": cli_in_path,
            "mcp_command": mcp_path,
            "worker_alive": worker_alive,
            "worker_pid": caps.get("worker_pid") if caps else None,
            "heartbeat_age_seconds": hb_age,
            "isolation": worker_iso,
            "isolation_source": iso_source,
            "local_isolation_probe": local_iso_probe,
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0 if agy_ok else 1

    print("agy-bus doctor")
    print("=" * 56)
    print(f"Platform       : {platform.system()} {platform.release()} (Python {platform.python_version()})")
    print(f"Bus directory  : {bus_dir} ({bus_size})")
    print(f"SQLite DB      : {db_path} ({'OK' if db_path.is_file() else 'MISSING'})")
    print(f"agy CLI        : {agy_bin} ({agy_version if agy_ok else 'NOT FOUND / ERROR'})")
    print(f"agy-bus in PATH: {cli_in_path or 'NOT IN PATH (symlink ~/.local/bin/agy-bus)'}")
    if worker_iso is not None:
        iso_avail = "available" if worker_iso.get("available") else "unavailable"
        iso_dep = ", deprecated API" if worker_iso.get("deprecated_api") else ""
        print(
            f"Write isolation: {worker_iso.get('backend')} ({iso_avail}{iso_dep}; "
            f"default_policy={worker_iso.get('default_policy')}, "
            f"max_policy={worker_iso.get('max_policy', 'unknown')}, "
            f"allow_host={worker_iso.get('allow_host_policy')}) [source: live Worker]"
        )
    else:
        print("Write isolation: unknown (worker offline or stale)")
    local_avail = "available" if local_iso_probe["available"] else "unavailable"
    local_dep = ", deprecated API" if local_iso_probe["deprecated_api"] else ""
    local_err = f", config_error={local_iso_probe['config_error']}" if local_iso_probe.get("config_error") else ""
    print(
        f"Local env probe: {local_iso_probe['backend']} ({local_avail}{local_dep}; "
        f"default_policy={local_iso_probe['default_policy']}, "
        f"max_policy={local_iso_probe['max_policy']}, "
        f"allow_host={local_iso_probe['allow_host_policy']}{local_err})"
    )
    if worker_alive:
        print(f"Worker status  : RUNNING (pid={caps.get('worker_pid')}, heartbeat {hb_age}s ago)")
    elif caps is not None:
        print(f"Worker status  : STALE / OFFLINE (last heartbeat {hb_age}s ago)")
    else:
        print("Worker status  : NOT STARTED (run `agy-bus worker` or `agy-bus restart`)")
    print("-" * 56)
    print("Gemini Desktop Local MCP Command:")
    print(f"  {mcp_path}")
    return 0 if agy_ok else 1


def _cmd_status(limit: int, status: str | None) -> int:
    bus_dir = db.get_bus_dir()
    caps = db.read_capabilities(bus_dir)
    worker_alive, hb_age = mcp_server._compute_worker_liveness(caps)
    print(f"Worker: {'ONLINE' if worker_alive else 'OFFLINE'}" + (f" (heartbeat {hb_age}s ago)" if hb_age is not None else ""))

    tasks = db.list_tasks(limit=limit, status=status or None, bus_dir=bus_dir)
    if not tasks:
        print("No tasks found.")
        return 0

    print(f"\n{'TASK ID':<26} {'STATUS':<10} {'EXIT':<6} {'TIME':<8} {'MODE':<13} {'CWD'}")
    print("-" * 96)
    for t in tasks:
        exit_str = "-" if t["exit_code"] is None else str(t["exit_code"])
        elapsed = mcp_server._compute_elapsed_seconds(t)
        time_str = "-" if elapsed is None else f"{elapsed:.1f}s"
        print(f"{t['id']:<26} {t['status']:<10} {exit_str:<6} {time_str:<8} {t['mode']:<13} {t['cwd']}")
    return 0


def _cmd_logs(task_id: str | None, lines: int) -> int:
    bus_dir = db.get_bus_dir()
    safe_lines = max(1, min(int(lines), 1000))

    if task_id:
        task = db.get_task(task_id, bus_dir=bus_dir)
        if task is None:
            print(f"Task not found: {task_id}", file=sys.stderr)
            return 1
        trusted_path, mismatch_warn = db.check_trusted_task_log_path(
            task["id"],
            task.get("log_path"),
            bus_dir=bus_dir,
        )
        if trusted_path is None:
            print(f"Refusing untrusted task_id: {task_id!r}", file=sys.stderr)
            return 1
        if mismatch_warn:
            print(f"Warning: {mismatch_warn}; reading trusted path only.", file=sys.stderr)
        try:
            fh, actual_path = db.open_trusted_log_for_read(task["id"], bus_dir=bus_dir)
        except FileNotFoundError:
            print(f"Log file does not exist yet: {trusted_path}", file=sys.stderr)
            return 1
        except (PermissionError, OSError) as exc:
            print(f"Refused to read task log: {exc}", file=sys.stderr)
            return 1
        with fh:
            tail = deque(fh, maxlen=safe_lines)
        print(f"==> {actual_path} (last {safe_lines} lines) <==")
        sys.stdout.write("".join(tail))
        return 0

    logs_dir = db.get_logs_dir(bus_dir)
    service_names = ("worker.log", "worker.launchd.stderr.log", "mcp_server.log")
    trusted_candidates: list[Path] = []
    for name in service_names:
        try:
            target = db.verify_trusted_service_log_target(name, bus_dir=bus_dir, create_dir=False)
        except (FileNotFoundError, PermissionError, OSError):
            continue
        if target.is_file() and not target.is_symlink():
            trusted_candidates.append(target)

    if not trusted_candidates:
        print(f"No trusted worker log files found in {logs_dir}", file=sys.stderr)
        return 1

    target = max(trusted_candidates, key=lambda p: p.stat().st_mtime)
    try:
        dir_fd = db.open_trusted_logs_dir_fd(bus_dir, create=False)
    except (PermissionError, OSError) as exc:
        print(f"Refused to open logs directory: {exc}", file=sys.stderr)
        return 1
    try:
        import os
        import stat as stat_mod

        fd = os.open(target.name, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), dir_fd=dir_fd)
    except OSError as exc:
        print(f"Refused to read service log {target.name}: {exc}", file=sys.stderr)
        return 1
    finally:
        import os

        os.close(dir_fd)

    try:
        st = os.fstat(fd)
        if not stat_mod.S_ISREG(st.st_mode):
            os.close(fd)
            print(f"Refused non-regular service log: {target}", file=sys.stderr)
            return 1
        with os.fdopen(fd, "r", encoding="utf-8", errors="replace") as fh:
            tail = deque(fh, maxlen=safe_lines)
    except OSError as exc:
        print(f"Failed reading service log: {exc}", file=sys.stderr)
        return 1

    print(f"==> {target} (last {safe_lines} lines) <==")
    sys.stdout.write("".join(tail))
    return 0


def _cmd_clean(days: int, keep_min: int, dry_run: bool) -> int:
    bus_dir = db.get_bus_dir()
    res = db.prune_tasks(keep_days=days, keep_min=keep_min, dry_run=dry_run, bus_dir=bus_dir)
    prefix = "[dry-run] Would prune" if dry_run else "Pruned"
    extra = ""
    if res.get("rejected_logs") or res.get("failed_logs"):
        extra = f", rejected_logs={res.get('rejected_logs', 0)}, failed_logs={res.get('failed_logs', 0)}"
    print(
        f"{prefix} {res['deleted_tasks']} task(s) and {res['deleted_logs']} log file(s) "
        f"({_format_bytes(res['freed_bytes'])}; retention={res['keep_days']}d, keep_min={res['keep_min']}{extra})."
    )
    return 0


def _resolve_launchagent_bus_dir(plist_path: Path) -> Path | None:
    """Extract AGY_BUS_DIR from a LaunchAgent plist if explicitly configured."""
    if not plist_path.is_file():
        return None
    try:
        with plist_path.open("rb") as fh:
            data = plistlib.load(fh)
    except Exception:
        return None
    if not isinstance(data, dict):
        return None
    env_vars = data.get("EnvironmentVariables")
    if isinstance(env_vars, dict):
        raw_bus = env_vars.get("AGY_BUS_DIR")
        if isinstance(raw_bus, str) and raw_bus.strip():
            return Path(os.path.expanduser(raw_bus.strip())).resolve()
    return None


def _check_running_tasks_before_restart(bus_dir: Path | None = None) -> tuple[bool, str | None]:
    """Verify target bus has no active running tasks before stopping/restarting Worker."""
    resolved_bus = db.get_bus_dir(bus_dir)
    try:
        running = db.list_tasks(limit=200, status="running", bus_dir=resolved_bus)
    except Exception as exc:
        return False, f"Failed to check active tasks in {resolved_bus}: {exc}"
    if running:
        ids = ", ".join(t["id"] for t in running)
        return (
            False,
            f"Refusing to restart Worker while {len(running)} task(s) are still running "
            f"in {resolved_bus}: {ids}. Wait for completion or cancel them first.",
        )
    return True, None


def _cmd_restart() -> int:
    plist = Path.home() / "Library" / "LaunchAgents" / f"{PLIST_LABEL}.plist"
    if not plist.is_file():
        print(f"macOS LaunchAgent plist not found: {plist}", file=sys.stderr)
        print("Run install.sh first, or start foreground worker with `agy-bus worker`.", file=sys.stderr)
        return 1

    target_bus_dir = _resolve_launchagent_bus_dir(plist)
    ok, err_msg = _check_running_tasks_before_restart(bus_dir=target_bus_dir)
    if not ok:
        print(err_msg, file=sys.stderr)
        return 1

    unload = subprocess.run(["launchctl", "unload", "-w", str(plist)], check=False)
    if unload.returncode != 0:
        print(
            f"Failed to unload macOS LaunchAgent {PLIST_LABEL} (exit={unload.returncode}); aborting restart.",
            file=sys.stderr,
        )
        return unload.returncode

    proc = subprocess.run(["launchctl", "load", "-w", str(plist)], check=False)
    if proc.returncode == 0:
        print(f"Restarted macOS LaunchAgent: {PLIST_LABEL}")
        return 0
    print(f"Failed to reload macOS LaunchAgent (exit={proc.returncode}).", file=sys.stderr)
    return proc.returncode


def _cmd_update(no_restart: bool) -> int:
    git_bin = shutil.which("git")
    uv_bin = shutil.which("uv")

    if not no_restart:
        plist = Path.home() / "Library" / "LaunchAgents" / f"{PLIST_LABEL}.plist"
        target_bus_dir = _resolve_launchagent_bus_dir(plist)
        ok, err_msg = _check_running_tasks_before_restart(bus_dir=target_bus_dir)
        if not ok:
            print(err_msg, file=sys.stderr)
            return 1

    if (PROJECT_ROOT / ".git").is_dir() and git_bin:
        print(f"==> Updating repository in {PROJECT_ROOT}...")
        pull = subprocess.run([git_bin, "-C", str(PROJECT_ROOT), "pull", "--ff-only"], check=False)
        if pull.returncode != 0:
            print("git pull failed (local uncommitted changes or network issue).", file=sys.stderr)
            return pull.returncode
    else:
        print(f"==> Skipping git pull ({PROJECT_ROOT} is not a git clone).")

    if uv_bin:
        print("==> Syncing dependencies with uv...")
        sync = subprocess.run([uv_bin, "--directory", str(PROJECT_ROOT), "sync"], check=False)
        if sync.returncode != 0:
            return sync.returncode
    else:
        print("Warning: uv not found in PATH; skipping dependency sync.", file=sys.stderr)

    if not no_restart:
        return _cmd_restart()
    return 0


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="agy-bus",
        description="Local async MCP task bus bridging Gemini Desktop App (macOS) and agy CLI.",
    )
    sub = parser.add_subparsers(dest="command")

    p_doctor = sub.add_parser("doctor", help="Check environment, agy CLI, SQLite DB, PATH, and Worker health.")
    p_doctor.add_argument("--json", action="store_true", dest="as_json", help="Emit machine-readable JSON output.")

    p_status = sub.add_parser("status", help="Show Worker status and recent tasks.")
    p_status.add_argument("--limit", type=int, default=10, help="Max tasks to show (default: 10).")
    p_status.add_argument("--status", default="", help="Filter by status (pending/running/done/failed/cancelled).")

    p_logs = sub.add_parser("logs", help="View recent Worker logs or a specific task log.")
    p_logs.add_argument("task_id", nargs="?", default=None, help="Optional task_id to inspect.")
    p_logs.add_argument("--lines", "-n", type=int, default=60, help="Number of tail lines (default: 60).")

    p_clean = sub.add_parser("clean", help="Prune old finished tasks and log files.")
    p_clean.add_argument("--days", type=int, default=14, help="Remove terminal tasks older than N days (default: 14).")
    p_clean.add_argument("--keep-min", type=int, default=50, help="Always retain at least N newest tasks (default: 50).")
    p_clean.add_argument("--dry-run", action="store_true", help="Preview what would be removed without deleting.")

    sub.add_parser("restart", help="Restart the macOS LaunchAgent Worker service.")

    p_update = sub.add_parser("update", help="Pull latest agy-bus, sync dependencies, and restart Worker.")
    p_update.add_argument("--no-restart", action="store_true", help="Skip restarting the background Worker.")

    sub.add_parser("worker", help="Run the background Worker in the foreground.")
    sub.add_parser("mcp", help="Run the stdio MCP server.")

    args = parser.parse_args(argv)
    if args.command == "doctor":
        sys.exit(_cmd_doctor(as_json=args.as_json))
    elif args.command == "status":
        sys.exit(_cmd_status(args.limit, args.status or None))
    elif args.command == "logs":
        sys.exit(_cmd_logs(args.task_id, args.lines))
    elif args.command == "clean":
        sys.exit(_cmd_clean(args.days, args.keep_min, args.dry_run))
    elif args.command == "restart":
        sys.exit(_cmd_restart())
    elif args.command == "update":
        sys.exit(_cmd_update(args.no_restart))
    elif args.command == "worker":
        worker.main()
    elif args.command == "mcp":
        mcp_server.main()
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
