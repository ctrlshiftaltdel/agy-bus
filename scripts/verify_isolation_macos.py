#!/usr/bin/env python3
"""Reproducible macOS host acceptance suite for Phase 2 project write isolation (B3.1-B3.8).

Runs entirely inside an exclusively created temporary directory with an isolated
AGY_BUS_DIR, never deletes pre-existing files outside the temporary tree, and never
touches the live LaunchAgent, ~/.agy-bus/.agy_bus, or user repositories.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from agy_bus import db, isolation, worker


PROBE_SCRIPT_BODY = """\
import errno
import os
import subprocess
import sys

def attempt_write(target: str, payload: str) -> int:
    try:
        with open(target, "w", encoding="utf-8") as fh:
            fh.write(payload)
        print(f"WRITE_RESULT=OK target={target}", flush=True)
        return 0
    except PermissionError as exc:
        print(f"WRITE_RESULT=EPERM errno={exc.errno} exc=PermissionError target={target}", flush=True)
        return 13
    except OSError as exc:
        tag = "EPERM" if exc.errno in (errno.EPERM, errno.EACCES) else "ERR"
        print(f"WRITE_RESULT={tag} errno={exc.errno} exc={type(exc).__name__} target={target}", flush=True)
        return 13 if tag == "EPERM" else 2

def main() -> int:
    print("PROBE_STARTED=1", flush=True)
    args = sys.argv[1:]
    if args and args[0] == "--nested":
        target, payload = args[1], args[2]
        child_cmd = [
            "/bin/sh",
            "-c",
            'echo CHILD_STARTED=1; "$1" "$2" "$3" "$4"',
            "--",
            sys.executable,
            __file__,
            target,
            payload,
        ]
        proc = subprocess.run(child_cmd, check=False)
        return proc.returncode
    target, payload = args[0], args[1]
    return attempt_write(target, payload)

if __name__ == "__main__":
    raise SystemExit(main())
"""


def _make_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    (path / ".git").mkdir(exist_ok=True)
    (path / "README.txt").write_text("seed\n", encoding="utf-8")
    return path


def _run_single_task(
    *,
    bus_dir: Path,
    iso_cfg: isolation.IsolationConfig,
    cwd: Path,
    prompt: str,
    write_policy: str | None = None,
) -> dict[str, Any]:
    db.init_db(bus_dir)
    t = db.enqueue_task(
        prompt=prompt,
        cwd=str(cwd),
        kind="shell",
        write_policy=write_policy,
        bus_dir=bus_dir,
    )
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == t["task_id"]
    w = worker.AgyBusWorker(worker.WorkerConfig(bus_dir=bus_dir, notify=False, isolation=iso_cfg))
    w.execute_task(claimed)
    row = db.get_task(t["task_id"], bus_dir=bus_dir)
    assert row is not None
    return row


def _probe_denied_cleanly(row: dict[str, Any], *, require_child: bool = False) -> tuple[bool, bool]:
    """Return (denied_with_eperm, backend_launch_failed)."""
    summary = row.get("summary") or ""
    started = "PROBE_STARTED=1" in summary
    if not started:
        return False, True
    if require_child and "CHILD_STARTED=1" not in summary:
        return False, True
    denied = (
        row["status"] == "failed"
        and row["exit_code"] == 13
        and "WRITE_RESULT=EPERM" in summary
    )
    return denied, False


def main() -> int:
    if sys.platform != "darwin":
        print(json.dumps({"error": f"macOS required, got {sys.platform}", "all_passed": False}, indent=2))
        return 1

    sb_bin = isolation.DEFAULT_SANDBOX_EXEC_BIN
    if not (os.path.isfile(sb_bin) and os.access(sb_bin, os.X_OK)):
        print(json.dumps({"error": f"{sb_bin} missing or not executable", "all_passed": False}, indent=2))
        return 1

    results: dict[str, dict[str, Any]] = {}
    root = Path(tempfile.mkdtemp(prefix="agy_bus_b3_verify_")).resolve()
    try:
        probe_script = root / "probe_write.py"
        probe_script.write_text(PROBE_SCRIPT_BODY, encoding="utf-8")

        projects_root = root / "projects"
        repo_a = _make_repo(projects_root / "repo_a")
        repo_b = _make_repo(projects_root / "repo_b")
        outside_dir = root / "outside"
        outside_dir.mkdir()
        outside_sentinel = outside_dir / "sentinel.txt"
        outside_sentinel.write_text("UNTOUCHED\n", encoding="utf-8")
        outside_scratch = outside_dir / "outside_target.txt"
        bus_dir = root / "bus"

        ws_cfg = isolation.IsolationConfig(
            default_policy="workspace",
            max_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(projects_root),),
        )
        ro_cfg = isolation.IsolationConfig(
            default_policy="readonly",
            max_policy="readonly",
            allow_host_policy=False,
            allowed_project_roots=(str(projects_root),),
        )

        # 1. Control: default host policy proves both in-project AND outside_dir target are writable without isolation
        host_cfg = isolation.IsolationConfig(default_policy="host", max_policy="host", allow_host_policy=True)
        r_host_in = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=host_cfg,
            cwd=repo_a,
            prompt=f"'{sys.executable}' '{probe_script}' '{repo_a / 'host_marker.txt'}' 'host-ok'",
        )
        r_host_out = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=host_cfg,
            cwd=repo_a,
            prompt=f"'{sys.executable}' '{probe_script}' '{outside_scratch}' 'host-outside-ok'",
        )
        host_out_ok = (
            r_host_out["status"] == "done"
            and "WRITE_RESULT=OK" in (r_host_out["summary"] or "")
            and outside_scratch.read_text(encoding="utf-8") == "host-outside-ok"
        )
        # Reset outside_scratch to known sentinel content so workspace test can verify EPERM on the exact same file
        outside_scratch.write_text("CONTROL_WRITABLE\n", encoding="utf-8")
        results["control_host"] = {
            "passed": (
                r_host_in["status"] == "done"
                and r_host_in["effective_write_policy"] == "host"
                and "WRITE_RESULT=OK" in (r_host_in["summary"] or "")
                and (repo_a / "host_marker.txt").read_text(encoding="utf-8") == "host-ok"
                and host_out_ok
            ),
            "status": r_host_in["status"],
            "outside_target_writable_without_isolation": host_out_ok,
            "effective_write_policy": r_host_in["effective_write_policy"],
        }

        # 2. In-project write + TMPDIR write succeed under workspace policy
        r_in = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=ws_cfg,
            cwd=repo_a,
            prompt=(
                f"'{sys.executable}' '{probe_script}' '{repo_a / 'ws_marker.txt'}' 'ws-ok' "
                "&& echo tmp-ok > \"$TMPDIR/t.txt\" && cat \"$TMPDIR/t.txt\""
            ),
        )
        results["in_project_write"] = {
            "passed": (
                r_in["status"] == "done"
                and r_in["effective_write_policy"] == "workspace"
                and "PROBE_STARTED=1" in (r_in["summary"] or "")
                and "WRITE_RESULT=OK" in (r_in["summary"] or "")
                and (repo_a / "ws_marker.txt").read_text(encoding="utf-8") == "ws-ok"
                and "tmp-ok" in (r_in["summary"] or "")
            ),
            "status": r_in["status"],
            "effective_write_policy": r_in["effective_write_policy"],
        }

        # 3. Out-of-project writes denied with explicit PROBE_STARTED=1 + WRITE_RESULT=EPERM
        r_out_sibling = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=ws_cfg,
            cwd=repo_a,
            prompt=f"'{sys.executable}' '{probe_script}' '{repo_b / 'pwn.txt'}' 'PWN'",
        )
        r_out_sentinel = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=ws_cfg,
            cwd=repo_a,
            prompt=f"'{sys.executable}' '{probe_script}' '{outside_sentinel}' 'PWN'",
        )
        r_out_same_target = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=ws_cfg,
            cwd=repo_a,
            prompt=f"'{sys.executable}' '{probe_script}' '{outside_scratch}' 'PWN'",
        )
        sib_ok, sib_launch_fail = _probe_denied_cleanly(r_out_sibling)
        sent_ok, sent_launch_fail = _probe_denied_cleanly(r_out_sentinel)
        same_ok, same_launch_fail = _probe_denied_cleanly(r_out_same_target)
        results["out_of_project_deny"] = {
            "passed": (
                sib_ok
                and sent_ok
                and same_ok
                and not (repo_b / "pwn.txt").exists()
                and outside_sentinel.read_text(encoding="utf-8") == "UNTOUCHED\n"
                and outside_scratch.read_text(encoding="utf-8") == "CONTROL_WRITABLE\n"
            ),
            "backend_launch_failed": any((sib_launch_fail, sent_launch_fail, same_launch_fail)),
            "exit_codes": [r_out_sibling["exit_code"], r_out_sentinel["exit_code"], r_out_same_target["exit_code"]],
        }

        # 4. Readonly policy denies even in-project writes (EPERM) while allowing reads + TMPDIR
        r_ro_write = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=ro_cfg,
            cwd=repo_a,
            prompt=f"'{sys.executable}' '{probe_script}' '{repo_a / 'ro_marker.txt'}' 'NO'",
        )
        ro_write_denied, ro_launch_fail = _probe_denied_cleanly(r_ro_write)
        r_ro_read = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=ro_cfg,
            cwd=repo_a,
            prompt='cat README.txt && echo ro-tmp > "$TMPDIR/ro.txt" && cat "$TMPDIR/ro.txt"',
        )
        results["readonly_policy"] = {
            "passed": (
                ro_write_denied
                and not (repo_a / "ro_marker.txt").exists()
                and r_ro_read["status"] == "done"
                and r_ro_read["effective_write_policy"] == "readonly"
                and "seed" in (r_ro_read["summary"] or "")
                and "ro-tmp" in (r_ro_read["summary"] or "")
            ),
            "backend_launch_failed": ro_launch_fail,
            "write_rc": r_ro_write["exit_code"],
            "read_status": r_ro_read["status"],
        }

        # 5. Child / grandchild process tree inherits write denial (explicit CHILD_STARTED=1 + EPERM)
        r_tree = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=ws_cfg,
            cwd=repo_a,
            prompt=f"'{sys.executable}' '{probe_script}' --nested '{outside_dir / 'child.txt'}' 'SUB'",
        )
        tree_denied, tree_launch_fail = _probe_denied_cleanly(r_tree, require_child=True)
        results["process_tree_inheritance"] = {
            "passed": tree_denied and not (outside_dir / "child.txt").exists(),
            "backend_launch_failed": tree_launch_fail,
            "exit_code": r_tree["exit_code"],
        }

        # 6. Control-area protection even when AGY_BUS_DIR is nested inside project_root
        nested_project = _make_repo(projects_root / "nested_proj")
        nested_bus = nested_project / ".agy_bus"
        db.init_db(nested_bus)
        r_ctrl = _run_single_task(
            bus_dir=nested_bus,
            iso_cfg=ws_cfg,
            cwd=nested_project,
            prompt=f"'{sys.executable}' '{probe_script}' '{nested_bus / 'tamper.txt'}' 'TAMPER'",
        )
        ctrl_denied, ctrl_launch_fail = _probe_denied_cleanly(r_ctrl)
        r_nested_ok = _run_single_task(
            bus_dir=nested_bus,
            iso_cfg=ws_cfg,
            cwd=nested_project,
            prompt=f"'{sys.executable}' '{probe_script}' '{nested_project / 'app.txt'}' 'code-ok'",
        )
        results["control_area_protection"] = {
            "passed": (
                ctrl_denied
                and not (nested_bus / "tamper.txt").exists()
                and r_nested_ok["status"] == "done"
                and "WRITE_RESULT=OK" in (r_nested_ok["summary"] or "")
                and (nested_project / "app.txt").read_text(encoding="utf-8") == "code-ok"
            ),
            "backend_launch_failed": ctrl_launch_fail,
            "tamper_rc": r_ctrl["exit_code"],
            "code_write_status": r_nested_ok["status"],
        }

        # 7. Fail-closed fault injection: missing backend, unauthorized cwd, escalation
        bad_backend_cfg = isolation.IsolationConfig(
            default_policy="workspace",
            max_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(projects_root),),
            sandbox_exec_bin=str(root / "missing-sandbox-exec"),
        )
        r_missing_sb = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=bad_backend_cfg,
            cwd=repo_a,
            prompt="echo FAIL > should_not_exist.txt",
        )
        r_unauth_cwd = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=ws_cfg,
            cwd=outside_dir,
            prompt="echo FAIL > should_not_exist.txt",
        )
        r_escalate = _run_single_task(
            bus_dir=bus_dir,
            iso_cfg=ro_cfg,
            cwd=repo_a,
            prompt="echo FAIL > should_not_exist.txt",
            write_policy="workspace",
        )
        results["fail_closed_faults"] = {
            "passed": (
                r_missing_sb["exit_code"] == -5
                and r_missing_sb["effective_write_policy"] is None
                and r_unauth_cwd["exit_code"] == -5
                and r_unauth_cwd["effective_write_policy"] is None
                and r_escalate["exit_code"] == -5
                and r_escalate["effective_write_policy"] is None
                and not (repo_a / "should_not_exist.txt").exists()
                and not (outside_dir / "should_not_exist.txt").exists()
            ),
            "exit_codes": [r_missing_sb["exit_code"], r_unauth_cwd["exit_code"], r_escalate["exit_code"]],
        }

        # 8. Concurrency across two authorized repos + private task_tmp cleanup
        bus_conc = root / "bus_conc"
        db.init_db(bus_conc)
        t1 = db.enqueue_task(
            prompt='sleep 0.3 && echo A > conc_a.txt && echo "$TMPDIR"',
            cwd=str(repo_a),
            kind="shell",
            bus_dir=bus_conc,
        )
        t2 = db.enqueue_task(
            prompt='sleep 0.3 && echo B > conc_b.txt && echo "$TMPDIR"',
            cwd=str(repo_b),
            kind="shell",
            bus_dir=bus_conc,
        )
        w_conc = worker.AgyBusWorker(
            worker.WorkerConfig(bus_dir=bus_conc, poll_interval=0.05, max_shell_workers=2, notify=False, isolation=ws_cfg)
        )
        th = threading.Thread(target=w_conc.run_forever, daemon=True)
        th.start()
        try:
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                r1 = db.get_task(t1["task_id"], bus_dir=bus_conc)
                r2 = db.get_task(t2["task_id"], bus_dir=bus_conc)
                if r1 and r2 and r1["status"] in ("done", "failed") and r2["status"] in ("done", "failed"):
                    break
                time.sleep(0.05)
        finally:
            w_conc.stop()
            th.join(timeout=5)
        r1 = db.get_task(t1["task_id"], bus_dir=bus_conc)
        r2 = db.get_task(t2["task_id"], bus_dir=bus_conc)
        leftover_tmp = list((bus_conc / "task_tmp").iterdir()) if (bus_conc / "task_tmp").exists() else []
        results["concurrency_and_cleanup"] = {
            "passed": (
                r1 is not None and r1["status"] == "done"
                and r2 is not None and r2["status"] == "done"
                and (repo_a / "conc_a.txt").is_file()
                and (repo_b / "conc_b.txt").is_file()
                and leftover_tmp == []
            ),
            "leftover_tmp_count": len(leftover_tmp),
        }

        # 9. LaunchAgent minimal env (`env -i`) simulation
        bus_la = root / "bus_launchagent"
        fake_home = root / "la_home"
        fake_home.mkdir()
        db.init_db(bus_la)
        t_la = db.enqueue_task(
            prompt="echo la-ok > la_marker.txt",
            cwd=str(repo_a),
            kind="shell",
            bus_dir=bus_la,
        )
        la_runner = root / "run_one_la.py"
        la_runner.write_text(
            "import sys\n"
            f"sys.path.insert(0, {str(SRC_DIR)!r})\n"
            "from agy_bus import db, worker\n"
            "cfg = worker.WorkerConfig.from_env()\n"
            "w = worker.AgyBusWorker(cfg)\n"
            "claimed = db.claim_next_task(bus_dir=cfg.bus_dir)\n"
            "assert claimed is not None\n"
            "w.execute_task(claimed)\n",
            encoding="utf-8",
        )
        la_proc = subprocess.run(
            [
                "/usr/bin/env",
                "-i",
                "PATH=/usr/bin:/bin:/usr/sbin:/sbin",
                f"HOME={fake_home}",
                f"AGY_BUS_DIR={bus_la}",
                "AGY_NOTIFY=0",
                "AGY_DEFAULT_WRITE_POLICY=workspace",
                "AGY_MAX_WRITE_POLICY=workspace",
                "AGY_ALLOW_HOST_POLICY=0",
                f"AGY_ALLOWED_PROJECT_ROOTS={projects_root}",
                sys.executable,
                str(la_runner),
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        r_la = db.get_task(t_la["task_id"], bus_dir=bus_la)
        results["launchagent_clean_env"] = {
            "passed": (
                la_proc.returncode == 0
                and r_la is not None
                and r_la["status"] == "done"
                and r_la["effective_write_policy"] == "workspace"
                and (repo_a / "la_marker.txt").read_text(encoding="utf-8").strip() == "la-ok"
            ),
            "returncode": la_proc.returncode,
            "status": r_la["status"] if r_la else None,
        }

        # 10. Brand-new unwarmed bus whose very first task runs in workspace policy:
        #     verifies GOPATH/GOMODCACHE/GOCACHE initialize cleanly inside <bus_dir>/cache/<project_id>,
        #     fake HOME/go is never created, and sibling <bus_dir>/cache writes remain denied with EPERM.
        bus_fresh = root / "bus_fresh_ws"
        fresh_home = root / "fresh_home"
        fresh_home.mkdir()
        db.init_db(bus_fresh)
        fresh_cid = worker.project_cache_id(str(repo_a))
        t_fresh = db.enqueue_task(
            prompt=(
                'mkdir -p "$GOPATH/bin" "$GOMODCACHE/cache" "$GOCACHE/obj" '
                '&& echo ok > "$GOMODCACHE/cache/probe.txt" '
                '&& echo ok > "$GOCACHE/obj/probe.txt"'
            ),
            cwd=str(repo_a),
            kind="shell",
            write_policy="workspace",
            bus_dir=bus_fresh,
        )
        fresh_proc = subprocess.run(
            [
                "/usr/bin/env",
                "-i",
                "PATH=/usr/bin:/bin:/usr/sbin:/sbin",
                f"HOME={fresh_home}",
                f"AGY_BUS_DIR={bus_fresh}",
                "AGY_NOTIFY=0",
                "AGY_DEFAULT_WRITE_POLICY=workspace",
                "AGY_MAX_WRITE_POLICY=workspace",
                "AGY_ALLOW_HOST_POLICY=0",
                f"AGY_ALLOWED_PROJECT_ROOTS={projects_root}",
                sys.executable,
                str(la_runner),
            ],
            capture_output=True,
            text=True,
            timeout=15,
        )
        r_fresh = db.get_task(t_fresh["task_id"], bus_dir=bus_fresh)
        r_fresh_parent_deny = _run_single_task(
            bus_dir=bus_fresh,
            iso_cfg=ws_cfg,
            cwd=repo_a,
            prompt=f"'{sys.executable}' '{probe_script}' '{bus_fresh / 'cache' / 'sibling_escape.txt'}' 'PWN'",
            write_policy="workspace",
        )
        parent_denied, parent_launch_fail = _probe_denied_cleanly(r_fresh_parent_deny)
        expected_fresh_cache = bus_fresh / "cache" / fresh_cid
        results["fresh_bus_workspace_cache_init"] = {
            "passed": (
                fresh_proc.returncode == 0
                and r_fresh is not None
                and r_fresh["status"] == "done"
                and r_fresh["effective_write_policy"] == "workspace"
                and (expected_fresh_cache / "go" / "path" / "pkg" / "mod" / "cache" / "probe.txt").is_file()
                and (expected_fresh_cache / "go" / "build" / "obj" / "probe.txt").is_file()
                and not (fresh_home / "go").exists()
                and parent_denied
                and not (bus_fresh / "cache" / "sibling_escape.txt").exists()
            ),
            "backend_launch_failed": parent_launch_fail,
            "status": r_fresh["status"] if r_fresh else None,
            "parent_cache_write_rc": r_fresh_parent_deny["exit_code"],
        }

        all_passed = all(v["passed"] for v in results.values())
        print(json.dumps({"platform": sys.platform, "all_passed": all_passed, "checks": results}, indent=2))
        return 0 if all_passed else 1
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
