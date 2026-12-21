"""Phase 1 hardening regression tests (A1-A6)."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from agy_bus import cli, db, mcp_server

REPO_ROOT = Path(__file__).resolve().parents[1]
WAIT_PR_CI = REPO_ROOT / "scripts" / "wait_pr_ci.sh"


def _make_counting_gh(bin_dir: Path, state_file: Path) -> Path:
    bin_dir.mkdir(parents=True, exist_ok=True)
    mock_gh = bin_dir / "gh"
    mock_gh.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "sf = Path(os.environ['MOCK_GH_STATE'])\n"
        "n = int(sf.read_text()) if sf.exists() else 0\n"
        "sf.write_text(str(n + 1))\n"
        "mode = os.environ.get('MOCK_GH_MODE', 'pass')\n"
        "if mode == 'pass':\n"
        "    print(json.dumps([{'name': 'ci', 'bucket': 'pass', 'state': 'SUCCESS'}]))\n"
        "    sys.exit(0)\n"
        "sys.exit(1)\n",
        encoding="utf-8",
    )
    mock_gh.chmod(0o755)
    return mock_gh


@pytest.mark.parametrize(
    "bad_args",
    [
        ["123", "--interval"],
        ["123", "--max-polls"],
        ["--pr"],
        ["123", "--interval", "--max-polls", "5"],
        ["123", "--max-polls", "--interval", "0"],
        ["--pr", "--interval", "0"],
        ["123", "--interval", "-1"],
        ["123", "--interval", "abc"],
        ["123", "--interval", ""],
        ["123", "--max-polls", "0"],
        ["123", "--max-polls", "-2"],
        ["123", "--max-polls", "xyz"],
        ["123", "--max-polls", ""],
        ["--pr", ""],
        ["--pr", ",,,"],
        ["123", "--unknown-flag"],
    ],
)
def test_a6_wait_pr_ci_rejects_invalid_args_fast_without_calling_gh(
    tmp_path: Path,
    bad_args: list[str],
) -> None:
    bin_dir = tmp_path / "bin"
    state_file = tmp_path / "gh_calls.txt"
    _make_counting_gh(bin_dir, state_file)

    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}:{env.get('PATH', '')}"
    env["MOCK_GH_STATE"] = str(state_file)
    env["MOCK_GH_MODE"] = "pass"

    proc = subprocess.run(
        ["/bin/bash", str(WAIT_PR_CI), *bad_args],
        env=env,
        capture_output=True,
        text=True,
        timeout=3,
    )
    assert proc.returncode == 2, f"args={bad_args} rc={proc.returncode} out={proc.stdout!r} err={proc.stderr!r}"
    assert proc.stderr.strip(), f"Expected diagnostic error on stderr for args={bad_args}"
    assert not state_file.exists(), f"gh should not be invoked for invalid args={bad_args}"


def _insert_raw_task(
    bus_dir: Path,
    *,
    task_id: str,
    cwd: str,
    log_path: str,
    status: str = "done",
    updated_at: str = "2020-01-01T00:00:00.000+00:00",
) -> None:
    db.init_db(bus_dir)
    conn = db.connect_db(bus_dir)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            INSERT INTO tasks (
                id, kind, prompt, cwd, mode, use_sandbox, status, log_path, created_at, updated_at
            ) VALUES (?, 'shell', 'echo hi', ?, 'accept-edits', 0, ?, ?, ?, ?);
            """,
            (task_id, cwd, status, log_path, updated_at, updated_at),
        )
        conn.execute("COMMIT;")
    finally:
        conn.close()


def test_a5_log_path_confinement_protects_sentinel_across_all_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import asyncio
    from agy_bus import cli, db, mcp_server
    from agy_bus.worker import AgyBusWorker, WorkerConfig

    sentinel = tmp_path / "sentinel_secret.txt"
    sentinel_content = "SENTINEL_SECRET_9f8a7b6c\nline2\n"
    sentinel.write_text(sentinel_content, encoding="utf-8")
    orig_mtime = sentinel.stat().st_mtime_ns

    bus_dir = tmp_path / "bus_a5"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    # 1. External log_path in DB (tampered) + invalid task_id + file symlink inside logs/
    _insert_raw_task(bus_dir, task_id="task_ext_01", cwd=str(repo), log_path=str(sentinel), status="running")
    _insert_raw_task(bus_dir, task_id="../sentinel_secret", cwd=str(repo), log_path=str(sentinel), status="done")

    symlink_tid = "task_symlink_01"
    symlink_log = bus_dir / "logs" / f"{symlink_tid}.log"
    symlink_log.symlink_to(sentinel)
    _insert_raw_task(bus_dir, task_id=symlink_tid, cwd=str(repo), log_path=str(symlink_log), status="running")

    # MCP get_task_status (activity + log_tail) must never leak sentinel or expose untrusted path
    for tid in ("task_ext_01", "../sentinel_secret", symlink_tid):
        st = asyncio.run(mcp_server.get_task_status(tid, include_log_tail=True, tail_lines=10))
        assert sentinel_content.strip() not in (st.get("log_tail") or "")
        assert "SENTINEL_SECRET" not in (st.get("last_activity") or "")
        assert st.get("log_path") != str(sentinel)

    # CLI _cmd_logs must reject and never print sentinel
    for tid in ("task_ext_01", "../sentinel_secret", symlink_tid):
        rc = cli._cmd_logs(tid, 20)
        captured = capsys.readouterr()
        assert rc != 0
        assert "SENTINEL_SECRET" not in captured.out
        assert "SENTINEL_SECRET" not in captured.err

    # Worker _open_log_file must never overwrite sentinel:
    # - tampered external log_path with valid task_id writes ONLY to trusted logs/<id>.log
    # - invalid task_id and symlinked log file are refused (return None)
    worker = AgyBusWorker(WorkerConfig(bus_dir=bus_dir, notify=False))
    row_ext = db.get_task("task_ext_01", bus_dir=bus_dir)
    assert row_ext is not None
    fh_ext = worker._open_log_file(row_ext["log_path"], row_ext, ["echo", "hi"])
    if fh_ext is not None:
        fh_ext.close()
        assert (bus_dir / "logs" / "task_ext_01.log").is_file()
    for tid in ("../sentinel_secret", symlink_tid):
        row = db.get_task(tid, bus_dir=bus_dir)
        assert row is not None
        fh = worker._open_log_file(row["log_path"], row, ["echo", "hi"])
        assert fh is None

    # Mark all done and test dry_run + real prune_tasks
    conn = db.connect_db(bus_dir)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute("UPDATE tasks SET status = 'done', updated_at = '2020-01-01T00:00:00.000+00:00';")
        conn.execute("COMMIT;")
    finally:
        conn.close()

    # Add one normal log that SHOULD be pruned
    normal_tid = "task_normal_01"
    normal_log = bus_dir / "logs" / f"{normal_tid}.log"
    normal_log.write_text("normal log content\n", encoding="utf-8")
    _insert_raw_task(bus_dir, task_id=normal_tid, cwd=str(repo), log_path=str(normal_log), status="done")

    dry = db.prune_tasks(keep_days=1, keep_min=0, dry_run=True, bus_dir=bus_dir)
    assert dry["deleted_logs"] == 1
    assert dry["rejected_logs"] == 3
    assert normal_log.is_file()

    pruned = db.prune_tasks(keep_days=1, keep_min=0, dry_run=False, bus_dir=bus_dir)
    assert pruned["deleted_logs"] == 1
    assert pruned["rejected_logs"] == 3
    assert not normal_log.exists()

    # Sentinel must be completely untouched
    assert sentinel.is_file()
    assert sentinel.read_text(encoding="utf-8") == sentinel_content
    assert sentinel.stat().st_mtime_ns == orig_mtime

    # 2. Symlinked logs directory must be rejected across worker, mcp, and prune
    bus_dir_sym = tmp_path / "bus_a5_symdir"
    outside_dir = tmp_path / "outside_logs_target"
    outside_dir.mkdir()
    outside_file = outside_dir / "task_dirsym_01.log"
    outside_file.write_text(sentinel_content, encoding="utf-8")
    bus_dir_sym.mkdir()
    (bus_dir_sym / "logs").symlink_to(outside_dir)
    _insert_raw_task(
        bus_dir_sym,
        task_id="task_dirsym_01",
        cwd=str(repo),
        log_path=str(bus_dir_sym / "logs" / "task_dirsym_01.log"),
        status="done",
    )
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir_sym))
    st_sym = asyncio.run(mcp_server.get_task_status("task_dirsym_01", include_log_tail=True))
    assert "SENTINEL_SECRET" not in (st_sym.get("log_tail") or "")
    prune_sym = db.prune_tasks(keep_days=1, keep_min=0, dry_run=False, bus_dir=bus_dir_sym)
    assert prune_sym["deleted_logs"] == 0
    assert prune_sym["rejected_logs"] == 1
    assert outside_file.read_text(encoding="utf-8") == sentinel_content


def test_a1_managed_go_env_and_isolation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json
    import threading
    import time
    from agy_bus.worker import (
        AgyBusWorker,
        ManagedEnvError,
        WorkerConfig,
        build_task_env,
        project_cache_id,
    )

    fake_home = tmp_path / "fake_home"
    fake_home.mkdir()
    bus_dir = tmp_path / "bus_a1"
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    for k in ("GOPATH", "GOMODCACHE", "GOCACHE", "GOTMPDIR", "AGY_GOPATH", "AGY_GOMODCACHE", "AGY_GOCACHE", "AGY_GOTMPDIR"):
        monkeypatch.delenv(k, raising=False)

    env_snapshot = dict(os.environ)

    # Two repos with colliding basenames: repo_a has .temp/{gopath,gocache,tmp}, repo_b does not
    repo_a = tmp_path / "ws1" / "same_name"
    repo_a_sub = repo_a / "pkg" / "sub"
    repo_a_sub.mkdir(parents=True)
    (repo_a / ".git").mkdir()
    for d in ("gopath", "gocache", "tmp"):
        (repo_a / ".temp" / d).mkdir(parents=True)

    repo_b = tmp_path / "ws2" / "same_name"
    repo_b.mkdir(parents=True)
    (repo_b / ".git").mkdir()

    # Path with spaces
    repo_space = tmp_path / "ws space" / "my repo"
    repo_space.mkdir(parents=True)
    (repo_space / ".git").mkdir()

    assert project_cache_id(str(repo_a)) != project_cache_id(str(repo_b))
    assert project_cache_id(str(repo_a)) == project_cache_id(db.resolve_project_root(str(repo_a_sub)))

    # Local Makefile printing all 5 managed env vars and creating cache markers (like Go tools do)
    makefile_body = (
        "print-env:\n"
        "\t@echo GOPATH=$$GOPATH\n"
        "\t@echo GOMODCACHE=$$GOMODCACHE\n"
        "\t@echo GOCACHE=$$GOCACHE\n"
        "\t@echo TMPDIR=$$TMPDIR\n"
        "\t@echo GOTMPDIR=$$GOTMPDIR\n"
        "\t@mkdir -p \"$$GOPATH\" \"$$GOMODCACHE\" \"$$GOCACHE\" \"$$GOTMPDIR\"\n"
        "\t@touch \"$$GOPATH/m.txt\" \"$$GOMODCACHE/m.txt\" \"$$GOCACHE/m.txt\" \"$$GOTMPDIR/m.txt\"\n"
    )
    (repo_a / "Makefile").write_text(makefile_body, encoding="utf-8")
    (repo_b / "Makefile").write_text(makefile_body, encoding="utf-8")
    (repo_space / "Makefile").write_text(makefile_body, encoding="utf-8")

    # Fake agy printing the 5 env vars
    fake_agy = tmp_path / "fake_agy_env.py"
    fake_agy.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os\n"
        "data = {k: os.environ.get(k, '') for k in ('GOPATH', 'GOMODCACHE', 'GOCACHE', 'TMPDIR', 'GOTMPDIR')}\n"
        "print(json.dumps({'event': 'result', 'conversation_id': 'c-a1', 'text': json.dumps(data)}), flush=True)\n",
        encoding="utf-8",
    )
    fake_agy.chmod(0o755)

    t_a = db.enqueue_task(prompt="make -C ../.. print-env", cwd=str(repo_a_sub), kind="shell", bus_dir=bus_dir)
    t_b = db.enqueue_task(prompt="make print-env", cwd=str(repo_b), kind="shell", bus_dir=bus_dir)
    t_sp = db.enqueue_task(prompt="make print-env", cwd=str(repo_space), kind="shell", bus_dir=bus_dir)
    t_agy = db.enqueue_task(prompt="check env", cwd=str(repo_b), kind="agy", bus_dir=bus_dir)

    cfg = WorkerConfig(bus_dir=bus_dir, agy_bin=str(fake_agy), poll_interval=0.05, max_workers=2, max_shell_workers=3, notify=False)
    worker = AgyBusWorker(cfg)
    th = threading.Thread(target=worker.run_forever, daemon=True)
    th.start()
    try:
        deadline = time.monotonic() + 15.0
        ids = [t_a["task_id"], t_b["task_id"], t_sp["task_id"], t_agy["task_id"]]
        while time.monotonic() < deadline:
            rows = {tid: db.get_task(tid, bus_dir=bus_dir) for tid in ids}
            if all(r and r["status"] in ("done", "failed") for r in rows.values()):
                break
            time.sleep(0.05)
    finally:
        worker.stop()
        th.join(timeout=5)

    r_a = db.get_task(t_a["task_id"], bus_dir=bus_dir)
    r_b = db.get_task(t_b["task_id"], bus_dir=bus_dir)
    r_sp = db.get_task(t_sp["task_id"], bus_dir=bus_dir)
    r_agy = db.get_task(t_agy["task_id"], bus_dir=bus_dir)
    assert r_a and r_a["status"] == "done", r_a
    assert r_b and r_b["status"] == "done", r_b
    assert r_sp and r_sp["status"] == "done", r_sp
    assert r_agy and r_agy["status"] == "done", r_agy

    # Repo A reused in-project .temp
    assert f"GOPATH={repo_a.resolve() / '.temp' / 'gopath'}" in (r_a["summary"] or "")
    assert f"GOCACHE={repo_a.resolve() / '.temp' / 'gocache'}" in (r_a["summary"] or "")
    assert (repo_a / ".temp" / "gopath" / "m.txt").is_file()

    # Repo B used bus_dir/cache/<project_id> and did NOT pollute repo_b with .temp or go
    cid_b = project_cache_id(str(repo_b))
    expected_b_cache = bus_dir.resolve() / "cache" / cid_b
    assert f"GOPATH={expected_b_cache / 'go' / 'path'}" in (r_b["summary"] or "")
    assert not (repo_b / ".temp").exists()
    assert not (repo_b / "go").exists()

    # Fake agy received exact same env vars as shell for repo_b
    agy_env_out = json.loads(r_agy["summary"])
    assert agy_env_out["GOPATH"] == str(expected_b_cache / "go" / "path")
    assert agy_env_out["GOMODCACHE"] == str(expected_b_cache / "go" / "path" / "pkg" / "mod")
    assert agy_env_out["GOCACHE"] == str(expected_b_cache / "go" / "build")
    assert agy_env_out["GOTMPDIR"] == str(expected_b_cache / "tmp")
    assert agy_env_out["TMPDIR"] == str(expected_b_cache / "tmp")

    # Fake HOME must NEVER have ~/go created
    assert not (fake_home / "go").exists()

    # Parent os.environ must be unchanged
    assert dict(os.environ) == env_snapshot

    # Explicit config overrides default paths
    explicit_gp = tmp_path / "custom_gp"
    explicit_gc = tmp_path / "custom_gc"
    explicit_tmp = tmp_path / "custom_tmp"
    cfg_explicit = WorkerConfig(
        bus_dir=bus_dir,
        gopath=str(explicit_gp),
        gocache=str(explicit_gc),
        tmpdir=str(explicit_tmp),
        notify=False,
    )
    env_exp, _notices = build_task_env(str(repo_b), cfg_explicit)
    assert env_exp["GOPATH"] == str(explicit_gp)
    assert env_exp["GOCACHE"] == str(explicit_gc)
    assert env_exp["GOTMPDIR"] == str(explicit_tmp)

    # Outward symlink inside .temp/gopath must fail closed with ManagedEnvError
    outside_target = tmp_path / "outside_dir"
    outside_target.mkdir()
    repo_sym = tmp_path / "repo_sym"
    (repo_sym / ".git").mkdir(parents=True)
    (repo_sym / ".temp").mkdir()
    (repo_sym / ".temp" / "gopath").symlink_to(outside_target)
    with pytest.raises(ManagedEnvError, match="symlink"):
        build_task_env(str(repo_sym), cfg)

    # Unwritable cache path must fail closed with ManagedEnvError
    ro_parent = tmp_path / "ro_parent"
    ro_parent.mkdir()
    ro_parent.chmod(0o555)
    try:
        cfg_ro = WorkerConfig(bus_dir=bus_dir, gopath=str(ro_parent / "sub_gp"), notify=False)
        with pytest.raises(ManagedEnvError):
            build_task_env(str(repo_b), cfg_ro)
    finally:
        ro_parent.chmod(0o755)


def test_a2_readonly_downgrade_project_mutex_and_mcp_annotations(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    import json
    import sys
    import threading
    import time
    from agy_bus.worker import AgyBusWorker, WorkerConfig

    bus_dir = tmp_path / "bus_a2"
    repo_a = tmp_path / "repo_a"
    repo_a_sub = repo_a / "sub"
    repo_a_sub.mkdir(parents=True)
    (repo_a / ".git").mkdir()
    repo_b = tmp_path / "repo_b"
    repo_b.mkdir()
    (repo_b / ".git").mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    # 1. Dangerous / unverified commands must be downgraded when read_only=True
    unverified_cmds = [
        "make test",
        "cargo test",
        "git fetch origin",
        "sort -o out.txt file.txt",
        "env FOO=1 id",
        "rg --pre sh pattern",
        "fd -x rm",
        "git -c core.sshCommand=evil status",
        "git status\necho second",
        "/tmp/wait_pr_ci.sh 123",
    ]
    for cmd in unverified_cmds:
        ok, reason = db.classify_readonly_shell_command(cmd)
        assert ok is False, f"Expected non-readonly: {cmd}"
        assert reason

    # Custom AGY_BUS_INSTALL_DIR allows its own wait_pr_ci.sh, rejects /tmp/wait_pr_ci.sh
    custom_install = tmp_path / "custom_install"
    (custom_install / "scripts").mkdir(parents=True)
    custom_script = custom_install / "scripts" / "wait_pr_ci.sh"
    custom_script.write_text("#!/bin/bash\nexit 0\n", encoding="utf-8")
    monkeypatch.setenv("AGY_BUS_INSTALL_DIR", str(custom_install))
    assert db.is_readonly_shell_command(f"{custom_script} 123") is True
    assert db.is_readonly_shell_command("/tmp/wait_pr_ci.sh 123") is False

    # 2. run_host_command(read_only=True) downgrades on wait_seconds=0 AND preserves hint
    res_async = asyncio.run(
        mcp_server.run_host_command(command="make test", cwd=str(repo_a), read_only=True, wait_seconds=0)
    )
    row_async = db.get_task(res_async["task_id"], bus_dir=bus_dir)
    assert row_async is not None and row_async["mode"] == "accept-edits"
    assert res_async["read_only_downgraded"] is True
    assert res_async.get("read_only_reason")
    assert "read_only_downgraded" not in res_async.get("hint", "")
    db.cancel_task(res_async["task_id"], bus_dir=bus_dir)

    # 3. Legacy pending mode='plan' shell row is downgraded on claim; agy mode='plan' is preserved
    legacy_shell = db.enqueue_task(prompt="touch x", cwd=str(repo_a), mode="plan", kind="shell", bus_dir=bus_dir)
    claimed_shell = db.claim_next_task(bus_dir=bus_dir, allowed_kinds=("shell",))
    assert claimed_shell is not None and claimed_shell["id"] == legacy_shell["task_id"]
    assert claimed_shell["mode"] == "accept-edits"
    db.complete_task(claimed_shell["id"], "done", 0, "ok", bus_dir=bus_dir)

    agy_plan = db.enqueue_task(prompt="plan review", cwd=str(repo_a), mode="plan", kind="agy", bus_dir=bus_dir)
    claimed_agy = db.claim_next_task(bus_dir=bus_dir, allowed_kinds=("agy",))
    assert claimed_agy is not None and claimed_agy["id"] == agy_plan["task_id"]
    assert claimed_agy["mode"] == "plan"
    db.complete_task(claimed_agy["id"], "done", 0, "ok", bus_dir=bus_dir)

    # 4. Real Worker: same-repo root + subdir serialize; cross-repo overlaps; wait_seconds>0 downgrade surfaced
    trace_file = tmp_path / "a2_trace.jsonl"
    helper = tmp_path / "a2_trace_cmd.py"
    helper.write_text(
        "import json, sys, time\n"
        "tag, trace_p, wait_sec = sys.argv[1], sys.argv[2], float(sys.argv[3])\n"
        "s = time.time()\n"
        "time.sleep(wait_sec)\n"
        "e = time.time()\n"
        "with open(trace_p, 'a', encoding='utf-8') as fh:\n"
        "    fh.write(json.dumps({'tag': tag, 'start': s, 'end': e}) + '\\n')\n",
        encoding="utf-8",
    )

    worker = AgyBusWorker(WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, max_shell_workers=3, notify=False))
    th = threading.Thread(target=worker.run_forever, daemon=True)
    th.start()
    try:
        res_sync = asyncio.run(
            mcp_server.run_host_command(command="env FOO=1 echo hi", cwd=str(repo_a), read_only=True, wait_seconds=5)
        )
        assert res_sync["status"] == "done"
        assert res_sync["mode"] == "accept-edits"
        assert res_sync["read_only_downgraded"] is True
        assert res_sync.get("read_only_reason")

        t1 = db.enqueue_task(prompt=f"{sys.executable} {helper} root {trace_file} 0.4", cwd=str(repo_a), kind="shell", bus_dir=bus_dir)
        t2 = db.enqueue_task(prompt=f"{sys.executable} {helper} sub {trace_file} 0.4", cwd=str(repo_a_sub), kind="shell", bus_dir=bus_dir)
        t3 = db.enqueue_task(prompt=f"{sys.executable} {helper} other {trace_file} 0.4", cwd=str(repo_b), kind="shell", bus_dir=bus_dir)
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            rows = [db.get_task(tid, bus_dir=bus_dir) for tid in (t1["task_id"], t2["task_id"], t3["task_id"])]
            if all(r and r["status"] == "done" for r in rows):
                break
            time.sleep(0.05)
    finally:
        worker.stop()
        th.join(timeout=5)

    recs = {json.loads(l)["tag"]: json.loads(l) for l in trace_file.read_text(encoding="utf-8").splitlines() if l.strip()}
    assert set(recs.keys()) == {"root", "sub", "other"}
    assert recs["sub"]["start"] >= recs["root"]["end"] - 0.02
    assert min(recs["root"]["end"], recs["other"]["end"]) > max(recs["root"]["start"], recs["other"]["start"])

    # 5. MCP stdio tools/list annotations check
    env = os.environ.copy()
    env["AGY_BUS_DIR"] = str(bus_dir)
    proc = subprocess.Popen(
        [sys.executable, "-m", "agy_bus.mcp_server"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    assert proc.stdin and proc.stdout
    try:
        proc.stdin.write(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}},
        }) + "\n")
        proc.stdin.flush()
        proc.stdout.readline()
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n")
        proc.stdin.flush()
        tools = json.loads(proc.stdout.readline())["result"]["tools"]
        by_name = {t["name"]: t for t in tools}
        for name in ("enqueue_task", "run_host_command"):
            ann = by_name[name].get("annotations") or {}
            assert ann.get("destructiveHint") is True, f"{name} annotations={ann}"
            assert ann.get("openWorldHint") is True, f"{name} annotations={ann}"
    finally:
        proc.stdin.close()
        proc.terminate()
        proc.wait(timeout=5)


def test_a3_single_worker_lock_conditional_complete_and_cli_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys
    import time

    bus_dir = tmp_path / "bus_a3"
    bus_dir_2 = tmp_path / "bus_a3_second"
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".git").mkdir()
    db.init_db(bus_dir)
    db.init_db(bus_dir_2)

    gate = tmp_path / "release_gate"
    wait_script = tmp_path / "wait_gate.py"
    wait_script.write_text(
        "import sys, time\n"
        "from pathlib import Path\n"
        "p = Path(sys.argv[1])\n"
        "deadline = time.monotonic() + 10.0\n"
        "while not p.exists() and time.monotonic() < deadline:\n"
        "    time.sleep(0.05)\n"
        "print('gate-released', flush=True)\n",
        encoding="utf-8",
    )
    t1 = db.enqueue_task(prompt=f"{sys.executable} {wait_script} {gate}", cwd=str(repo), kind="shell", bus_dir=bus_dir)
    t2 = db.enqueue_task(prompt="echo after-gate", cwd=str(repo), kind="shell", bus_dir=bus_dir)

    env1 = os.environ.copy()
    env1["AGY_BUS_DIR"] = str(bus_dir)
    env1["AGY_POLL_INTERVAL"] = "0.05"
    env1["AGY_NOTIFY"] = "0"

    w1 = subprocess.Popen(
        [sys.executable, "-m", "agy_bus.worker"],
        env=env1,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            row = db.get_task(t1["task_id"], bus_dir=bus_dir)
            if row and row["status"] == "running":
                break
            time.sleep(0.05)
        assert db.get_task(t1["task_id"], bus_dir=bus_dir)["status"] == "running"
        caps_before = db.read_capabilities(bus_dir)
        assert caps_before is not None and caps_before["worker_pid"] == w1.pid

        # Second worker on SAME bus_dir must fail fast with exit code 2
        w2 = subprocess.run(
            [sys.executable, "-m", "agy_bus.worker"],
            env=env1,
            capture_output=True,
            text=True,
            timeout=5,
        )
        assert w2.returncode == 2
        assert "already holds lock" in (w2.stderr + w2.stdout).lower()

        # First worker's running task and capabilities PID remain untouched
        assert db.get_task(t1["task_id"], bus_dir=bus_dir)["status"] == "running"
        assert db.read_capabilities(bus_dir)["worker_pid"] == w1.pid

        # Another worker on a DIFFERENT bus_dir can run concurrently
        env2 = env1.copy()
        env2["AGY_BUS_DIR"] = str(bus_dir_2)
        w_other = subprocess.Popen(
            [sys.executable, "-m", "agy_bus.worker"],
            env=env2,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            deadline2 = time.monotonic() + 5.0
            while time.monotonic() < deadline2:
                if db.read_capabilities(bus_dir_2) is not None:
                    break
                time.sleep(0.05)
            assert w_other.poll() is None
            assert db.read_capabilities(bus_dir_2)["worker_pid"] == w_other.pid
        finally:
            w_other.terminate()
            w_other.wait(timeout=5)

        # Release gate -> both t1 and t2 finish cleanly
        gate.write_text("go", encoding="utf-8")
        deadline3 = time.monotonic() + 10.0
        while time.monotonic() < deadline3:
            r1 = db.get_task(t1["task_id"], bus_dir=bus_dir)
            r2 = db.get_task(t2["task_id"], bus_dir=bus_dir)
            if r1 and r2 and r1["status"] == "done" and r2["status"] == "done":
                break
            time.sleep(0.05)
        assert db.get_task(t1["task_id"], bus_dir=bus_dir)["status"] == "done"
        assert db.get_task(t2["task_id"], bus_dir=bus_dir)["status"] == "done"
    finally:
        if not gate.exists():
            gate.write_text("go", encoding="utf-8")
        w1.terminate()
        w1.wait(timeout=5)

    # After w1 exits, a new worker can acquire lock on bus_dir cleanly
    w3 = subprocess.Popen(
        [sys.executable, "-m", "agy_bus.worker"],
        env=env1,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline4 = time.monotonic() + 5.0
        while time.monotonic() < deadline4:
            caps3 = db.read_capabilities(bus_dir)
            if caps3 and caps3["worker_pid"] == w3.pid:
                break
            time.sleep(0.05)
        assert db.read_capabilities(bus_dir)["worker_pid"] == w3.pid
    finally:
        w3.terminate()
        w3.wait(timeout=5)

    # Conditional complete_task must NOT overwrite an already-recovered row
    t_stale = db.enqueue_task(prompt="echo stale", cwd=str(repo), kind="shell", bus_dir=bus_dir)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == t_stale["task_id"]
    assert db.recover_stale_tasks(bus_dir=bus_dir) == 1
    assert db.complete_task(t_stale["task_id"], "done", 0, "late overwrite", bus_dir=bus_dir) is False
    after = db.get_task(t_stale["task_id"], bus_dir=bus_dir)
    assert after is not None and after["status"] == "failed"
    assert "restarted" in (after["summary"] or "").lower()

    # CLI _cmd_restart and _cmd_update active-task guard + launchctl unload failure check
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setattr(cli.sys, "platform", "darwin")
    fake_home_cli = tmp_path / "fake_home_cli"
    fake_plist = fake_home_cli / "Library" / "LaunchAgents" / "com.local.agy-bus.worker.plist"
    fake_plist.parent.mkdir(parents=True, exist_ok=True)
    fake_plist.write_text("<plist/>", encoding="utf-8")
    monkeypatch.setenv("HOME", str(fake_home_cli))

    calls: list[list[str]] = []

    def _mock_run(cmd, **kwargs):  # type: ignore[no-untyped-def]
        calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(cli.subprocess, "run", _mock_run)

    # When a running task exists, restart & update must refuse before calling launchctl/git
    t_busy = db.enqueue_task(prompt="echo busy", cwd=str(repo), kind="shell", bus_dir=bus_dir)
    db.claim_next_task(bus_dir=bus_dir)
    assert cli._cmd_restart() == 1
    assert cli._cmd_update(no_restart=False) == 1
    assert calls == []
    db.complete_task(t_busy["task_id"], "done", 0, "ok", bus_dir=bus_dir)

    # When idle and launchctl unload fails, restart must return non-zero
    def _mock_run_unload_fail(cmd, **kwargs):  # type: ignore[no-untyped-def]
        calls.append(list(cmd))
        rc = 5 if "unload" in cmd else 0
        return subprocess.CompletedProcess(cmd, rc, "", "unload error")

    monkeypatch.setattr(cli.subprocess, "run", _mock_run_unload_fail)
    assert cli._cmd_restart() == 5
    assert any("unload" in c for c in calls)

    # When idle and launchctl succeeds, restart returns 0
    calls.clear()
    monkeypatch.setattr(cli.subprocess, "run", _mock_run)
    assert cli._cmd_restart() == 0
    assert any("unload" in c for c in calls) and any("load" in c for c in calls)


def test_a4_bounded_shell_memory_streaming_and_truncation_wording(tmp_path: Path) -> None:
    import json
    import sys
    from agy_bus.worker import (
        AgyBusWorker,
        BoundedStreamBuffer,
        WorkerConfig,
        format_shell_summary,
    )

    # 1. Deterministic BoundedStreamBuffer: 64 KiB cap, head+tail preserved, split UTF-8 Chinese intact
    buf = BoundedStreamBuffer(head_bytes=8192, tail_bytes=57344)
    head_marker = "HEAD_中文标记_001\n".encode("utf-8")
    tail_marker = "TAIL_中文结尾_999\n".encode("utf-8")
    buf.append(head_marker)
    cn_bytes = ("中间测试数据中文字符" * 5000).encode("utf-8")
    for i in range(0, len(cn_bytes), 73):
        buf.append(cn_bytes[i : i + 73])
    buf.append(tail_marker)

    assert buf.peak_retained_bytes <= 65536
    assert buf.truncated is True
    rendered = buf.render_text()
    assert "HEAD_中文标记_001" in rendered
    assert "TAIL_中文结尾_999" in rendered
    assert "stream buffer omitted" in rendered
    assert "\ufffd" not in rendered

    # 2. Summary wording when disk log is truncated must NOT promise full output in log_path
    s_trunc = format_shell_summary("Command exited with code 1.", "X" * 5000, max_chars=250, log_truncated=True)
    assert "see log_path for full output" not in s_trunc
    assert "truncated" in s_trunc

    # 3. Real Worker shell execution: no-newline long line, task_log_max_bytes=0 (no deadlock), non-zero exit
    bus_dir = tmp_path / "bus_a4"
    repo = tmp_path / "repo"
    repo.mkdir()
    db.init_db(bus_dir)

    gen_script = tmp_path / "gen_output.py"
    gen_script.write_text(
        "import sys\n"
        "total_bytes = int(sys.argv[1])\n"
        "exit_code = int(sys.argv[2])\n"
        "no_newline = sys.argv[3] == '1'\n"
        "chunk = ('A' * 16384) if no_newline else (('中文测试行' * 200 + '\\n') * 10)\n"
        "chunk_b = chunk.encode('utf-8')\n"
        "written = 0\n"
        "sys.stdout.buffer.write(b'START_MARKER\\n')\n"
        "while written < total_bytes:\n"
        "    sys.stdout.buffer.write(chunk_b)\n"
        "    if not no_newline and written % (len(chunk_b) * 8) == 0:\n"
        "        sys.stderr.buffer.write(b'ERR_LINE\\n')\n"
        "    written += len(chunk_b)\n"
        "sys.stdout.buffer.write(b'\\nEND_MARKER_42\\n')\n"
        "sys.stdout.buffer.flush()\n"
        "sys.stderr.buffer.flush()\n"
        "sys.exit(exit_code)\n",
        encoding="utf-8",
    )

    # Case A: 1 MiB no-newline + task_log_max_bytes=0 (must drain cleanly, no deadlock)
    t_zero = db.enqueue_task(
        prompt=f"{sys.executable} {gen_script} {1024 * 1024} 0 1",
        cwd=str(repo),
        kind="shell",
        bus_dir=bus_dir,
    )
    w_zero = AgyBusWorker(WorkerConfig(bus_dir=bus_dir, task_log_max_bytes=0, notify=False))
    claimed_z = db.claim_next_task(bus_dir=bus_dir)
    assert claimed_z is not None and claimed_z["id"] == t_zero["task_id"]
    w_zero.execute_task(claimed_z)
    r_z = db.get_task(t_zero["task_id"], bus_dir=bus_dir)
    assert r_z is not None and r_z["status"] == "done"
    assert "END_MARKER_42" in (r_z["summary"] or "")
    # task_log_max_bytes=0 disables disk truncation while still draining continuously
    assert Path(r_z["log_path"]).stat().st_size >= 1024 * 1024

    # Case B: isolated subprocess tracemalloc peak comparison: 1 MiB vs 64 MiB
    probe = tmp_path / "mem_probe.py"
    probe.write_text(
        "import json, sys, tracemalloc\n"
        "from pathlib import Path\n"
        "from agy_bus import db\n"
        "from agy_bus.worker import AgyBusWorker, WorkerConfig\n"
        "bus_dir = Path(sys.argv[1])\n"
        "repo = Path(sys.argv[2])\n"
        "gen = sys.argv[3]\n"
        "size = int(sys.argv[4])\n"
        "db.init_db(bus_dir)\n"
        "t = db.enqueue_task(prompt=f'{sys.executable} {gen} {size} 7 0', cwd=str(repo), kind='shell', bus_dir=bus_dir)\n"
        "w = AgyBusWorker(WorkerConfig(bus_dir=bus_dir, task_log_max_bytes=4096, notify=False))\n"
        "claimed = db.claim_next_task(bus_dir=bus_dir)\n"
        "tracemalloc.start()\n"
        "w.execute_task(claimed)\n"
        "cur, peak = tracemalloc.get_traced_memory()\n"
        "tracemalloc.stop()\n"
        "row = db.get_task(t['task_id'], bus_dir=bus_dir)\n"
        "print(json.dumps({'peak': peak, 'status': row['status'], 'exit_code': row['exit_code'], 'summary': row['summary']}))\n",
        encoding="utf-8",
    )

    p1 = subprocess.run(
        [sys.executable, str(probe), str(tmp_path / "bus_1m"), str(repo), str(gen_script), str(1 * 1024 * 1024)],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    p64 = subprocess.run(
        [sys.executable, str(probe), str(tmp_path / "bus_64m"), str(repo), str(gen_script), str(64 * 1024 * 1024)],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    d1 = json.loads(p1.stdout)
    d64 = json.loads(p64.stdout)
    assert d1["status"] == "failed" and d1["exit_code"] == 7
    assert d64["status"] == "failed" and d64["exit_code"] == 7
    assert "END_MARKER_42" in d64["summary"]
    assert "see log_path for full output" not in d64["summary"]
    assert d64["peak"] < 8 * 1024 * 1024, f"64 MiB peak={d64['peak']} (1 MiB peak={d1['peak']})"


def test_p2_uniq_readonly_classification() -> None:
    # Safe read-only forms (stdin or single input file)
    for cmd in (
        "cat file.txt | uniq",
        "uniq -c file.txt",
        "uniq -f 1 file.txt",
        "uniq -s 2 -w 4 file.txt",
        "uniq --skip-fields=1 file.txt",
        "uniq -- file.txt",
    ):
        ok, reason = db.classify_readonly_shell_command(cmd)
        assert ok is True, f"Expected readonly for {cmd!r}, got reason={reason!r}"

    # Mutating forms (output file operand present) must NOT be treated as read-only
    for cmd in (
        "uniq in.txt out.txt",
        "uniq -c in.txt out.txt",
        "uniq -f 1 in.txt out.txt",
        "uniq -s 2 -w 4 in.txt out.txt",
        "uniq --skip-fields=1 in.txt out.txt",
        "uniq -- in.txt out.txt",
        "uniq -f",
    ):
        ok, reason = db.classify_readonly_shell_command(cmd)
        assert ok is False, f"Expected non-readonly for {cmd!r}"
        assert reason


def test_p2_bounded_buffer_utf8_exact_and_split_head_boundary() -> None:
    from agy_bus.worker import BoundedStreamBuffer

    # "中"=3 bytes, "文"=3 bytes, "字"=3 bytes
    payload = "中文字".encode("utf-8") + b"X" * 100 + "结尾".encode("utf-8")

    # Exact boundary right after "中文" (6 bytes) must preserve both characters
    buf_exact = BoundedStreamBuffer(head_bytes=6, tail_bytes=32)
    buf_exact.append(payload)
    rendered_exact = buf_exact.render_text()
    assert rendered_exact.startswith("中文\n")
    assert "结尾" in rendered_exact
    assert "\ufffd" not in rendered_exact

    # Split 1 byte into "文" (4 bytes) or 2 bytes into "文" (5 bytes) must trim cleanly to "中"
    for head_len in (4, 5):
        buf_split = BoundedStreamBuffer(head_bytes=head_len, tail_bytes=32)
        buf_split.append(payload)
        rendered_split = buf_split.render_text()
        assert rendered_split.startswith("中\n")
        assert "结尾" in rendered_split
        assert "\ufffd" not in rendered_split

    # Split 1 byte into "字" (7 bytes) must preserve "中文"
    buf_split7 = BoundedStreamBuffer(head_bytes=7, tail_bytes=32)
    buf_split7.append(payload)
    rendered_split7 = buf_split7.render_text()
    assert rendered_split7.startswith("中文\n")
    assert "结尾" in rendered_split7
    assert "\ufffd" not in rendered_split7


def test_p2_cli_restart_reads_launchagent_plist_bus_dir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import plistlib

    cli_bus = tmp_path / "cli_idle_bus"
    plist_bus = tmp_path / "plist_busy_bus"
    repo = tmp_path / "repo"
    repo.mkdir()
    db.init_db(cli_bus)
    db.init_db(plist_bus)

    # Put a running task ONLY in the LaunchAgent's configured bus_dir
    t = db.enqueue_task(prompt="echo busy", cwd=str(repo), kind="shell", bus_dir=plist_bus)
    claimed = db.claim_next_task(bus_dir=plist_bus)
    assert claimed is not None and claimed["id"] == t["task_id"]

    fake_home = tmp_path / "home_plist"
    plist_path = fake_home / "Library" / "LaunchAgents" / "com.local.agy-bus.worker.plist"
    plist_path.parent.mkdir(parents=True, exist_ok=True)
    plist_data = {
        "Label": "com.local.agy-bus.worker",
        "EnvironmentVariables": {"AGY_BUS_DIR": str(plist_bus)},
    }
    plist_path.write_bytes(plistlib.dumps(plist_data))

    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("AGY_BUS_DIR", str(cli_bus))
    monkeypatch.setattr(cli.sys, "platform", "darwin")

    calls: list[list[str]] = []

    def _mock_run(cmd, **kwargs):  # type: ignore[no-untyped-def]
        calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(cli.subprocess, "run", _mock_run)

    # Even though CLI's AGY_BUS_DIR is idle, restart must inspect plist_bus and refuse
    assert cli._cmd_restart() == 1
    assert calls == []

    # Once plist_bus task finishes, restart succeeds
    db.complete_task(t["task_id"], "done", 0, "ok", bus_dir=plist_bus)
    assert cli._cmd_restart() == 0
    assert any("unload" in c for c in calls) and any("load" in c for c in calls)
