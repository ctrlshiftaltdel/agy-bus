"""Phase 2 unit & integration tests for macOS project write isolation (B2 + PR #1 review fixes)."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from agy_bus import cli, db, isolation, mcp_server, worker


def _make_git_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    (path / ".git").mkdir(exist_ok=True)
    return path


def test_b2_policy_resolution_and_root_authorization(tmp_path: Path) -> None:
    allowed_root = _make_git_repo(tmp_path / "allowed")
    sub_dir = allowed_root / "sub"
    sub_dir.mkdir()
    prefix_collision = _make_git_repo(tmp_path / "allowed-evil")
    outside = _make_git_repo(tmp_path / "outside")
    symlink_escape = allowed_root / "escape_link"
    symlink_escape.symlink_to(outside)

    cfg = isolation.IsolationConfig(
        default_policy="workspace",
        max_policy="host",
        allow_host_policy=True,
        allowed_project_roots=(str(allowed_root),),
        host_allowed_roots=(str(allowed_root),),
    )

    assert isolation.resolve_effective_policy(None, allowed_root, cfg) == "workspace"
    assert isolation.resolve_effective_policy("", sub_dir, cfg) == "workspace"
    assert isolation.resolve_effective_policy("readonly", allowed_root, cfg) == "readonly"
    assert isolation.resolve_effective_policy("host", allowed_root, cfg) == "host"

    with pytest.raises(isolation.IsolationError, match="outside Worker authorized roots"):
        isolation.resolve_effective_policy("workspace", prefix_collision, cfg)

    with pytest.raises(isolation.IsolationError, match="outside Worker authorized roots"):
        isolation.resolve_effective_policy("workspace", outside, cfg)

    with pytest.raises(isolation.IsolationError, match="outside Worker authorized roots"):
        isolation.resolve_effective_policy("workspace", symlink_escape, cfg)

    with pytest.raises(isolation.IsolationError, match="Unsupported write_policy"):
        isolation.resolve_effective_policy("superadmin", allowed_root, cfg)


def test_b2_host_policy_authorization_and_fail_closed(tmp_path: Path) -> None:
    repo_a = _make_git_repo(tmp_path / "repo-a")
    repo_b = _make_git_repo(tmp_path / "repo-b")

    cfg_no_host = isolation.IsolationConfig(
        default_policy="workspace",
        allow_host_policy=False,
        allowed_project_roots=(str(repo_a),),
    )
    with pytest.raises(isolation.IsolationError, match="Host write policy is disabled|exceeds Worker max_policy"):
        isolation.resolve_effective_policy("host", repo_a, cfg_no_host)

    cfg_scoped_host = isolation.IsolationConfig(
        default_policy="workspace",
        max_policy="host",
        allow_host_policy=True,
        allowed_project_roots=(str(repo_a), str(repo_b)),
        host_allowed_roots=(str(repo_a),),
    )
    assert isolation.resolve_effective_policy("host", repo_a, cfg_scoped_host) == "host"
    with pytest.raises(isolation.IsolationError, match="not authorized for host write policy"):
        isolation.resolve_effective_policy("host", repo_b, cfg_scoped_host)


def test_p0_3_restricted_requires_allowed_roots_rejects_broad_roots_and_blocks_escalation(tmp_path: Path) -> None:
    repo = _make_git_repo(tmp_path / "repo")

    # 1. Empty allowed_project_roots must fail closed for restricted policies
    cfg_no_roots = isolation.IsolationConfig(
        default_policy="workspace",
        allow_host_policy=False,
        allowed_project_roots=(),
    )
    with pytest.raises(isolation.IsolationError, match="AGY_ALLOWED_PROJECT_ROOTS"):
        isolation.resolve_effective_policy("workspace", repo, cfg_no_roots)
    with pytest.raises(isolation.IsolationError, match="AGY_ALLOWED_PROJECT_ROOTS"):
        isolation.resolve_effective_policy("readonly", repo, cfg_no_roots)

    # 2. Overly broad roots (/, HOME, /tmp) must be rejected
    for broad in ("/", os.path.expanduser("~"), "/tmp"):
        assert isolation.is_overly_broad_root(broad) is True
        cfg_broad = isolation.IsolationConfig(
            default_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(broad,),
        )
        with pytest.raises(isolation.IsolationError, match="overly broad"):
            isolation.validate_config(cfg_broad)
        with pytest.raises(isolation.IsolationError, match="overly broad"):
            isolation.resolve_effective_policy("workspace", repo, cfg_broad)

    # 3. Default readonly (with max_policy unset -> effective max = readonly) blocks escalation to workspace
    cfg_ro = isolation.IsolationConfig(
        default_policy="readonly",
        allow_host_policy=False,
        allowed_project_roots=(str(repo),),
    )
    assert cfg_ro.effective_max_policy() == "readonly"
    assert isolation.resolve_effective_policy(None, repo, cfg_ro) == "readonly"
    with pytest.raises(isolation.IsolationError, match="exceeds Worker max_policy"):
        isolation.resolve_effective_policy("workspace", repo, cfg_ro)

    # 4. cwd outside project_root (even if project_root itself is allowed) is rejected
    outside_cwd = tmp_path / "outside_cwd"
    outside_cwd.mkdir()
    cfg_ws = isolation.IsolationConfig(
        default_policy="workspace",
        allow_host_policy=False,
        allowed_project_roots=(str(repo),),
    )
    with pytest.raises(isolation.IsolationError, match="outside"):
        isolation.resolve_effective_policy("workspace", repo, cfg_ws, cwd=outside_cwd)


def test_p0_2_strict_env_config_fail_closed_startup_and_execution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_p0_2"
    repo = _make_git_repo(tmp_path / "repo")
    marker = repo / "should_not_run.txt"

    # Unset env -> valid default host
    for k in (
        "AGY_DEFAULT_WRITE_POLICY",
        "AGY_MAX_WRITE_POLICY",
        "AGY_ALLOW_HOST_POLICY",
        "AGY_ALLOWED_PROJECT_ROOTS",
        "AGY_HOST_ALLOWED_ROOTS",
    ):
        monkeypatch.delenv(k, raising=False)
    cfg_default = isolation.IsolationConfig.from_env()
    assert cfg_default.config_error is None
    assert cfg_default.default_policy == "host"
    assert cfg_default.allow_host_policy is True

    bad_env_cases = [
        {"AGY_DEFAULT_WRITE_POLICY": "workspce"},
        {"AGY_DEFAULT_WRITE_POLICY": "   "},
        {"AGY_MAX_WRITE_POLICY": "invalid"},
        {"AGY_ALLOW_HOST_POLICY": "maybe"},
        {"AGY_ALLOW_HOST_POLICY": "   "},
        {"AGY_DEFAULT_WRITE_POLICY": "workspace", "AGY_MAX_WRITE_POLICY": "readonly", "AGY_ALLOWED_PROJECT_ROOTS": str(repo)},
        {"AGY_DEFAULT_WRITE_POLICY": "host", "AGY_ALLOW_HOST_POLICY": "0"},
    ]

    for env_overrides in bad_env_cases:
        for k in (
            "AGY_DEFAULT_WRITE_POLICY",
            "AGY_MAX_WRITE_POLICY",
            "AGY_ALLOW_HOST_POLICY",
            "AGY_ALLOWED_PROJECT_ROOTS",
            "AGY_HOST_ALLOWED_ROOTS",
        ):
            monkeypatch.delenv(k, raising=False)
        for k, v in env_overrides.items():
            monkeypatch.setenv(k, v)

        cfg = isolation.IsolationConfig.from_env()
        assert cfg.config_error, f"Expected config_error for {env_overrides}"

        # Startup validation must fail closed (raise IsolationError)
        w = worker.AgyBusWorker(worker.WorkerConfig(bus_dir=bus_dir, notify=False, isolation=cfg))
        with pytest.raises(isolation.IsolationError):
            w.run_forever()

        # Execution must fail closed without running subprocess
        db.init_db(bus_dir)
        t = db.enqueue_task(prompt=f"echo BAD > {marker}", cwd=str(repo), kind="shell", bus_dir=bus_dir)
        claimed = db.claim_next_task(bus_dir=bus_dir)
        assert claimed is not None and claimed["id"] == t["task_id"]
        w.execute_task(claimed)
        row = db.get_task(t["task_id"], bus_dir=bus_dir)
        assert row is not None and row["status"] == "failed" and row["exit_code"] == -5
        assert not marker.exists()

    # Worker CLI entry point must exit with code 2 on invalid isolation config
    env_cli = os.environ.copy()
    env_cli["AGY_BUS_DIR"] = str(tmp_path / "bus_cli_bad")
    env_cli["AGY_DEFAULT_WRITE_POLICY"] = "typo_policy"
    proc = subprocess.run(
        [sys.executable, "-m", "agy_bus.worker"],
        env=env_cli,
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert proc.returncode == 2
    assert "typo_policy" in (proc.stderr + proc.stdout)


def test_p0_1_task_tmp_safety_invalid_id_preexisting_dir_and_symlink(tmp_path: Path) -> None:
    repo = _make_git_repo(tmp_path / "repo")
    sentinel_outside = tmp_path / "sentinel_outside.txt"
    sentinel_outside.write_text("KEEP_ME", encoding="utf-8")

    # 1. Invalid task_id in DB -> execute_task refuses before opening log or creating task_tmp
    bus_bad_id = tmp_path / "bus_bad_id"
    db.init_db(bus_bad_id)
    conn = db.connect_db(bus_bad_id)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            INSERT INTO tasks (id, kind, prompt, cwd, mode, use_sandbox, status, log_path, created_at, updated_at)
            VALUES ('../sentinel_outside', 'shell', 'echo hi', ?, 'accept-edits', 0, 'running', ?, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
            """,
            (str(repo), str(sentinel_outside)),
        )
        conn.execute("COMMIT;")
    finally:
        conn.close()

    w_bad = worker.AgyBusWorker(worker.WorkerConfig(bus_dir=bus_bad_id, notify=False))
    bad_row = db.get_task("../sentinel_outside", bus_dir=bus_bad_id)
    assert bad_row is not None
    w_bad.execute_task(bad_row)
    after_bad = db.get_task("../sentinel_outside", bus_dir=bus_bad_id)
    assert after_bad is not None and after_bad["status"] == "failed" and after_bad["exit_code"] == -5
    assert sentinel_outside.read_text(encoding="utf-8") == "KEEP_ME"
    assert not (bus_bad_id / "task_tmp").exists()

    # 2. Pre-existing task_tmp/<task_id> with sentinel file -> fails closed and does NOT delete existing dir
    bus_pre = tmp_path / "bus_pre"
    db.init_db(bus_pre)
    t_pre = db.enqueue_task(prompt="echo hi", cwd=str(repo), kind="shell", bus_dir=bus_pre)
    claimed_pre = db.claim_next_task(bus_dir=bus_pre)
    assert claimed_pre is not None

    pre_dir = bus_pre / "task_tmp" / t_pre["task_id"]
    pre_dir.mkdir(parents=True)
    pre_sentinel = pre_dir / "keep.txt"
    pre_sentinel.write_text("DO_NOT_DELETE", encoding="utf-8")

    fake_sb = tmp_path / "fake_sb_ok"
    fake_sb.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_sb.chmod(0o755)
    cfg_pre = worker.WorkerConfig(
        bus_dir=bus_pre,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
            sandbox_exec_bin=str(fake_sb),
        ),
    )
    # On macOS/simulated darwin, backend readiness passes and create_private_task_tmp rejects pre-existing dir
    w_pre = worker.AgyBusWorker(cfg_pre)
    w_pre.execute_task(claimed_pre)
    res_pre = db.get_task(t_pre["task_id"], bus_dir=bus_pre)
    assert res_pre is not None and res_pre["status"] == "failed" and res_pre["exit_code"] == -5
    assert pre_sentinel.is_file() and pre_sentinel.read_text(encoding="utf-8") == "DO_NOT_DELETE"

    # 3. Symlinked task_tmp parent -> fails closed and never touches target dir
    bus_sym = tmp_path / "bus_sym"
    db.init_db(bus_sym)
    outside_target = tmp_path / "outside_tmp_target"
    outside_target.mkdir()
    outside_keep = outside_target / "important.txt"
    outside_keep.write_text("SAFE", encoding="utf-8")
    (bus_sym / "task_tmp").symlink_to(outside_target)

    t_sym = db.enqueue_task(prompt="echo hi", cwd=str(repo), kind="shell", bus_dir=bus_sym)
    claimed_sym = db.claim_next_task(bus_dir=bus_sym)
    assert claimed_sym is not None
    w_sym = worker.AgyBusWorker(
        worker.WorkerConfig(
            bus_dir=bus_sym,
            notify=False,
            isolation=isolation.IsolationConfig(
                default_policy="workspace",
                allow_host_policy=False,
                allowed_project_roots=(str(repo),),
                sandbox_exec_bin=str(fake_sb),
            ),
        )
    )
    w_sym.execute_task(claimed_sym)
    res_sym = db.get_task(t_sym["task_id"], bus_dir=bus_sym)
    assert res_sym is not None and res_sym["status"] == "failed" and res_sym["exit_code"] == -5
    assert outside_keep.is_file() and outside_keep.read_text(encoding="utf-8") == "SAFE"


def test_b2_sbpl_profile_control_area_protection_even_when_bus_inside_project(tmp_path: Path) -> None:
    project = _make_git_repo(tmp_path / "agy-bus-clone")
    bus_dir = project / ".agy_bus"
    bus_dir.mkdir()
    cache_dir = bus_dir / "cache" / "proj-123"
    cache_dir.mkdir(parents=True)
    task_tmp = bus_dir / "task_tmp" / "task_1"
    task_tmp.mkdir(parents=True)

    ws_profile = isolation.build_sbpl_profile(
        policy="workspace",
        project_root=project,
        task_tmp_dir=task_tmp,
        bus_dir=bus_dir,
        writable_cache_dirs=(cache_dir,),
    )
    lines = ws_profile.splitlines()
    proj_real = os.path.realpath(str(project))
    bus_real = os.path.realpath(str(bus_dir))
    cache_real = os.path.realpath(str(cache_dir))
    tmp_real = os.path.realpath(str(task_tmp))

    idx_proj_allow = next(i for i, l in enumerate(lines) if f'(allow file-write* (subpath "{proj_real}"))' in l)
    idx_bus_deny = next(i for i, l in enumerate(lines) if f'(deny file-write* (subpath "{bus_real}"))' in l)
    idx_cache_reallow = max(i for i, l in enumerate(lines) if f'(allow file-write* (subpath "{cache_real}"))' in l)
    idx_tmp_allow = next(i for i, l in enumerate(lines) if f'(allow file-write* (subpath "{tmp_real}"))' in l)

    assert idx_proj_allow < idx_bus_deny < idx_cache_reallow < idx_tmp_allow

    ro_profile = isolation.build_sbpl_profile(
        policy="readonly",
        project_root=project,
        task_tmp_dir=task_tmp,
        bus_dir=bus_dir,
        writable_cache_dirs=(cache_dir,),
    )
    assert f'(allow file-write* (subpath "{proj_real}"))' not in ro_profile
    assert f'(allow file-write* (subpath "{cache_real}"))' not in ro_profile
    assert f'(allow file-write* (subpath "{tmp_real}"))' in ro_profile


def test_p1_4_git_probe_never_runs_on_rejected_task_and_uses_safe_sandboxed_flags(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_git"
    repo = _make_git_repo(tmp_path / "repo")
    outside = _make_git_repo(tmp_path / "outside")

    git_calls: list[tuple[list[str], dict[str, str]]] = []
    real_run = subprocess.run

    def _spy_run(cmd, *args, **kwargs):  # type: ignore[no-untyped-def]
        cmd_list = list(cmd) if isinstance(cmd, (list, tuple)) else [str(cmd)]
        if any("git" in str(c) for c in cmd_list):
            git_calls.append((cmd_list, dict(kwargs.get("env") or {})))
            return subprocess.CompletedProcess(cmd_list, 0, "abc123\n", "")
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr(worker.subprocess, "run", _spy_run)

    # 1. Unauthorized cwd -> rejected BEFORE any git probe is invoked
    cfg = worker.WorkerConfig(
        bus_dir=bus_dir,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
        ),
    )
    w = worker.AgyBusWorker(cfg)
    t_rej = db.enqueue_task(prompt="echo hi", cwd=str(outside), kind="shell", bus_dir=bus_dir)
    claimed_rej = db.claim_next_task(bus_dir=bus_dir)
    assert claimed_rej is not None and claimed_rej["id"] == t_rej["task_id"]
    w.execute_task(claimed_rej)
    assert git_calls == [], f"Rejected task must not spawn git, got: {git_calls}"

    # 2. Restricted git probe must include safe -c flags, GIT_OPTIONAL_LOCKS=0, and readonly sandbox-exec wrapper
    monkeypatch.setattr(isolation.sys, "platform", "darwin")
    fake_sb = tmp_path / "fake_sb"
    fake_sb.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_sb.chmod(0o755)
    task_tmp = tmp_path / "tmp_probe"
    task_tmp.mkdir()
    iso_cfg = isolation.IsolationConfig(
        default_policy="workspace",
        allow_host_policy=False,
        allowed_project_roots=(str(repo),),
        sandbox_exec_bin=str(fake_sb),
    )
    proc = worker._run_git_probe(
        ["rev-parse", "HEAD"],
        cwd=str(repo),
        effective_policy="workspace",
        project_root=str(repo),
        task_tmp_dir=task_tmp,
        bus_dir=bus_dir,
        isolation_config=iso_cfg,
    )
    assert proc is not None and (proc.stdout or "").strip() == "abc123"
    assert len(git_calls) == 1
    cmd_used, env_used = git_calls[0]
    assert cmd_used[0] == str(fake_sb)
    assert "-p" in cmd_used
    profile_arg = cmd_used[cmd_used.index("-p") + 1]
    assert f'(allow file-write* (subpath "{os.path.realpath(str(repo))}"))' not in profile_arg
    assert "core.fsmonitor=false" in cmd_used
    assert "core.hooksPath=/dev/null" in cmd_used
    assert env_used.get("GIT_OPTIONAL_LOCKS") == "0"


def test_b2_worker_prelaunch_fail_closed_never_runs_subprocess(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo = _make_git_repo(tmp_path / "repo")
    marker = repo / "should_not_exist.txt"

    cfg = worker.WorkerConfig(
        bus_dir=bus_dir,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
            sandbox_exec_bin=str(tmp_path / "nonexistent-sandbox-exec"),
        ),
    )
    w = worker.AgyBusWorker(cfg)

    task = db.enqueue_task(
        prompt=f"echo RAN > {marker}",
        cwd=str(repo),
        kind="shell",
        bus_dir=bus_dir,
    )
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None
    w.execute_task(claimed)

    done = db.get_task(task["task_id"], bus_dir=bus_dir)
    assert done is not None
    assert done["status"] == "failed"
    assert done["exit_code"] == -5
    assert "fail-closed" in (done["summary"] or "").lower()
    assert not marker.exists()
    assert not (bus_dir / "task_tmp" / task["task_id"]).exists()


def test_p1_5_unsupported_linux_platform_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(isolation.sys, "platform", "linux")
    bus_dir = tmp_path / "bus_linux"
    repo = _make_git_repo(tmp_path / "repo")
    marker = repo / "linux_should_not_run.txt"

    cfg = worker.WorkerConfig(
        bus_dir=bus_dir,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
        ),
    )
    w = worker.AgyBusWorker(cfg)
    task = db.enqueue_task(prompt=f"echo LINUX > {marker}", cwd=str(repo), kind="shell", bus_dir=bus_dir)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None
    w.execute_task(claimed)

    done = db.get_task(task["task_id"], bus_dir=bus_dir)
    assert done is not None
    assert done["status"] == "failed"
    assert done["exit_code"] == -5
    assert "current platform: linux" in (done["summary"] or "").lower()
    assert not marker.exists()


def test_b2_worker_crashing_backend_never_falls_back_to_host(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(isolation.sys, "platform", "darwin")
    bus_dir = tmp_path / "bus"
    repo = _make_git_repo(tmp_path / "repo")
    marker = repo / "fallback_marker.txt"
    fake_sb = tmp_path / "fake-sandbox-exec"
    fake_sb.write_text("#!/bin/sh\necho 'simulated sandbox backend crash' >&2\nexit 71\n", encoding="utf-8")
    fake_sb.chmod(0o755)

    cfg = worker.WorkerConfig(
        bus_dir=bus_dir,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
            sandbox_exec_bin=str(fake_sb),
        ),
    )
    w = worker.AgyBusWorker(cfg)

    task = db.enqueue_task(
        prompt=f"echo ESCAPED > {marker}",
        cwd=str(repo),
        kind="shell",
        skip_permissions=True,
        use_sandbox=False,
        extra_args=["--dangerously-skip-permissions"],
        bus_dir=bus_dir,
    )
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None
    w.execute_task(claimed)

    done = db.get_task(task["task_id"], bus_dir=bus_dir)
    assert done is not None
    assert done["status"] == "failed"
    assert done["exit_code"] == 71
    assert "simulated sandbox backend crash" in (done["summary"] or "")
    assert not marker.exists()


def test_b2_legacy_db_row_and_unauthorized_host_cannot_escalate(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo = _make_git_repo(tmp_path / "repo")
    marker = repo / "escalated.txt"

    cfg = worker.WorkerConfig(
        bus_dir=bus_dir,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
            sandbox_exec_bin=str(tmp_path / "missing-sb"),
        ),
    )
    w = worker.AgyBusWorker(cfg)

    legacy_task = db.enqueue_task(
        prompt=f"echo LEGACY > {marker}",
        cwd=str(repo),
        kind="shell",
        bus_dir=bus_dir,
    )
    claimed_legacy = db.claim_next_task(bus_dir=bus_dir)
    assert claimed_legacy is not None
    assert claimed_legacy["write_policy"] is None
    w.execute_task(claimed_legacy)
    res_legacy = db.get_task(legacy_task["task_id"], bus_dir=bus_dir)
    assert res_legacy is not None
    assert res_legacy["status"] == "failed"
    assert res_legacy["exit_code"] == -5
    assert not marker.exists()

    host_task = db.enqueue_task(
        prompt=f"echo HOST > {marker}",
        cwd=str(repo),
        kind="shell",
        write_policy="host",
        bus_dir=bus_dir,
    )
    claimed_host = db.claim_next_task(bus_dir=bus_dir)
    assert claimed_host is not None
    w.execute_task(claimed_host)
    res_host = db.get_task(host_task["task_id"], bus_dir=bus_dir)
    assert res_host is not None
    assert res_host["status"] == "failed"
    assert res_host["exit_code"] == -5
    assert ("host write policy is disabled" in (res_host["summary"] or "").lower()) or (
        "exceeds worker max_policy" in (res_host["summary"] or "").lower()
    )
    assert not marker.exists()


def test_p2_4_effective_write_policy_persisted_and_exposed_via_mcp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_eff"
    repo = _make_git_repo(tmp_path / "repo")
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    t = db.enqueue_task(prompt="echo ok", cwd=str(repo), kind="shell", bus_dir=bus_dir)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["write_policy"] is None

    w = worker.AgyBusWorker(worker.WorkerConfig(bus_dir=bus_dir, notify=False))
    w.execute_task(claimed)

    row = db.get_task(t["task_id"], bus_dir=bus_dir)
    assert row is not None and row["status"] == "done"
    assert row["write_policy"] is None
    assert row["effective_write_policy"] == "host"

    st = asyncio.run(mcp_server.get_task_status(t["task_id"]))
    assert st.get("write_policy") is None
    assert st["effective_write_policy"] == "host"


def test_p1_6_doctor_prefers_online_worker_isolation_and_marks_offline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bus_dir = tmp_path / "bus_doc"
    repo = _make_git_repo(tmp_path / "repo")
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.delenv("AGY_DEFAULT_WRITE_POLICY", raising=False)
    monkeypatch.delenv("AGY_MAX_WRITE_POLICY", raising=False)
    monkeypatch.delenv("AGY_ALLOW_HOST_POLICY", raising=False)
    monkeypatch.delenv("AGY_ALLOWED_PROJECT_ROOTS", raising=False)

    # 1. Worker offline -> doctor must report isolation=None & isolation_source=worker_offline_or_stale
    cli._cmd_doctor(as_json=True)
    doc_offline = json.loads(capsys.readouterr().out)
    assert doc_offline["isolation"] is None
    assert doc_offline["isolation_source"] == "worker_offline_or_stale"
    assert doc_offline["local_isolation_probe"]["default_policy"] == "host"

    # 2. Worker online with DIFFERENT isolation config (workspace) than CLI env (host)
    worker_cfg = worker.WorkerConfig(
        bus_dir=bus_dir,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            max_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
        ),
    )
    caps = worker.collect_agy_capabilities(worker_cfg, db.utc_now_iso())
    db.write_capabilities(caps, bus_dir)

    cli._cmd_doctor(as_json=True)
    doc_online = json.loads(capsys.readouterr().out)
    assert doc_online["isolation_source"] == "worker"
    assert doc_online["isolation"]["default_policy"] == "workspace"
    assert doc_online["isolation"]["enforced_by_default"] is True
    assert doc_online["local_isolation_probe"]["default_policy"] == "host"


def test_r2_p0_1_cache_root_symlink_boundary_both_levels_and_normal_reuse(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(isolation.sys, "platform", "darwin")
    repo = _make_git_repo(tmp_path / "repo")
    proj_cid = worker.project_cache_id(str(repo))

    fake_sb = tmp_path / "fake_sb"
    fake_sb.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_sb.chmod(0o755)

    # Level 1: <bus_dir>/cache is a symlink pointing outside bus_dir
    outside_1 = tmp_path / "outside_cache_1"
    outside_1.mkdir()
    sentinel_1 = outside_1 / "keep.txt"
    sentinel_1.write_text("KEEP1", encoding="utf-8")
    bus_1 = tmp_path / "bus_sym_l1"
    bus_1.mkdir()
    (bus_1 / "cache").symlink_to(outside_1)

    cfg_1 = worker.WorkerConfig(
        bus_dir=bus_1,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            max_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
            sandbox_exec_bin=str(fake_sb),
        ),
    )
    with pytest.raises(worker.ManagedEnvError, match="symlink"):
        worker.build_task_env(str(repo), cfg_1)

    task_tmp_1 = bus_1 / "task_tmp" / "t1"
    task_tmp_1.mkdir(parents=True)
    with pytest.raises(isolation.IsolationError, match="symlink"):
        isolation.build_sbpl_profile(
            policy="workspace",
            project_root=repo,
            task_tmp_dir=task_tmp_1,
            bus_dir=bus_1,
            writable_cache_dirs=(bus_1 / "cache" / proj_cid,),
        )

    db.init_db(bus_1)
    t1 = db.enqueue_task(prompt="echo hi", cwd=str(repo), kind="shell", bus_dir=bus_1)
    c1 = db.claim_next_task(bus_dir=bus_1)
    assert c1 is not None
    worker.AgyBusWorker(cfg_1).execute_task(c1)
    r1 = db.get_task(t1["task_id"], bus_dir=bus_1)
    assert r1 is not None and r1["status"] == "failed" and r1["exit_code"] in (-4, -5)
    assert r1["effective_write_policy"] is None
    assert list(outside_1.iterdir()) == [sentinel_1]
    assert sentinel_1.read_text(encoding="utf-8") == "KEEP1"

    # Level 2: <bus_dir>/cache/<project_id> is a symlink pointing outside bus_dir
    outside_2 = tmp_path / "outside_cache_2"
    outside_2.mkdir()
    sentinel_2 = outside_2 / "keep.txt"
    sentinel_2.write_text("KEEP2", encoding="utf-8")
    bus_2 = tmp_path / "bus_sym_l2"
    (bus_2 / "cache").mkdir(parents=True)
    (bus_2 / "cache" / proj_cid).symlink_to(outside_2)

    cfg_2 = worker.WorkerConfig(
        bus_dir=bus_2,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            max_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
            sandbox_exec_bin=str(fake_sb),
        ),
    )
    with pytest.raises(worker.ManagedEnvError, match="symlink"):
        worker.build_task_env(str(repo), cfg_2)

    task_tmp_2 = bus_2 / "task_tmp" / "t2"
    task_tmp_2.mkdir(parents=True)
    with pytest.raises(isolation.IsolationError, match="symlink"):
        isolation.build_sbpl_profile(
            policy="workspace",
            project_root=repo,
            task_tmp_dir=task_tmp_2,
            bus_dir=bus_2,
            writable_cache_dirs=(bus_2 / "cache" / proj_cid,),
        )

    db.init_db(bus_2)
    t2 = db.enqueue_task(prompt="echo hi", cwd=str(repo), kind="shell", bus_dir=bus_2)
    c2 = db.claim_next_task(bus_dir=bus_2)
    assert c2 is not None
    worker.AgyBusWorker(cfg_2).execute_task(c2)
    r2 = db.get_task(t2["task_id"], bus_dir=bus_2)
    assert r2 is not None and r2["status"] == "failed" and r2["exit_code"] in (-4, -5)
    assert r2["effective_write_policy"] is None
    assert list(outside_2.iterdir()) == [sentinel_2]
    assert sentinel_2.read_text(encoding="utf-8") == "KEEP2"

    # Normal bus cache root works and is reused across builds
    bus_ok = tmp_path / "bus_ok_cache"
    cfg_ok = worker.WorkerConfig(bus_dir=bus_ok, notify=False)
    env_ok_1, _ = worker.build_task_env(str(repo), cfg_ok)
    env_ok_2, _ = worker.build_task_env(str(repo), cfg_ok)
    assert env_ok_1["GOPATH"] == env_ok_2["GOPATH"]
    expected_cache = bus_ok.resolve() / "cache" / proj_cid
    assert env_ok_1["GOPATH"] == str(expected_cache / "go" / "path")
    task_tmp_ok = bus_ok / "task_tmp" / "tok"
    task_tmp_ok.mkdir(parents=True)
    sbpl_ok = isolation.build_sbpl_profile(
        policy="workspace",
        project_root=repo,
        task_tmp_dir=task_tmp_ok,
        bus_dir=bus_ok,
        writable_cache_dirs=(expected_cache,),
    )
    assert f'(allow file-write* (subpath "{os.path.realpath(str(expected_cache))}"))' in sbpl_ok


def test_r2_p0_2_restricted_task_cannot_be_claimed_by_legacy_worker_and_survives_rollback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_compat"
    repo = _make_git_repo(tmp_path / "repo")
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    # 1. New MCP + legacy Worker (fresh heartbeat WITHOUT 'isolation' capability)
    db.write_capabilities(
        {
            "worker_pid": 99999,
            "heartbeat_at": db.utc_now_iso(),
            "platform": "Darwin",
        },
        bus_dir=bus_dir,
    )
    resp = asyncio.run(
        mcp_server.run_host_command(
            command="echo secret",
            cwd=str(repo),
            write_policy="readonly",
            wait_seconds=5,
        )
    )
    assert resp["status"] == "pending_isolated"
    assert "does not support write isolation" in (resp.get("hint") or "")
    tid_ro = resp["task_id"]

    # Simulate legacy a468468 Worker claim query: WHERE status = 'pending'
    conn = db.connect_db(bus_dir)
    try:
        legacy_claimable = conn.execute(
            "SELECT id FROM tasks WHERE status = 'pending' ORDER BY created_at ASC, rowid ASC;"
        ).fetchall()
    finally:
        conn.close()
    assert legacy_claimable == []

    # list_tasks(status='pending') still surfaces pending_isolated tasks, and cancel_task works
    pending_list = db.list_tasks(status="pending", bus_dir=bus_dir)
    assert any(t["id"] == tid_ro for t in pending_list)
    cancel_res = db.cancel_task(tid_ro, bus_dir=bus_dir)
    assert cancel_res["cancelled"] is True and cancel_res["status"] == "cancelled"

    # 2. Enqueue while compatible Worker is online, then roll back to legacy Worker
    t_ws = db.enqueue_task(
        prompt="echo rolled-back",
        cwd=str(repo),
        kind="shell",
        write_policy="workspace",
        bus_dir=bus_dir,
    )
    assert t_ws["status"] == "pending_isolated"
    # Legacy recover_stale_tasks and legacy SELECT WHERE status='pending' must leave it untouched
    assert db.recover_stale_tasks(bus_dir=bus_dir) == 0
    conn = db.connect_db(bus_dir)
    try:
        legacy_rows = conn.execute("SELECT id FROM tasks WHERE status = 'pending';").fetchall()
    finally:
        conn.close()
    assert legacy_rows == []
    assert db.get_task(t_ws["task_id"], bus_dir=bus_dir)["status"] == "pending_isolated"

    # 3. Compatible new Worker claims and executes pending_isolated cleanly
    monkeypatch.setattr(isolation.sys, "platform", "darwin")
    fake_sb = tmp_path / "fake_sb_exec"
    fake_sb.write_text("#!/bin/sh\nshift 2\nexec \"$@\"\n", encoding="utf-8")
    fake_sb.chmod(0o755)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == t_ws["task_id"]
    w = worker.AgyBusWorker(
        worker.WorkerConfig(
            bus_dir=bus_dir,
            notify=False,
            isolation=isolation.IsolationConfig(
                default_policy="workspace",
                max_policy="workspace",
                allow_host_policy=False,
                allowed_project_roots=(str(repo),),
                sandbox_exec_bin=str(fake_sb),
            ),
        )
    )
    w.execute_task(claimed)
    done = db.get_task(t_ws["task_id"], bus_dir=bus_dir)
    assert done is not None and done["status"] == "done"
    assert done["effective_write_policy"] == "workspace"
    assert "rolled-back" in (done["summary"] or "")


def test_r2_p1_3_backend_checked_before_tmpdir_and_readonly_never_touches_external_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_p1_3"
    repo = _make_git_repo(tmp_path / "repo")
    ext_tmp_missing_backend = tmp_path / "ext_tmp_should_not_exist"
    ext_gp_missing_backend = tmp_path / "ext_gp_should_not_exist"

    # 1. Missing backend + readonly + non-existent explicit TMPDIR/GOPATH:
    # must fail with -5, NOT create external dirs, and NOT record effective_write_policy='readonly'
    cfg_missing = worker.WorkerConfig(
        bus_dir=bus_dir,
        notify=False,
        tmpdir=str(ext_tmp_missing_backend),
        gopath=str(ext_gp_missing_backend),
        isolation=isolation.IsolationConfig(
            default_policy="readonly",
            max_policy="readonly",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
            sandbox_exec_bin=str(tmp_path / "missing-sandbox-exec"),
        ),
    )
    t1 = db.enqueue_task(prompt="echo hi", cwd=str(repo), kind="shell", write_policy="readonly", bus_dir=bus_dir)
    c1 = db.claim_next_task(bus_dir=bus_dir)
    assert c1 is not None
    worker.AgyBusWorker(cfg_missing).execute_task(c1)
    r1 = db.get_task(t1["task_id"], bus_dir=bus_dir)
    assert r1 is not None and r1["status"] == "failed" and r1["exit_code"] == -5
    assert r1["effective_write_policy"] is None
    assert not ext_tmp_missing_backend.exists()
    assert not ext_gp_missing_backend.exists()

    # 2. Normal readonly execution with working backend:
    # uses private task_tmp, records effective_write_policy='readonly', never touches external TMPDIR/GOPATH
    monkeypatch.setattr(isolation.sys, "platform", "darwin")
    fake_sb = tmp_path / "fake_sb_pass"
    fake_sb.write_text("#!/bin/sh\nshift 2\nexec \"$@\"\n", encoding="utf-8")
    fake_sb.chmod(0o755)
    ext_tmp_ro = tmp_path / "ext_tmp_ro_unused"
    ext_gp_ro = tmp_path / "ext_gp_ro_unused"
    cfg_ro = worker.WorkerConfig(
        bus_dir=bus_dir,
        notify=False,
        tmpdir=str(ext_tmp_ro),
        gopath=str(ext_gp_ro),
        isolation=isolation.IsolationConfig(
            default_policy="readonly",
            max_policy="readonly",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
            sandbox_exec_bin=str(fake_sb),
        ),
    )
    t2 = db.enqueue_task(
        prompt='echo "TMP=$TMPDIR"',
        cwd=str(repo),
        kind="shell",
        write_policy="readonly",
        bus_dir=bus_dir,
    )
    c2 = db.claim_next_task(bus_dir=bus_dir)
    assert c2 is not None
    worker.AgyBusWorker(cfg_ro).execute_task(c2)
    r2 = db.get_task(t2["task_id"], bus_dir=bus_dir)
    assert r2 is not None and r2["status"] == "done"
    assert r2["effective_write_policy"] == "readonly"
    assert f"task_tmp/{t2['task_id']}" in (r2["summary"] or "")
    assert not ext_tmp_ro.exists()
    assert not ext_gp_ro.exists()


def test_r2_p1_4_cleanup_private_task_tmp_reports_real_result_and_warns_on_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    bus_dir = tmp_path / "bus_cleanup"
    tid = "task_cleanup_01"
    tmp_dir, ident = isolation.create_private_task_tmp(bus_dir, tid)
    assert tmp_dir.is_dir()

    def _boom(_path):  # type: ignore[no-untyped-def]
        raise PermissionError("simulated rmtree failure")

    monkeypatch.setattr(isolation.shutil, "rmtree", _boom)
    with caplog.at_level("WARNING", logger="agy_bus.isolation"):
        ok_fail = isolation.cleanup_private_task_tmp(bus_dir, tid, ident)
    assert ok_fail is False
    assert tmp_dir.is_dir()
    assert any("Failed to clean up private task_tmp" in rec.message for rec in caplog.records)

    monkeypatch.undo()
    assert isolation.cleanup_private_task_tmp(bus_dir, tid, ident) is True
    assert not tmp_dir.exists()


def test_r3_p1_1_fresh_bus_workspace_initializes_project_cache_root_safely(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(isolation.sys, "platform", "darwin")
    repo = _make_git_repo(tmp_path / "fresh_repo")
    proj_cid = worker.project_cache_id(str(repo))

    # 1. Failed backend check on brand-new bus must NOT create <bus_dir>/cache
    bus_fail = tmp_path / "bus_fresh_fail"
    cfg_fail = worker.WorkerConfig(
        bus_dir=bus_fail,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            max_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
            sandbox_exec_bin=str(tmp_path / "missing-sandbox-exec"),
        ),
    )
    t_fail = db.enqueue_task(prompt="echo hi", cwd=str(repo), kind="shell", write_policy="workspace", bus_dir=bus_fail)
    c_fail = db.claim_next_task(bus_dir=bus_fail)
    assert c_fail is not None
    worker.AgyBusWorker(cfg_fail).execute_task(c_fail)
    r_fail = db.get_task(t_fail["task_id"], bus_dir=bus_fail)
    assert r_fail is not None and r_fail["status"] == "failed" and r_fail["exit_code"] == -5
    assert not (bus_fail / "cache").exists()

    # 2. Brand-new bus whose very first task is workspace: pre-creates <bus_dir>/cache/<project_id>
    #    after backend readiness check, keeps SBPL scoped to <project_id> only, and never touches HOME/go
    bus_ok = tmp_path / "bus_fresh_ok"
    fake_home = tmp_path / "fake_home"
    fake_home.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))

    captured_sbpl = tmp_path / "captured_sbpl.txt"
    fake_sb = tmp_path / "fake_sb_capture"
    fake_sb.write_text(
        "#!/bin/sh\n"
        f"printf '%s' \"$2\" > '{captured_sbpl}'\n"
        "shift 2\n"
        "exec \"$@\"\n",
        encoding="utf-8",
    )
    fake_sb.chmod(0o755)

    cfg_ok = worker.WorkerConfig(
        bus_dir=bus_ok,
        notify=False,
        isolation=isolation.IsolationConfig(
            default_policy="workspace",
            max_policy="workspace",
            allow_host_policy=False,
            allowed_project_roots=(str(repo),),
            sandbox_exec_bin=str(fake_sb),
        ),
    )
    t_ok = db.enqueue_task(
        prompt=(
            'mkdir -p "$GOPATH/bin" "$GOMODCACHE/cache" "$GOCACHE/obj" '
            '&& echo ok > "$GOMODCACHE/cache/probe.txt" '
            '&& echo ok > "$GOCACHE/obj/probe.txt"'
        ),
        cwd=str(repo),
        kind="shell",
        write_policy="workspace",
        bus_dir=bus_ok,
    )
    assert not (bus_ok / "cache").exists()
    c_ok = db.claim_next_task(bus_dir=bus_ok)
    assert c_ok is not None
    worker.AgyBusWorker(cfg_ok).execute_task(c_ok)

    r_ok = db.get_task(t_ok["task_id"], bus_dir=bus_ok)
    assert r_ok is not None and r_ok["status"] == "done"
    assert r_ok["effective_write_policy"] == "workspace"
    expected_cache = bus_ok.resolve() / "cache" / proj_cid
    assert (expected_cache / "go" / "path" / "pkg" / "mod" / "cache" / "probe.txt").read_text(encoding="utf-8").strip() == "ok"
    assert (expected_cache / "go" / "build" / "obj" / "probe.txt").read_text(encoding="utf-8").strip() == "ok"
    assert not (fake_home / "go").exists()

    sbpl_text = captured_sbpl.read_text(encoding="utf-8")
    assert f'(allow file-write* (subpath "{os.path.realpath(str(expected_cache))}"))' in sbpl_text
    assert f'(allow file-write* (subpath "{os.path.realpath(str(bus_ok / "cache"))}"))' not in sbpl_text


def test_r3_p1_2_cross_project_cache_symlink_within_same_bus_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reject cross-project cache symlinks for both external and in-worktree bus layouts with zero probes in B."""
    real_ntf = worker.tempfile.NamedTemporaryFile

    for layout in ("external_bus", "in_worktree_bus"):
        base = tmp_path / layout
        repo_a = _make_git_repo(base / "repo_a")
        repo_b = _make_git_repo(base / "repo_b")
        bus_dir = (base / "bus") if layout == "external_bus" else (repo_a / ".agy_bus")
        override_tmp = base / "override_tmp"
        override_tmp.mkdir(parents=True)

        cid_a = worker.project_cache_id(str(repo_a))
        cid_b = worker.project_cache_id(str(repo_b))
        assert cid_a != cid_b

        cache_a = bus_dir / "cache" / cid_a
        cache_b = bus_dir / "cache" / cid_b
        cache_b.mkdir(parents=True)
        (cache_b / "go").mkdir()
        (cache_b / "tmp").mkdir()
        sentinel_b = cache_b / "sentinel.txt"
        sentinel_b.write_text("KEEP_B", encoding="utf-8")

        probes_in_b: list[str] = []

        def _spy_ntf(*args, **kwargs):  # type: ignore[no-untyped-def]
            probe_dir = kwargs.get("dir")
            if probe_dir is not None and worker._is_path_within(Path(str(probe_dir)), cache_b):
                probes_in_b.append(str(probe_dir))
            return real_ntf(*args, **kwargs)

        monkeypatch.setattr(worker.tempfile, "NamedTemporaryFile", _spy_ntf)
        cfg = worker.WorkerConfig(bus_dir=bus_dir, notify=False)

        symlink_cases = [
            (Path("go"), cache_b / "go", True),
            (Path("go") / "path", cache_b / "go", True),
            (Path("go") / "build", cache_b / "go", True),
            (Path("go") / "path" / "pkg" / "mod", cache_b, True),
            (Path("tmp"), cache_b / "tmp", False),
        ]

        for rel_link, target, test_override in symlink_cases:
            if cache_a.exists():
                import shutil
                shutil.rmtree(cache_a)
            link_path = cache_a / rel_link
            link_path.parent.mkdir(parents=True, exist_ok=True)
            link_path.symlink_to(target)

            with pytest.raises(worker.ManagedEnvError, match="outside managed root"):
                worker.build_task_env(str(repo_a), cfg)
            if test_override:
                with pytest.raises(worker.ManagedEnvError, match="outside managed root"):
                    worker.build_task_env(str(repo_a), cfg, override_tmpdir=override_tmp)

            assert probes_in_b == [], f"Unexpected write probe in B for {layout}/{rel_link}: {probes_in_b}"
            assert sentinel_b.read_text(encoding="utf-8") == "KEEP_B"
