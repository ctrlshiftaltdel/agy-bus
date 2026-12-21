"""Phase 2 unit & integration tests for macOS project write isolation (B2)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import stat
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
    )
    with pytest.raises(isolation.IsolationError, match="Host write policy is disabled"):
        isolation.resolve_effective_policy("host", repo_a, cfg_no_host)

    cfg_scoped_host = isolation.IsolationConfig(
        default_policy="workspace",
        allow_host_policy=True,
        host_allowed_roots=(str(repo_a),),
    )
    assert isolation.resolve_effective_policy("host", repo_a, cfg_scoped_host) == "host"
    with pytest.raises(isolation.IsolationError, match="not authorized for host write policy"):
        isolation.resolve_effective_policy("host", repo_b, cfg_scoped_host)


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

    # Later matching rules win in Apple SBPL: bus_dir deny must come AFTER project_root allow,
    # and only project cache + private task_tmp may be re-allowed afterwards.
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
    # Per-task temp directory must be cleaned up even after fail-closed error.
    assert not (bus_dir / "task_tmp" / task["task_id"]).exists()


def test_b2_worker_crashing_backend_never_falls_back_to_host(tmp_path: Path) -> None:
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
            sandbox_exec_bin=str(fake_sb),
        ),
    )
    w = worker.AgyBusWorker(cfg)

    # Also verify conflicting agy flags (skip_permissions=True, use_sandbox=False, extra_args)
    # cannot escalate out of workspace policy.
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
            sandbox_exec_bin=str(tmp_path / "missing-sb"),
        ),
    )
    w = worker.AgyBusWorker(cfg)

    # Legacy task with write_policy=NULL inherits Worker default_policy ('workspace'), not 'host'.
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

    # Explicitly requesting write_policy='host' is rejected fail-closed when allow_host_policy=False.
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
    assert "Host write policy is disabled" in (res_host["summary"] or "")
    assert not marker.exists()


def test_b2_capabilities_and_doctor_report_isolation_status(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    bus_dir = tmp_path / "bus"
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.delenv("AGY_DEFAULT_WRITE_POLICY", raising=False)
    monkeypatch.delenv("AGY_ALLOW_HOST_POLICY", raising=False)

    cfg = worker.WorkerConfig.from_env()
    assert cfg.isolation.default_policy == "host"
    assert cfg.isolation.allow_host_policy is True

    caps = worker.collect_agy_capabilities(cfg, db.utc_now_iso())
    iso = caps["isolation"]
    assert iso["default_policy"] == "host"
    assert iso["enforced_by_default"] is False
    if sys.platform == "darwin":
        assert iso["backend"] == "macos-sandbox-exec"
        assert iso["deprecated_api"] is True

    rc = cli._cmd_doctor(as_json=True)
    captured = capsys.readouterr()
    doc = json.loads(captured.out)
    assert "isolation" in doc
    assert doc["isolation"]["default_policy"] == "host"
    assert doc["isolation"]["enforced_by_default"] is False
    assert rc in (0, 1)
