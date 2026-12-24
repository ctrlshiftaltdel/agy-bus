"""Automated tests for agy-bus: SQLite WAL state, concurrency, streaming logs, cancellation, git diff, and stdio MCP."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from agy_bus import cli, db, mcp_server
from agy_bus import __version__ as package_version
from agy_bus.worker import (
    MAX_SUMMARY_CHARS,
    AgyBusWorker,
    WorkerConfig,
    build_agy_command,
    format_stream_line,
    is_quota_exhausted_error,
    parse_agents_output,
    parse_agy_error,
    parse_agy_output,
    parse_models_output,
    parse_run_stats,
    parse_usage_output,
)

MOCK_AGY_SCRIPT = r"""#!/usr/bin/env python3
import json
import os
import sys
import time
from pathlib import Path

args = sys.argv[1:]
if args == ["--version"]:
    print("agy 1.5.23-mock")
    sys.exit(0)
if args == ["models"]:
    print("gemini-4-hydrogen-high\tGemini 4 Hydrogen (High)\ngemini-2.5-flash\tGemini 2.5 Flash")
    sys.exit(0)
if args == ["agents"]:
    print("default\ncoder\nreviewer")
    sys.exit(0)
if args == ["usage"]:
    print("Gemini Models\tWeekly Limit Remaining\t80%\t2026-12-08T08:50:23Z")
    sys.exit(0)

prompt = ""
mode = ""
output_format = ""
conversation = None
has_sandbox = "--sandbox" in args

i = 0
while i < len(args):
    if args[i] in ("-p", "--print", "--prompt") and i + 1 < len(args):
        prompt = args[i + 1]
        i += 2
    elif args[i] == "--mode" and i + 1 < len(args):
        mode = args[i + 1]
        i += 2
    elif args[i] == "--output-format" and i + 1 < len(args):
        output_format = args[i + 1]
        i += 2
    elif args[i] in ("--conversation", "-r", "--resume") and i + 1 < len(args):
        conversation = args[i + 1]
        i += 2
    else:
        i += 1

cfg = {}
for token in prompt.split():
    if "=" in token:
        k, v = token.split("=", 1)
        cfg[k] = v

if "stream_lines" in cfg:
    count = int(cfg["stream_lines"])
    step = float(cfg.get("step", "0.1"))
    for idx in range(count):
        print(f"live-progress-line-{idx}", flush=True)
        time.sleep(step)

if "touch_file" in cfg:
    target = Path(os.getcwd()) / cfg["touch_file"]
    target.write_text("modified by mock agy\n", encoding="utf-8")

start_ts = time.time()
sleep_sec = float(cfg.get("sleep", "0"))
if sleep_sec > 0:
    time.sleep(sleep_sec)
end_ts = time.time()

if "trace" in cfg:
    trace_file = Path(cfg["trace"])
    with trace_file.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({
            "tag": cfg.get("tag", ""),
            "cwd": os.getcwd(),
            "start": start_ts,
            "end": end_ts,
        }) + "\n")

exit_code = int(cfg.get("exit", "0"))
fmt = cfg.get("fmt", "json")

if fmt == "json":
    payload = {
        "conversation_id": cfg.get("conv", conversation or "conv-json-001"),
        "result": f"OK cwd={Path(os.getcwd()).name} mode={mode} sandbox={has_sandbox} conv={conversation}",
    }
    print(json.dumps(payload), flush=True)
elif fmt == "ndjson":
    print(json.dumps({"event": "start", "conversation_id": "conv-ndjson-002"}), flush=True)
    print(json.dumps({"event": "progress", "message": "working..."}), flush=True)
    print(json.dumps({"event": "final", "result": "NDJSON final summary"}), flush=True)
elif fmt == "text":
    print("Plain text fallback output from mock agy", flush=True)
elif fmt == "long":
    print(json.dumps({"conversation_id": "conv-long-003", "result": "A" * 5000}), flush=True)
elif fmt == "stderr_fail":
    print("fatal mock error on stderr", file=sys.stderr, flush=True)
elif fmt == "quota_429":
    print(json.dumps({"event": "init", "conversation_id": "conv-429-001"}), flush=True)
    print(json.dumps({"event": "step_update", "step_update": {"text_delta": "I will start by checking the repo."}}), flush=True)
    err_payload = json.dumps({
        "short_error": "RESOURCE_EXHAUSTED (code 429): Third-party quota reached. Resets in 1h.",
        "status": "RESOURCE_EXHAUSTED",
        "error_code": 429,
    })
    print(f"AGY_ERROR: {err_payload}", file=sys.stderr, flush=True)
    print(json.dumps({
        "event": "result",
        "result": {
            "status": "ERROR",
            "num_turns": 1,
            "error": "Third-party quota reached. Resets in 1h.",
        },
    }), flush=True)
elif fmt == "stream_stats":
    print(json.dumps({"event": "init", "conversation_id": "conv-stats-1"}), flush=True)
    print(json.dumps({
        "event": "step_update",
        "step_update": {
            "state": "DONE",
            "usage": {"input_tokens": 10, "output_tokens": 5, "cache_read_tokens": 3, "total_tokens": 18},
        },
    }), flush=True)
    print(json.dumps({
        "event": "result",
        "result": {
            "status": "SUCCESS",
            "text": "Stats summary",
            "usage": {"input_tokens": 100, "output_tokens": 50, "cache_read_tokens": 20, "total_tokens": 170},
            "denied_actions": [{"action": "Write"}],
        },
    }), flush=True)

sys.exit(exit_code)
"""


@pytest.fixture()
def mock_agy(tmp_path: Path) -> Path:
    script = tmp_path / "mock_agy.py"
    script.write_text(MOCK_AGY_SCRIPT, encoding="utf-8")
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return script


def _wait_for_statuses(bus_dir: Path, task_ids: list[str], terminal: set[str], timeout: float = 10.0) -> dict[str, dict]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        results = {tid: db.get_task(tid, bus_dir=bus_dir) for tid in task_ids}
        if all(r is not None and r["status"] in terminal for r in results.values()):
            return results  # type: ignore[return-value]
        time.sleep(0.05)
    raise AssertionError(f"Timed out waiting for tasks {task_ids}: {[db.get_task(tid, bus_dir=bus_dir) for tid in task_ids]}")


def test_enqueue_worker_done_and_summary_extraction(tmp_path: Path, mock_agy: Path) -> None:
    bus_dir = tmp_path / "bus"
    work_dir = tmp_path / "repo_a"
    work_dir.mkdir()

    t_json = db.enqueue_task(
        prompt="fmt=json conv=conv-custom-99",
        cwd=str(work_dir),
        mode="accept-edits",
        use_sandbox=True,
        conversation_id="conv-prev-1",
        bus_dir=bus_dir,
    )
    t_ndjson = db.enqueue_task(prompt="fmt=ndjson", cwd=str(work_dir), bus_dir=bus_dir)
    t_long = db.enqueue_task(prompt="fmt=long", cwd=str(work_dir), bus_dir=bus_dir)

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=2,
            task_timeout=10,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(
            bus_dir,
            [t_json["task_id"], t_ndjson["task_id"], t_long["task_id"]],
            {"done", "failed"},
        )
    finally:
        worker.stop()
        thread.join(timeout=5)

    r_json = res[t_json["task_id"]]
    assert r_json["status"] == "done"
    assert r_json["exit_code"] == 0
    assert r_json["conversation_id"] == "conv-custom-99"
    assert "sandbox=True" in r_json["summary"]
    assert "conv=conv-prev-1" in r_json["summary"]
    assert Path(r_json["log_path"]).is_file()

    r_ndjson = res[t_ndjson["task_id"]]
    assert r_ndjson["status"] == "done"
    assert r_ndjson["conversation_id"] == "conv-ndjson-002"
    assert r_ndjson["summary"] == "NDJSON final summary"

    r_long = res[t_long["task_id"]]
    assert r_long["status"] == "done"
    assert len(r_long["summary"]) <= MAX_SUMMARY_CHARS
    assert "truncated" in r_long["summary"]


def test_same_cwd_serial_and_different_cwd_concurrent(tmp_path: Path, mock_agy: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo_a = tmp_path / "repo_a"
    repo_b = tmp_path / "repo_b"
    repo_a.mkdir()
    repo_b.mkdir()
    trace_file = tmp_path / "trace.jsonl"

    t_a1 = db.enqueue_task(prompt=f"tag=a1 sleep=0.35 trace={trace_file}", cwd=str(repo_a), bus_dir=bus_dir)
    t_a2 = db.enqueue_task(prompt=f"tag=a2 sleep=0.35 trace={trace_file}", cwd=str(repo_a), bus_dir=bus_dir)
    t_b1 = db.enqueue_task(prompt=f"tag=b1 sleep=0.35 trace={trace_file}", cwd=str(repo_b), bus_dir=bus_dir)

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=2,
            task_timeout=10,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(
            bus_dir,
            [t_a1["task_id"], t_a2["task_id"], t_b1["task_id"]],
            {"done", "failed"},
        )
    finally:
        worker.stop()
        thread.join(timeout=5)

    assert all(r["status"] == "done" for r in res.values())

    records = {
        json.loads(line)["tag"]: json.loads(line)
        for line in trace_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    }
    assert set(records.keys()) == {"a1", "a2", "b1"}
    assert records["a2"]["start"] >= records["a1"]["end"] - 0.01

    overlap_start = max(records["a1"]["start"], records["b1"]["start"])
    overlap_end = min(records["a1"]["end"], records["b1"]["end"])
    assert overlap_end > overlap_start


def test_timeout_and_nonzero_exit_marked_failed(tmp_path: Path, mock_agy: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "repo"
    repo.mkdir()

    t_timeout = db.enqueue_task(prompt="sleep=4 fmt=text", cwd=str(repo), bus_dir=bus_dir)
    t_fail = db.enqueue_task(prompt="exit=42 fmt=stderr_fail", cwd=str(repo), bus_dir=bus_dir)

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=2,
            task_timeout=1,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(
            bus_dir,
            [t_timeout["task_id"], t_fail["task_id"]],
            {"done", "failed"},
            timeout=10.0,
        )
    finally:
        worker.stop()
        thread.join(timeout=5)

    r_timeout = res[t_timeout["task_id"]]
    assert r_timeout["status"] == "failed"
    assert r_timeout["exit_code"] == 124
    assert "timed out" in r_timeout["summary"].lower()

    r_fail = res[t_fail["task_id"]]
    assert r_fail["status"] == "failed"
    assert r_fail["exit_code"] == 42
    assert "fatal mock error" in r_fail["summary"]


def test_live_log_streaming_and_cancel_running_task(tmp_path: Path, mock_agy: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = tmp_path / "bus_stream"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    enq = mcp_server.enqueue_task(
        prompt="stream_lines=30 step=0.2 fmt=text",
        cwd=str(repo),
    )
    task_id = enq["task_id"]

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            task_timeout=15,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        # Wait until live output appears in the log while task is still running
        saw_live_line = False
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            st = asyncio.run(mcp_server.get_task_status(task_id, include_log_tail=True, tail_lines=20))
            if st["status"] == "running" and "live-progress-line-0" in st.get("log_tail", ""):
                saw_live_line = True
                assert st["elapsed_seconds"] is not None
                break
            time.sleep(0.1)
        assert saw_live_line, "Expected live streaming output while task is still running"

        # Cancel the running task
        cancel_res = mcp_server.cancel_task(task_id)
        assert cancel_res["cancelled"] is True
        assert cancel_res["status"] == "cancelling"

        res = _wait_for_statuses(bus_dir, [task_id], {"cancelled", "failed", "done"}, timeout=6.0)
        final = res[task_id]
        assert final["status"] == "cancelled"
        assert "cancelled by user" in (final["summary"] or "").lower()
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_cancel_task_and_recover_stale_tasks(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus"
    repo = tmp_path / "repo"
    repo.mkdir()

    t1 = db.enqueue_task(prompt="pending task to cancel", cwd=str(repo), bus_dir=bus_dir)
    cancel_res = db.cancel_task(t1["task_id"], bus_dir=bus_dir)
    assert cancel_res["cancelled"] is True
    assert cancel_res["status"] == "cancelled"

    # Second cancel fails because it's already cancelled
    cancel_again = db.cancel_task(t1["task_id"], bus_dir=bus_dir)
    assert cancel_again["cancelled"] is False
    assert cancel_again["status"] == "cancelled"

    # Running task accepts cancel request with status='cancelling'
    t2 = db.enqueue_task(prompt="stale running task", cwd=str(repo), bus_dir=bus_dir)
    claimed = db.claim_next_task(busy_cwds=set(), bus_dir=bus_dir)
    assert claimed is not None and claimed["id"] == t2["task_id"]
    assert claimed["status"] == "running"

    cancel_running = db.cancel_task(t2["task_id"], bus_dir=bus_dir)
    assert cancel_running["cancelled"] is True
    assert cancel_running["status"] == "cancelling"
    assert db.is_cancel_requested(t2["task_id"], bus_dir=bus_dir) is True

    recovered_count = db.recover_stale_tasks(bus_dir=bus_dir)
    assert recovered_count == 1
    after = db.get_task(t2["task_id"], bus_dir=bus_dir)
    assert after is not None
    assert after["status"] == "failed"
    assert "restarted" in (after["summary"] or "").lower()


def test_mcp_tools_direct_and_log_tail(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = tmp_path / "bus_mcp"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    enq = mcp_server.enqueue_task(prompt="hello world task", cwd=str(repo), mode="plan", use_sandbox=False)
    assert enq["status"] == "pending"
    assert enq["mode"] == "plan"
    assert enq["use_sandbox"] is False
    for omitted in (
        "preset",
        "conversation_id",
        "continue_latest",
        "effort",
        "agent",
        "add_dirs",
        "json_schema",
        "timeout_seconds",
        "disable_slash_commands",
        "project",
        "remote_agent",
        "skip_permissions",
        "extra_args",
    ):
        assert omitted not in enq

    Path(enq["log_path"]).write_text("line1\nline2\nline3\n", encoding="utf-8")

    st_no_tail = asyncio.run(mcp_server.get_task_status(enq["task_id"], include_log_tail=False))
    assert st_no_tail["found"] is True
    assert "log_tail" not in st_no_tail
    assert "hint" in st_no_tail
    for omitted in (
        "exit_code",
        "elapsed_seconds",
        "cancel_requested",
        "summary",
        "git_diff_stat",
        "token_usage",
        "denied_actions",
        "conversation_id",
        "effort",
        "agent",
        "add_dirs",
        "json_schema",
        "continue_latest",
        "timeout_seconds",
        "project",
        "remote_agent",
        "extra_args",
        "started_at",
    ):
        assert omitted not in st_no_tail

    st_tail = asyncio.run(mcp_server.get_task_status(enq["task_id"], include_log_tail=True, tail_lines=2))
    assert st_tail["log_tail"] == "line2\nline3\n"

    listed = mcp_server.list_tasks(limit=5, status="pending")
    assert len(listed) == 1
    assert listed[0]["task_id"] == enq["task_id"]
    assert listed[0]["prompt_preview"] == "hello world task"
    for omitted in ("exit_code", "elapsed_seconds", "conversation_id"):
        assert omitted not in listed[0]

    cancelled = mcp_server.cancel_task(enq["task_id"])
    assert cancelled["cancelled"] is True
    st_cancelled = asyncio.run(mcp_server.get_task_status(enq["task_id"]))
    assert "hint" not in st_cancelled


def test_async_get_task_status_non_blocking_parallel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bus_dir = tmp_path / "bus_async"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    t1 = mcp_server.enqueue_task(prompt="pending 1", cwd=str(repo))
    t2 = mcp_server.enqueue_task(prompt="pending 2", cwd=str(repo))

    async def _poll_both() -> tuple[dict, dict]:
        return await asyncio.gather(
            mcp_server.get_task_status(t1["task_id"], wait_seconds=1),
            mcp_server.get_task_status(t2["task_id"], wait_seconds=1),
        )

    start = time.monotonic()
    r1, r2 = asyncio.run(_poll_both())
    elapsed = time.monotonic() - start
    assert r1["status"] == "pending" and r2["status"] == "pending"
    # Parallel async waits of 1s each should finish well under 1.8s (serial would take >=2.0s)
    assert elapsed < 1.8


def test_git_diff_stat_preset_and_structured_capabilities(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_git"
    repo = tmp_path / "git_repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    # Initialize a tiny git repo with one committed file
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Tester"], cwd=repo, check=True)
    (repo / "app.py").write_text("print('v1')\n", encoding="utf-8")
    subprocess.run(["git", "add", "app.py"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=repo, check=True)

    enq_plan = mcp_server.enqueue_task(
        prompt="fmt=json",
        cwd=str(repo),
        mode="plan",
        model="gemini-4-hydrogen-high",
    )
    assert enq_plan["mode"] == "plan"
    assert "effort" not in enq_plan

    enq_edit = mcp_server.enqueue_task(
        prompt="fmt=json touch_file=app.py",
        cwd=str(repo),
        mode="accept-edits",
    )
    assert enq_edit["mode"] == "accept-edits"

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            task_timeout=10,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(bus_dir, [enq_plan["task_id"], enq_edit["task_id"]], {"done", "failed"})
        assert res[enq_edit["task_id"]]["status"] == "done"
        diff_stat = res[enq_edit["task_id"]]["git_diff_stat"] or ""
        assert "app.py" in diff_stat

        caps = mcp_server.get_agy_capabilities()
        assert caps["worker_alive"] is True
        assert caps["models"][0] == {"id": "gemini-4-hydrogen-high", "label": "Gemini 4 Hydrogen (High)"}
        assert caps["agents"] == ["default", "coder", "reviewer"]
        assert caps["usage"][0]["group"] == "Gemini Models"
        assert caps["usage"][0]["remaining"] == "80%"
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_prune_tasks_respects_keep_min_and_days(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus_prune"
    repo = tmp_path / "repo"
    repo.mkdir()

    ids = []
    for i in range(4):
        t = db.enqueue_task(prompt=f"task {i}", cwd=str(repo), bus_dir=bus_dir)
        Path(t["log_path"]).write_text(f"log content {i}\n", encoding="utf-8")
        db.complete_task(t["task_id"], "done", 0, f"done {i}", bus_dir=bus_dir)
        ids.append(t["task_id"])

    # Age the first 3 tasks beyond 30 days
    conn = db.connect_db(bus_dir)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        for tid in ids[:3]:
            conn.execute("UPDATE tasks SET updated_at = '2020-01-01T00:00:00.000+00:00' WHERE id = ?;", (tid,))
        conn.execute("COMMIT;")
    finally:
        conn.close()

    # Dry run keeping at least 2 tasks should target the 2 oldest
    preview = db.prune_tasks(keep_days=14, keep_min=2, dry_run=True, bus_dir=bus_dir)
    assert preview["deleted_tasks"] == 2
    assert preview["deleted_logs"] == 2
    assert len(db.list_tasks(limit=10, bus_dir=bus_dir)) == 4

    # Actual prune
    actual = db.prune_tasks(keep_days=14, keep_min=2, dry_run=False, bus_dir=bus_dir)
    assert actual["deleted_tasks"] == 2
    remaining = db.list_tasks(limit=10, bus_dir=bus_dir)
    assert len(remaining) == 2


def test_parse_helpers() -> None:
    conv_id, summary = parse_agy_output("simple plain output", "")
    assert conv_id is None
    assert summary == "simple plain output"

    assert parse_models_output("m1\tModel One\nm2") == [
        {"id": "m1", "label": "Model One"},
        {"id": "m2", "label": "m2"},
    ]
    assert parse_agents_output("a1\na2\tdesc") == ["a1", "a2"]
    assert parse_usage_output("Gemini\tWeekly\t50%\t2026-12-08Z") == [
        {"group": "Gemini", "metric": "Weekly", "remaining": "50%", "reset_at": "2026-12-08Z"}
    ]


def test_mcp_stdio_protocol_handshake(tmp_path: Path) -> None:
    """Verify stdio JSON-RPC initialize + tools/list returns all 5 tools with clean stdout and no anyOf/outputSchema."""
    bus_dir = tmp_path / "bus_stdio"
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
    assert proc.stdin is not None and proc.stdout is not None

    try:
        init_req = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "pytest-client", "version": "1.0.0"},
            },
        }
        proc.stdin.write(json.dumps(init_req) + "\n")
        proc.stdin.flush()

        init_line = proc.stdout.readline()
        init_resp = json.loads(init_line)
        assert init_resp["id"] == 1
        assert "result" in init_resp
        assert "instructions" in init_resp["result"]

        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n")
        proc.stdin.flush()

        tools_line = proc.stdout.readline()
        assert "anyOf" not in tools_line
        assert "outputSchema" not in tools_line
        tools_resp = json.loads(tools_line)
        assert tools_resp["id"] == 2
        tool_names = {t["name"] for t in tools_resp["result"]["tools"]}
        assert tool_names == {
            "enqueue_task",
            "run_host_command",
            "get_task_status",
            "list_tasks",
            "cancel_task",
            "get_agy_capabilities",
        }
        enq_tool = next(t for t in tools_resp["result"]["tools"] if t["name"] == "enqueue_task")
        assert "Gemini-first" in enq_tool["description"]
        assert "run_host_command" in enq_tool["description"]
        assert "skip_permissions=True" in enq_tool["description"]
        assert "conversation_id" in enq_tool["description"]
    finally:
        proc.stdin.close()
        proc.terminate()
        proc.wait(timeout=5)


def test_extended_agy_flags_capabilities_and_wait_seconds(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify extra_args pass-through, legacy DB column compat, skip_permissions guard, capabilities, and wait_seconds."""
    from agy_bus.worker import build_agy_command

    bus_dir = tmp_path / "bus_ext"
    repo = tmp_path / "repo"
    extra = tmp_path / "extra_dir"
    repo.mkdir()
    extra.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    schema_str = json.dumps({"type": "object", "properties": {"ok": {"type": "boolean"}}})
    settings_str = json.dumps({"agentMode": "auto"})

    # 1. Slim MCP enqueue_task API with extra_args escape hatch
    enq = mcp_server.enqueue_task(
        prompt="fmt=json sleep=0.2",
        cwd=str(repo),
        mode="auto",
        use_sandbox=False,
        model="gemini-2.5-pro",
        timeout_seconds=120,
        skip_permissions=True,
        extra_args=["--agent", "coder", "--add-dir", str(extra), "--project", "proj-alpha"],
    )
    task = db.get_task(enq["task_id"], bus_dir=bus_dir)
    assert task is not None

    monkeypatch.delenv("AGY_ALLOW_SKIP_PERMISSIONS", raising=False)
    assert WorkerConfig.from_env().allow_skip_permissions is True
    monkeypatch.setenv("AGY_ALLOW_SKIP_PERMISSIONS", "0")
    assert WorkerConfig.from_env().allow_skip_permissions is False

    with pytest.raises(PermissionError, match="AGY_ALLOW_SKIP_PERMISSIONS"):
        build_agy_command(task, str(mock_agy), allow_skip_permissions=False)

    cmd = build_agy_command(task, str(mock_agy), allow_skip_permissions=True)
    assert "--model" in cmd and "gemini-2.5-pro" in cmd
    assert "--agent" in cmd and "coder" in cmd
    assert "--add-dir" in cmd and str(extra) in cmd
    assert "--sandbox" not in cmd
    assert "--print-timeout" in cmd and "120s" in cmd
    assert "--project" in cmd and "proj-alpha" in cmd
    assert "--dangerously-skip-permissions" in cmd

    # 2. Legacy DB columns remain 100% backward-compatible in db.enqueue_task & build_agy_command
    legacy_task = db.enqueue_task(
        prompt="fmt=json",
        cwd=str(repo),
        mode="auto",
        use_sandbox=False,
        continue_latest=True,
        model="gemini-2.5-pro",
        effort="high",
        agent="coder",
        add_dirs=[str(extra)],
        json_schema=schema_str,
        timeout_seconds=120,
        disable_slash_commands=True,
        settings=settings_str,
        project="proj-alpha",
        remote_agent=True,
        skip_permissions=True,
        bus_dir=bus_dir,
    )
    legacy_row = db.get_task(legacy_task["task_id"], bus_dir=bus_dir)
    assert legacy_row is not None
    legacy_cmd = build_agy_command(legacy_row, str(mock_agy), allow_skip_permissions=True)
    assert "--effort" in legacy_cmd and "high" in legacy_cmd
    assert "--continue" in legacy_cmd
    assert "--json-schema" in legacy_cmd and schema_str in legacy_cmd
    assert "--disable-slash-commands" in legacy_cmd
    assert "--settings" in legacy_cmd and settings_str in legacy_cmd
    assert "--remote-agent" in legacy_cmd
    db.cancel_task(legacy_task["task_id"], bus_dir=bus_dir)

    with pytest.raises(ValueError, match="mutually exclusive"):
        db.enqueue_task(
            prompt="bad",
            cwd=str(repo),
            conversation_id="conv-1",
            continue_latest=True,
            bus_dir=bus_dir,
        )

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            task_timeout=10,
            notify=False,
            allow_skip_permissions=True,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        st = asyncio.run(mcp_server.get_task_status(enq["task_id"], wait_seconds=5))
        assert st["status"] == "done"
        assert st["exit_code"] == 0
        assert st["elapsed_seconds"] is not None
        assert st["model"] == "gemini-2.5-pro"
        assert st["extra_args"] == ["--agent", "coder", "--add-dir", str(extra), "--project", "proj-alpha"]
        assert st["conversation_id"] and f'conversation_id="{st["conversation_id"]}"' in st["hint"]

        listed_done = mcp_server.list_tasks(limit=5, status="done")
        assert len(listed_done) == 1
        assert listed_done[0]["exit_code"] == 0
        assert listed_done[0]["elapsed_seconds"] is not None
        assert listed_done[0]["conversation_id"] == st["conversation_id"]

        caps = mcp_server.get_agy_capabilities()
        assert caps["worker_alive"] is True
        assert caps["agy_version"] == "agy 1.5.23-mock"
        assert any(m["id"] == "gemini-4-hydrogen-high" for m in caps["models"])
        assert "coder" in caps["agents"]
        assert caps["allow_skip_permissions"] is True
        assert caps["root_idle_timeout"] == 75
        for raw_key in ("models_raw", "agents_raw", "usage_raw"):
            assert raw_key not in caps
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_cli_doctor_json_output(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify `agy-bus doctor --json` emits valid JSON with expected health keys."""
    bus_dir = tmp_path / "bus_doctor"
    fake_home = tmp_path / "home"
    fake_home.mkdir()

    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("USERPROFILE", str(fake_home))
    monkeypatch.setattr(cli.worker, "_default_agy_bin", lambda: str(mock_agy))

    exit_code = cli._cmd_doctor(as_json=True)
    assert exit_code == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["agy_ok"] is True
    assert payload["agy_version"] == "agy 1.5.23-mock"
    assert payload["db_ok"] is True
    assert isinstance(payload["mcp_command"], str) and "agy-bus-mcp" in payload["mcp_command"]
    assert "skill_synced" not in payload


def test_init_db_idempotent_cache_and_reinit_on_delete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify init_db caches per process and cleanly re-initializes if bus.db is deleted."""
    bus_dir = tmp_path / "bus_cache"
    repo = tmp_path / "repo"
    repo.mkdir()

    calls = 0
    orig_migrate = db._migrate_schema

    def _counting_migrate(conn):  # type: ignore[no-untyped-def]
        nonlocal calls
        calls += 1
        return orig_migrate(conn)

    monkeypatch.setattr(db, "_migrate_schema", _counting_migrate)

    db_path = db.init_db(bus_dir)
    assert calls == 1

    # Repeated calls and hot-path queries should hit the in-process cache
    db.init_db(bus_dir)
    db.list_tasks(limit=5, bus_dir=bus_dir)
    db.claim_next_task(bus_dir=bus_dir)
    assert calls == 1

    # If the DB file is removed externally, init_db must transparently recreate it
    db_path.unlink()
    db.enqueue_task(prompt="after recreate", cwd=str(repo), bus_dir=bus_dir)
    assert calls == 2
    assert len(db.list_tasks(limit=5, bus_dir=bus_dir)) == 1


def test_stream_json_command_and_trailing_metadata_event() -> None:
    """Verify worker requests stream-json and ignores trailing stats-only NDJSON events."""
    from agy_bus.worker import build_agy_command

    cmd = build_agy_command({"prompt": "hi", "mode": "plan", "use_sandbox": True}, "agy")
    assert "--output-format" in cmd and cmd[cmd.index("--output-format") + 1] == "stream-json"

    ndjson = "\n".join([
        json.dumps({"type": "init", "conversation_id": "conv-stream-42"}),
        json.dumps({"type": "message", "text": "Real assistant summary"}),
        json.dumps({"type": "done", "stats": {"tokens": 123}}),
    ])
    conv_id, summary = parse_agy_output(ndjson, "")
    assert conv_id == "conv-stream-42"
    assert summary == "Real assistant summary"


def test_plan_mode_skips_disable_slash_commands() -> None:
    """agy implements plan mode via slash expansion; the flag must not be sent in plan mode."""
    plan_cmd = build_agy_command(
        {"prompt": "review /src/app.py", "mode": "plan", "use_sandbox": True, "disable_slash_commands": True},
        "agy",
    )
    assert "--mode" in plan_cmd and "plan" in plan_cmd
    assert "--disable-slash-commands" not in plan_cmd

    edit_cmd = build_agy_command(
        {
            "prompt": "review /src/app.py",
            "mode": "accept-edits",
            "use_sandbox": True,
            "disable_slash_commands": True,
        },
        "agy",
    )
    assert "--disable-slash-commands" in edit_cmd


def test_parse_run_stats_prefers_step_usage_over_cumulative_result() -> None:
    stdout = "\n".join([
        json.dumps({"event": "init", "conversation_id": "conv-stats-1"}),
        json.dumps({
            "event": "step_update",
            "step_update": {
                "state": "DONE",
                "usage": {"input_tokens": 10, "output_tokens": 5, "cache_read_tokens": 3, "total_tokens": 18},
            },
        }),
        json.dumps({
            "event": "result",
            "result": {
                "status": "SUCCESS",
                "text": "Stats summary",
                "usage": {"input_tokens": 100, "output_tokens": 50, "cache_read_tokens": 20, "total_tokens": 170},
                "denied_actions": [{"action": "Write"}, {"action": "Write"}],
            },
        }),
    ])
    usage, denied = parse_run_stats(stdout)
    assert usage == {"input_tokens": 10, "output_tokens": 5, "cache_read_tokens": 3, "total_tokens": 18}
    assert denied == ["Write", "Write"]
    rendered = format_stream_line(stdout.splitlines()[-1])
    assert "denied_actions=Write" in rendered


def test_token_usage_and_denied_actions_in_task_status(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_stats"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    enq = mcp_server.enqueue_task(prompt="fmt=stream_stats", cwd=str(repo), mode="accept-edits")
    assert enq["mode"] == "accept-edits"

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            task_timeout=10,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(bus_dir, [enq["task_id"]], {"done", "failed"})
        final = res[enq["task_id"]]
        assert final["status"] == "done"
        assert final["token_usage"] == {
            "input_tokens": 10,
            "output_tokens": 5,
            "cache_read_tokens": 3,
            "total_tokens": 18,
        }
        assert final["denied_actions"] == ["Write"]
        assert "WARNING" in (final["summary"] or "")
        assert "Write" in (final["summary"] or "")

        st = asyncio.run(mcp_server.get_task_status(enq["task_id"]))
        assert st["token_usage"] == final["token_usage"]
        assert st["denied_actions"] == ["Write"]
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_migrate_existing_db_adds_token_usage_columns(tmp_path: Path) -> None:
    """Opening a pre-existing bus.db without the new columns must migrate safely."""
    import sqlite3

    bus_dir = tmp_path / "bus_legacy"
    bus_dir.mkdir()
    (bus_dir / "logs").mkdir()
    db_path = bus_dir / "bus.db"
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            """
            CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                prompt TEXT NOT NULL,
                cwd TEXT NOT NULL,
                mode TEXT NOT NULL DEFAULT 'accept-edits',
                use_sandbox INTEGER NOT NULL DEFAULT 1,
                conversation_id TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                exit_code INTEGER,
                summary TEXT,
                log_path TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        conn.commit()
    finally:
        conn.close()

    repo = tmp_path / "repo"
    repo.mkdir()
    enq = db.enqueue_task(prompt="legacy migrate", cwd=str(repo), bus_dir=bus_dir)
    db.complete_task(
        enq["task_id"],
        "done",
        0,
        "ok",
        token_usage={"input_tokens": 1, "output_tokens": 2, "cache_read_tokens": 0, "total_tokens": 3},
        denied_actions=["Shell"],
        bus_dir=bus_dir,
    )
    got = db.get_task(enq["task_id"], bus_dir=bus_dir)
    assert got is not None
    assert got["token_usage"]["total_tokens"] == 3
    assert got["denied_actions"] == ["Shell"]


def test_default_gemini_model_and_quota_warnings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus_dir = tmp_path / "bus_caps"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)
    db.write_capabilities(
        {
            "heartbeat_at": db.utc_now_iso(),
            "models": [
                {"id": "claude-opus", "label": "Claude"},
                {"id": "gemini-pro-orchestrator-neon", "label": "Orchestrator"},
                {"id": "gemini-4-hydrogen-high", "label": "Hydrogen High"},
                {"id": "gemini-4-hydrogen-medium", "label": "Hydrogen Medium"},
            ],
            "usage": [
                {"group": "Gemini Models", "metric": "Weekly Limit Remaining", "remaining": "18%", "reset_at": "2026-12-08T11:14:52Z"},
                {"group": "Gemini Models", "metric": "Five Hour Limit Remaining", "remaining": "98%"},
            ],
        },
        bus_dir=bus_dir,
    )

    assert mcp_server._select_default_gemini_model() == "gemini-4-hydrogen-medium"
    enq = mcp_server.enqueue_task(prompt="hello", cwd=str(repo))
    assert enq["model"] == "gemini-4-hydrogen-medium"

    explicit = mcp_server.enqueue_task(prompt="hello", cwd=str(repo), model="gemini-4-hydrogen-high")
    assert explicit["model"] == "gemini-4-hydrogen-high"
    assert "effort" not in explicit

    caps = mcp_server.get_agy_capabilities()
    assert caps["quota_low"] is True
    assert any("18%" in w for w in caps["quota_warnings"])
    assert all("98%" not in w for w in caps["quota_warnings"])


def test_importing_mcp_server_does_not_write_live_log(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus_import_log"
    env = os.environ.copy()
    env["AGY_BUS_DIR"] = str(bus_dir)
    proc = subprocess.run(
        [sys.executable, "-c", "from agy_bus import mcp_server"],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0
    assert not (bus_dir / "logs" / "mcp_server.log").exists()

    mcp_server._configure_logging(attach_file=False)
    assert not (bus_dir / "logs" / "mcp_server.log").exists()
    # Point get_logs_dir at this tmp bus via env already set for this process? The current
    # process may have a different AGY_BUS_DIR. Configure via a child that calls main's hook.
    monkey_env = env.copy()
    script = (
        "from agy_bus import mcp_server; "
        "mcp_server._configure_logging(attach_file=True)"
    )
    subprocess.run([sys.executable, "-c", script], env=monkey_env, check=True)
    assert (bus_dir / "logs" / "mcp_server.log").is_file()


def test_run_host_command_and_disable_guard(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from agy_bus.worker import build_shell_command

    bus_dir = tmp_path / "bus_shell"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    monkeypatch.delenv("AGY_ALLOW_HOST_COMMANDS", raising=False)
    assert WorkerConfig.from_env().allow_host_commands is True
    monkeypatch.setenv("AGY_ALLOW_HOST_COMMANDS", "0")
    assert WorkerConfig.from_env().allow_host_commands is False

    with pytest.raises(PermissionError, match="AGY_ALLOW_HOST_COMMANDS"):
        build_shell_command({"prompt": "echo hi"}, allow_host_commands=False)

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            task_timeout=10,
            notify=False,
            allow_host_commands=True,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        ok_res = asyncio.run(
            mcp_server.run_host_command(
                command="echo host-ok-123",
                cwd=str(repo),
                wait_seconds=5,
            )
        )
        assert ok_res["status"] == "done"
        assert ok_res["exit_code"] == 0
        assert ok_res["kind"] == "shell"
        assert "host-ok-123" in ok_res["summary"]
        assert "token_usage" not in ok_res
        assert "conversation_id" not in ok_res

        fail_res = asyncio.run(
            mcp_server.run_host_command(
                command="echo boom >&2 && exit 3",
                cwd=str(repo),
                wait_seconds=5,
            )
        )
        assert fail_res["status"] == "failed"
        assert fail_res["exit_code"] == 3
        assert "boom" in fail_res["summary"]
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_prefer_error_surfaces_429_over_earlier_text_and_invalidates_caps(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stdout = "\n".join([
        json.dumps({"event": "init", "conversation_id": "conv-429-unit"}),
        json.dumps({"event": "step_update", "step_update": {"text": "I will start by inspecting files."}}),
        json.dumps({
            "event": "result",
            "result": {"status": "ERROR", "error": "Third-party quota reached."},
        }),
    ])
    err_json = json.dumps({
        "short_error": "RESOURCE_EXHAUSTED (code 429): Third-party quota reached.",
        "status": "RESOURCE_EXHAUSTED",
        "error_code": 429,
    })
    stderr = f"error: Third-party quota reached.\nAGY_ERROR: {err_json}\n"
    assert "RESOURCE_EXHAUSTED (code 429)" in (parse_agy_error(stdout, stderr) or "")
    assert is_quota_exhausted_error(stdout, stderr) is True

    conv_id, err_summary = parse_agy_output(stdout, stderr, prefer_error=True)
    assert conv_id == "conv-429-unit"
    assert "RESOURCE_EXHAUSTED (code 429)" in err_summary
    assert "I will start" not in err_summary

    bus_dir = tmp_path / "bus_429"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            max_shell_workers=1,
            capabilities_interval=600.0,
            task_timeout=10,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        initial_refreshed_at = None
        while time.monotonic() < deadline:
            caps = db.read_capabilities(bus_dir)
            if caps and caps.get("capabilities_refreshed_at"):
                initial_refreshed_at = caps["capabilities_refreshed_at"]
                break
            time.sleep(0.05)
        assert initial_refreshed_at is not None

        enq = db.enqueue_task(prompt="fmt=quota_429 exit=3", cwd=str(repo), bus_dir=bus_dir)
        res = _wait_for_statuses(bus_dir, [enq["task_id"]], {"done", "failed"})
        final = res[enq["task_id"]]
        assert final["status"] == "failed"
        assert final["exit_code"] == 3
        assert final["conversation_id"] == "conv-429-001"
        assert "RESOURCE_EXHAUSTED (code 429)" in (final["summary"] or "")
        assert "I will start" not in (final["summary"] or "")

        refreshed = False
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            caps = db.read_capabilities(bus_dir)
            if caps and caps.get("capabilities_refreshed_at") != initial_refreshed_at:
                refreshed = True
                break
            time.sleep(0.05)
        assert refreshed, "Expected 429 failure to trigger immediate capabilities refresh"
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_separate_agy_and_shell_pools_and_defaults(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("AGY_POLL_INTERVAL", raising=False)
    monkeypatch.delenv("AGY_MAX_WORKERS", raising=False)
    monkeypatch.delenv("AGY_MAX_SHELL_WORKERS", raising=False)
    defaults = WorkerConfig.from_env()
    assert defaults.poll_interval == 0.2
    assert defaults.max_workers == 3
    assert defaults.max_shell_workers == 5

    monkeypatch.setenv("AGY_MAX_SHELL_WORKERS", "7")
    assert WorkerConfig.from_env().max_shell_workers == 7

    bus_dir = tmp_path / "bus_kinds"
    d1, d2, d3 = tmp_path / "d1", tmp_path / "d2", tmp_path / "d3"
    for d in (d1, d2, d3):
        d.mkdir()
    t_shell_1 = db.enqueue_task(prompt="echo s1", cwd=str(d1), kind="shell", bus_dir=bus_dir)
    t_agy_1 = db.enqueue_task(prompt="fmt=json", cwd=str(d2), kind="agy", bus_dir=bus_dir)

    assert db.claim_next_task(allowed_kinds=[], bus_dir=bus_dir) is None
    claimed_agy = db.claim_next_task(allowed_kinds=["agy"], bus_dir=bus_dir)
    assert claimed_agy is not None and claimed_agy["id"] == t_agy_1["task_id"]
    assert db.claim_next_task(allowed_kinds=["agy"], bus_dir=bus_dir) is None
    claimed_shell = db.claim_next_task(allowed_kinds=["shell"], bus_dir=bus_dir)
    assert claimed_shell is not None and claimed_shell["id"] == t_shell_1["task_id"]

    bus_pool = tmp_path / "bus_pool"
    trace_file = tmp_path / "pool_trace.jsonl"
    trace_script = tmp_path / "shell_trace.py"
    trace_script.write_text(
        "import json, sys, time\n"
        "tag, path = sys.argv[1], sys.argv[2]\n"
        "s = time.time(); time.sleep(0.4); e = time.time()\n"
        "with open(path, 'a', encoding='utf-8') as fh:\n"
        "    fh.write(json.dumps({'tag': tag, 'start': s, 'end': e}) + '\\n')\n",
        encoding="utf-8",
    )
    s1 = db.enqueue_task(
        prompt=f"{sys.executable} {trace_script} s1 {trace_file}",
        cwd=str(d1),
        kind="shell",
        bus_dir=bus_pool,
    )
    s2 = db.enqueue_task(
        prompt=f"{sys.executable} {trace_script} s2 {trace_file}",
        cwd=str(d2),
        kind="shell",
        bus_dir=bus_pool,
    )
    a1 = db.enqueue_task(
        prompt=f"tag=a1 sleep=0.4 trace={trace_file}",
        cwd=str(d3),
        kind="agy",
        bus_dir=bus_pool,
    )

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_pool,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            max_shell_workers=2,
            task_timeout=10,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(bus_pool, [s1["task_id"], s2["task_id"], a1["task_id"]], {"done", "failed"})
        assert all(r["status"] == "done" for r in res.values())
        caps = db.read_capabilities(bus_pool)
        assert caps is not None and caps["max_shell_workers"] == 2
    finally:
        worker.stop()
        thread.join(timeout=5)

    records = {
        json.loads(line)["tag"]: json.loads(line)
        for line in trace_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    }
    assert set(records.keys()) == {"s1", "s2", "a1"}
    assert min(records["s1"]["end"], records["a1"]["end"]) > max(records["s1"]["start"], records["a1"]["start"])
    assert min(records["s2"]["end"], records["a1"]["end"]) > max(records["s2"]["start"], records["a1"]["start"])


def test_summary_limit_committed_git_diff_stat_and_observability(
    tmp_path: Path,
    mock_agy: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging
    from logging.handlers import RotatingFileHandler
    from agy_bus import worker as worker_mod

    assert MAX_SUMMARY_CHARS == 4000

    # 1. git_diff_stat captures committed delta when working tree is clean after auto-commit
    repo = tmp_path / "git_committed"
    repo.mkdir()
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Tester"], cwd=repo, check=True)
    (repo / "mod.py").write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "mod.py"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=repo, check=True)
    start_sha = worker_mod._get_git_head(str(repo))
    assert start_sha is not None

    (repo / "mod.py").write_text("x = 2\ny = 3\n", encoding="utf-8")
    subprocess.run(["git", "add", "mod.py"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "feat"], cwd=repo, check=True)

    assert worker_mod.collect_git_diff_stat(str(repo)) is None
    committed_stat = worker_mod.collect_git_diff_stat(str(repo), start_head=start_sha) or ""
    assert "commits " in committed_stat and "mod.py" in committed_stat

    # 2. Short shell tasks skip desktop notification; failed tasks log WARNING with metrics
    notified: list[tuple[str, str]] = []
    monkeypatch.setattr(worker_mod, "send_notification", lambda title, message: notified.append((title, message)))

    bus_dir = tmp_path / "bus_obs"
    t_shell_ok = db.enqueue_task(prompt="echo hi", cwd=str(repo), kind="shell", bus_dir=bus_dir)
    t_shell_fail = db.enqueue_task(prompt="echo oops >&2 && exit 2", cwd=str(repo), kind="shell", bus_dir=bus_dir)
    t_agy_ok = db.enqueue_task(prompt="fmt=json", cwd=str(repo), kind="agy", bus_dir=bus_dir)

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(mock_agy),
            poll_interval=0.05,
            max_workers=1,
            max_shell_workers=1,
            task_timeout=10,
            notify=True,
        )
    )
    caplog.set_level(logging.INFO, logger="agy_bus.worker")
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        res = _wait_for_statuses(
            bus_dir,
            [t_shell_ok["task_id"], t_shell_fail["task_id"], t_agy_ok["task_id"]],
            {"done", "failed"},
        )
        assert res[t_shell_ok["task_id"]]["status"] == "done"
        assert res[t_shell_fail["task_id"]]["status"] == "failed"
        assert res[t_agy_ok["task_id"]]["status"] == "done"
    finally:
        worker.stop()
        thread.join(timeout=5)

    assert len(notified) == 1
    assert t_agy_ok["task_id"] in notified[0][1]

    # Routine shell non-zero exit (exit=2) logs at INFO rather than WARNING to avoid alert noise
    info_msgs = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    warn_msgs = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any(
        t_shell_fail["task_id"] in m
        and "queue_ms=" in m
        and "run_s=" in m
        and "truncated=" in m
        and "active_shell=" in m
        for m in info_msgs
    )
    assert not any(t_shell_fail["task_id"] in m for m in warn_msgs)

    # 3. MCP logging uses RotatingFileHandler
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    mcp_server._configure_logging(attach_file=True)
    try:
        root_handlers = logging.getLogger().handlers
        assert any(isinstance(h, RotatingFileHandler) for h in root_handlers)
    finally:
        mcp_server._configure_logging(attach_file=False)


def test_parse_agy_output_tail_truncation_preserves_conclusion() -> None:
    intro = "正在等待全量单元测试运行完成...\n" * 300
    conclusion = "### Final Verdict\nAPPROVE — all 970 assertions passed."
    ndjson = json.dumps({"event": "result", "conversation_id": "conv-tail-1", "text": intro + conclusion})

    conv_id, summary = parse_agy_output(ndjson, "", prefer_error=False)
    assert conv_id == "conv-tail-1"
    assert len(summary) <= 4000
    assert summary.startswith("...[truncated; showing tail;")
    assert "APPROVE — all 970 assertions passed." in summary
    assert not summary.startswith("正在等待")

    long_err = "agent executor error: fatal root cause; " + ("detail " * 1000)
    err_ndjson = json.dumps({"event": "result", "status": "ERROR", "error": long_err})
    _, err_summary = parse_agy_output(err_ndjson, "", prefer_error=True)
    assert len(err_summary) <= 4000
    assert err_summary.startswith("agent executor error: fatal root cause;")
    assert err_summary.endswith("...[truncated; see log_path for full output]")


def test_readonly_shell_bypasses_same_cwd_mutex_without_unlocking(tmp_path: Path) -> None:
    bus_dir = tmp_path / ".agy_bus"
    db.init_db(bus_dir)
    repo = tmp_path / "repo"
    repo.mkdir()

    # 1. Running read-only shell does not block claiming an agy task in the same cwd
    ro_only = db.enqueue_task(
        prompt="echo ro-check", cwd=str(repo), mode="plan", kind="shell", bus_dir=bus_dir
    )
    claimed_ro = db.claim_next_task(bus_dir=bus_dir, allowed_kinds=("shell",))
    assert claimed_ro is not None and claimed_ro["id"] == ro_only["task_id"]

    agy_after_ro = db.enqueue_task(prompt="work", cwd=str(repo), mode="accept-edits", kind="agy", bus_dir=bus_dir)
    claimed_agy = db.claim_next_task(bus_dir=bus_dir, allowed_kinds=("agy",))
    assert claimed_agy is not None and claimed_agy["id"] == agy_after_ro["task_id"]

    # Clean up state for end-to-end Worker concurrency test
    db.complete_task(ro_only["task_id"], status="done", exit_code=0, summary="ok", bus_dir=bus_dir)
    db.complete_task(agy_after_ro["task_id"], status="done", exit_code=0, summary="ok", bus_dir=bus_dir)

    # 2. End-to-end Worker: read_only shell runs concurrently with slow agy in same cwd,
    #    and finishing it must NOT unlock cwd for a queued mutating shell.
    fake_agy = tmp_path / "fake_slow_agy.py"
    fake_agy.write_text(
        "#!/usr/bin/env python3\n"
        "import json, time\n"
        "time.sleep(0.8)\n"
        "print(json.dumps({'event': 'result', 'conversation_id': 'c-ro', 'text': 'agy-done'}), flush=True)\n",
        encoding="utf-8",
    )
    fake_agy.chmod(0o755)

    t_agy = db.enqueue_task(prompt="slow agy", cwd=str(repo), mode="accept-edits", kind="agy", bus_dir=bus_dir)

    cfg = WorkerConfig(
        bus_dir=bus_dir,
        agy_bin=str(fake_agy),
        poll_interval=0.05,
        max_workers=2,
        max_shell_workers=3,
        notify=False,
    )
    worker = AgyBusWorker(cfg)
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        # Wait until agy is actively running
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            cur = db.get_task(t_agy["task_id"], bus_dir=bus_dir)
            if cur and cur["status"] == "running":
                break
            time.sleep(0.02)
        assert db.get_task(t_agy["task_id"], bus_dir=bus_dir)["status"] == "running"

        # Enqueue a mutating shell AND a read-only shell in the exact same cwd
        t_write_shell = db.enqueue_task(
            prompt="echo write-shell", cwd=str(repo), mode="accept-edits", kind="shell", bus_dir=bus_dir
        )
        t_ro_shell = db.enqueue_task(
            prompt="echo ro-diag", cwd=str(repo), mode="plan", kind="shell", bus_dir=bus_dir
        )

        # Wait for all three to complete
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            s1 = db.get_task(t_agy["task_id"], bus_dir=bus_dir)
            s2 = db.get_task(t_write_shell["task_id"], bus_dir=bus_dir)
            s3 = db.get_task(t_ro_shell["task_id"], bus_dir=bus_dir)
            if all(s and s["status"] == "done" for s in (s1, s2, s3)):
                break
            time.sleep(0.05)

        s_agy = db.get_task(t_agy["task_id"], bus_dir=bus_dir)
        s_write = db.get_task(t_write_shell["task_id"], bus_dir=bus_dir)
        s_ro = db.get_task(t_ro_shell["task_id"], bus_dir=bus_dir)
        assert s_agy["status"] == "done"
        assert s_write["status"] == "done"
        assert s_ro["status"] == "done"

        # Read-only shell finished BEFORE slow agy finished
        assert s_ro["updated_at"] < s_agy["updated_at"]
        # Mutating shell started AFTER slow agy finished (lock was NOT prematurely released)
        assert s_write["started_at"] >= s_agy["updated_at"]
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_transient_startup_retry_zero_tokens(tmp_path: Path) -> None:
    bus_dir = tmp_path / ".agy_bus"
    db.init_db(bus_dir)
    repo = tmp_path / "repo"
    repo.mkdir()
    counter_file = tmp_path / "attempts.txt"

    fake_agy = tmp_path / "fake_flaky_agy.py"
    fake_agy.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "from pathlib import Path\n"
        f"p = Path({str(counter_file)!r})\n"
        "n = int(p.read_text()) if p.exists() else 0\n"
        "n += 1\n"
        "p.write_text(str(n))\n"
        "if n == 1:\n"
        "    print('Eligibility check failed: Get \"https://www.googleapis.com/oauth2/v2/userinfo\": EOF', file=sys.stderr)\n"
        "    sys.exit(1)\n"
        "print(json.dumps({'event': 'result', 'conversation_id': 'c-retry-ok', 'text': 'recovered-after-retry'}), flush=True)\n",
        encoding="utf-8",
    )
    fake_agy.chmod(0o755)

    t = db.enqueue_task(prompt="flaky start", cwd=str(repo), mode="accept-edits", kind="agy", bus_dir=bus_dir)
    cfg = WorkerConfig(
        bus_dir=bus_dir,
        agy_bin=str(fake_agy),
        poll_interval=0.05,
        startup_retry_max=2,
        startup_retry_delay=0.1,
        notify=False,
    )
    worker = AgyBusWorker(cfg)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None
    worker.execute_task(claimed)

    done = db.get_task(t["task_id"], bus_dir=bus_dir)
    assert done is not None
    assert done["status"] == "done"
    assert done["exit_code"] == 0
    assert done["conversation_id"] == "c-retry-ok"
    assert "recovered-after-retry" in (done["summary"] or "")
    assert int(counter_file.read_text()) == 2
    assert "[retry] transient startup error" in Path(done["log_path"]).read_text(encoding="utf-8")


def test_idle_timeout_terminates_stalled_task(tmp_path: Path) -> None:
    bus_dir = tmp_path / ".agy_bus"
    db.init_db(bus_dir)
    repo = tmp_path / "repo"
    repo.mkdir()

    t = db.enqueue_task(prompt="sleep 5", cwd=str(repo), mode="accept-edits", kind="shell", bus_dir=bus_dir)
    cfg = WorkerConfig(
        bus_dir=bus_dir,
        poll_interval=0.05,
        task_timeout=30,
        idle_timeout=1,
        notify=False,
    )
    worker = AgyBusWorker(cfg)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None
    worker.execute_task(claimed)

    res = db.get_task(t["task_id"], bus_dir=bus_dir)
    assert res is not None
    assert res["status"] == "failed"
    assert res["exit_code"] == 124
    assert "stalled with no output" in (res["summary"] or "")


def test_post_exit_cleans_up_orphaned_child_process(tmp_path: Path) -> None:
    bus_dir = tmp_path / ".agy_bus"
    db.init_db(bus_dir)
    repo = tmp_path / "repo"
    repo.mkdir()
    pid_file = tmp_path / "orphan.pid"
    spawner = tmp_path / "spawn_orphan.py"
    spawner.write_text(
        "import subprocess\n"
        f"p = subprocess.Popen(['sleep', '30'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
        f"open({str(pid_file)!r}, 'w').write(str(p.pid))\n",
        encoding="utf-8",
    )

    t = db.enqueue_task(
        prompt=f"{sys.executable} {spawner}",
        cwd=str(repo),
        mode="accept-edits",
        kind="shell",
        bus_dir=bus_dir,
    )
    cfg = WorkerConfig(bus_dir=bus_dir, poll_interval=0.05, notify=False)
    worker = AgyBusWorker(cfg)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None
    worker.execute_task(claimed)

    res = db.get_task(t["task_id"], bus_dir=bus_dir)
    assert res is not None and res["status"] == "done"
    orphan_pid = int(pid_file.read_text().strip())

    # Allow OS a brief moment to reap the SIGTERM'd child process
    deadline = time.monotonic() + 2.0
    alive = True
    while time.monotonic() < deadline:
        try:
            os.kill(orphan_pid, 0)
            time.sleep(0.05)
        except ProcessLookupError:
            alive = False
            break
    assert not alive, f"Orphaned child process {orphan_pid} should have been cleaned up"


def test_mcp_live_activity_corrupted_session_hint_and_worker_log_rotation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio
    import logging
    from logging.handlers import RotatingFileHandler
    from agy_bus import worker as worker_mod

    bus_dir = tmp_path / ".agy_bus"
    db.init_db(bus_dir)
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    repo = tmp_path / "repo"
    repo.mkdir()

    # 1. Running task returns last_log_age_seconds & last_activity
    t_run = db.enqueue_task(prompt="running", cwd=str(repo), mode="accept-edits", kind="agy", bus_dir=bus_dir)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None
    Path(claimed["log_path"]).write_text("[init] start\n→ run_command pytest -q\n", encoding="utf-8")

    st_run = asyncio.run(mcp_server.get_task_status(t_run["task_id"], wait_seconds=0))
    assert st_run["status"] == "running"
    assert isinstance(st_run.get("last_log_age_seconds"), float)
    assert st_run.get("last_activity") == "→ run_command pytest -q"

    # 2. Failed task with corrupted session error advises retrying WITHOUT conversation_id
    db.complete_task(
        t_run["task_id"],
        status="failed",
        exit_code=3,
        summary="agy exited with code 3.\nagent executor error: tool call id call_123 not found in map",
        conversation_id="bad-conv-123",
        bus_dir=bus_dir,
    )
    st_fail = asyncio.run(mcp_server.get_task_status(t_run["task_id"], wait_seconds=0))
    assert st_fail["status"] == "failed"
    assert "WITHOUT conversation_id" in st_fail.get("hint", "")

    # 3. Worker rotating file logger attaches RotatingFileHandler targeting worker.log
    worker_mod._configure_worker_logging(bus_dir, attach_file=True)
    try:
        root_handlers = logging.getLogger().handlers
        assert any(
            isinstance(h, RotatingFileHandler) and Path(h.baseFilename).name == "worker.log"
            for h in root_handlers
        )
    finally:
        worker_mod._configure_worker_logging(bus_dir, attach_file=False)


def test_version_matches_pyproject() -> None:
    import tomllib

    root = Path(__file__).resolve().parents[1]
    data = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    assert package_version == data["project"]["version"]
    assert package_version == "0.3.0"


def test_root_agent_idle_guard_terminates_and_preserves_git_diff_stat(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify root agent idle guard terminates stuck agy quickly while preserving git_diff_stat, conv_id, and usage."""
    bus_dir = tmp_path / "bus_root_idle"
    repo = tmp_path / "git_repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))

    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Tester"], cwd=repo, check=True)
    (repo / "feature.py").write_text("v = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "feature.py"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=repo, check=True)

    stuck_agy = tmp_path / "stuck_idle_agy.py"
    stuck_agy.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys, time\n"
        "from pathlib import Path\n"
        "print(json.dumps({'event': 'init', 'conversation_id': 'conv-idle-99'}), flush=True)\n"
        "(Path(os.getcwd()) / 'feature.py').write_text('v = 2\\n', encoding='utf-8')\n"
        "print(json.dumps({'event': 'step_update', 'step_update': {'state': 'DONE', 'usage': {'input_tokens': 25, 'output_tokens': 15, 'cache_read_tokens': 5, 'total_tokens': 45}}}), flush=True)\n"
        "print('root agent idle; waiting for 1 background task(s) to finish', file=sys.stderr, flush=True)\n"
        "time.sleep(20)\n",
        encoding="utf-8",
    )
    stuck_agy.chmod(0o755)

    enq = mcp_server.enqueue_task(prompt="edit feature.py", cwd=str(repo), mode="accept-edits")
    cfg = WorkerConfig(
        bus_dir=bus_dir,
        agy_bin=str(stuck_agy),
        poll_interval=0.05,
        task_timeout=20,
        idle_timeout=20,
        root_idle_timeout=1,
        notify=False,
    )
    worker = AgyBusWorker(cfg)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None

    started = time.monotonic()
    worker.execute_task(claimed)
    elapsed = time.monotonic() - started

    assert elapsed < 6.0
    final = db.get_task(enq["task_id"], bus_dir=bus_dir)
    assert final is not None
    assert final["status"] == "failed"
    assert final["exit_code"] == 124
    assert "root agent stayed idle" in (final["summary"] or "").lower()
    assert final["conversation_id"] == "conv-idle-99"
    assert final["token_usage"] == {
        "input_tokens": 25,
        "output_tokens": 15,
        "cache_read_tokens": 5,
        "total_tokens": 45,
    }
    assert "feature.py" in (final["git_diff_stat"] or "")
    log_text = Path(final["log_path"]).read_text(encoding="utf-8")
    assert "[root-idle-guard]" in log_text


def test_root_agent_idle_guard_resets_on_progress(tmp_path: Path) -> None:
    """If agy emits new progress after root agent idle, the guard must reset and let it finish cleanly."""
    bus_dir = tmp_path / "bus_root_idle_recover"
    repo = tmp_path / "repo"
    repo.mkdir()

    recover_agy = tmp_path / "recover_idle_agy.py"
    recover_agy.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys, time\n"
        "print(json.dumps({'event': 'init', 'conversation_id': 'conv-recover-1'}), flush=True)\n"
        "print('root agent idle; waiting for 1 background task(s) to finish', file=sys.stderr, flush=True)\n"
        "time.sleep(0.4)\n"
        "print(json.dumps({'event': 'step_update', 'step_update': {'text_delta': 'background finished'}}), flush=True)\n"
        "time.sleep(0.4)\n"
        "print(json.dumps({'event': 'result', 'result': {'status': 'SUCCESS', 'text': 'all good'}}), flush=True)\n",
        encoding="utf-8",
    )
    recover_agy.chmod(0o755)

    t = db.enqueue_task(prompt="recover", cwd=str(repo), mode="accept-edits", bus_dir=bus_dir)
    cfg = WorkerConfig(
        bus_dir=bus_dir,
        agy_bin=str(recover_agy),
        poll_interval=0.05,
        task_timeout=15,
        idle_timeout=15,
        root_idle_timeout=2,
        notify=False,
    )
    worker = AgyBusWorker(cfg)
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None
    worker.execute_task(claimed)

    final = db.get_task(t["task_id"], bus_dir=bus_dir)
    assert final is not None
    assert final["status"] == "done"
    assert final["exit_code"] == 0
    assert final["conversation_id"] == "conv-recover-1"
    assert "all good" in (final["summary"] or "")


def test_is_readonly_shell_command_safety_matrix() -> None:
    """Verify conservative auto-read-only command classifier has zero false positives on mutating commands."""
    safe_commands = [
        "git status",
        "git status -sb",
        "git log -n 10 --oneline",
        "git diff --stat",
        "git show HEAD --stat",
        "git branch --list",
        "git branch -a",
        "git rev-parse HEAD",
        "git -C /tmp/repo status -sb",
        "gh pr checks 565",
        "gh pr view 565 --json statusCheckRollup",
        "gh issue list --state open",
        "gh run view 12345",
        "ls -la src/",
        "cat README.md | grep agy | wc -l",
        "head -n 20 file.txt && tail -n 10 file.txt",
        "rg -n 'TODO' src/",
        "sed -n '1,20p' README.md",
        "find src -name '*.py'",
        "git status 2>&1",
        "git status 2>/dev/null",
        "pwd && which python3",
    ]
    for cmd in safe_commands:
        assert mcp_server.is_readonly_shell_command(cmd) is True, f"Expected read-only: {cmd}"

    unsafe_commands = [
        "",
        "rm -rf tmp",
        "touch marker.txt",
        "git commit -m 'msg'",
        "git push origin main",
        "git checkout -b feat",
        "git branch -D old",
        "git branch -m a b",
        "git tag v1.0.0",
        "git remote add origin https://example.com",
        "git stash pop",
        "git status && git push",
        "gh pr merge 565",
        "gh pr create --title x",
        "gh issue close 1",
        "echo hi > out.txt",
        "cat a >> b",
        "sed -i '' 's/a/b/g' file.txt",
        "find . -delete",
        "find . -exec rm {} +",
        "pytest -q",
        "cargo test",
        "python3 script.py",
        "echo $(id)",
        "echo `id`",
        "(git status)",
        "git status &",
        "git status\ngit push",
        "ls -la > /tmp/list.txt",
    ]
    for cmd in unsafe_commands:
        assert mcp_server.is_readonly_shell_command(cmd) is False, f"Expected NOT read-only: {cmd}"


def test_run_host_command_auto_readonly_bypass_integration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default read_only=False auto-detects safe diagnostic commands and bypasses same-cwd mutex."""
    bus_dir = tmp_path / "bus_auto_ro"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)

    fake_agy = tmp_path / "fake_slow_agy.py"
    fake_agy.write_text(
        "#!/usr/bin/env python3\n"
        "import json, time\n"
        "time.sleep(0.9)\n"
        "print(json.dumps({'event': 'result', 'conversation_id': 'c-auto-ro', 'text': 'done'}), flush=True)\n",
        encoding="utf-8",
    )
    fake_agy.chmod(0o755)

    t_agy = mcp_server.enqueue_task(prompt="slow", cwd=str(repo), mode="accept-edits")
    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            agy_bin=str(fake_agy),
            poll_interval=0.05,
            max_workers=2,
            max_shell_workers=3,
            notify=False,
        )
    )
    thread = threading.Thread(target=worker.run_forever, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            cur = db.get_task(t_agy["task_id"], bus_dir=bus_dir)
            if cur and cur["status"] == "running":
                break
            time.sleep(0.02)
        assert db.get_task(t_agy["task_id"], bus_dir=bus_dir)["status"] == "running"

        # Enqueue mutating command (wait_seconds=0) and read-only git status (default read_only=False!)
        t_mut = asyncio.run(
            mcp_server.run_host_command(command="touch marker.txt", cwd=str(repo), wait_seconds=0)
        )
        t_diag = asyncio.run(
            mcp_server.run_host_command(command="git status -sb", cwd=str(repo), wait_seconds=5)
        )
        assert t_diag["status"] == "done"
        assert t_diag["mode"] == "plan"  # auto-promoted to read-only

        res = _wait_for_statuses(bus_dir, [t_agy["task_id"], t_mut["task_id"]], {"done", "failed"})
        s_agy = res[t_agy["task_id"]]
        s_mut = res[t_mut["task_id"]]
        s_diag = db.get_task(t_diag["task_id"], bus_dir=bus_dir)
        assert s_diag is not None
        assert s_diag["updated_at"] < s_agy["updated_at"]
        assert s_mut["started_at"] >= s_agy["updated_at"]
        assert (repo / "marker.txt").is_file()
    finally:
        worker.stop()
        thread.join(timeout=5)


def test_enqueue_task_slim_schema_extra_args_security_and_legacy_migration(tmp_path: Path) -> None:
    """Verify MCP schema has exact 8+1 params, extra_args enforces security/plan guards, and legacy DB migrates."""
    import sqlite3

    # 1. Verify stdio MCP tools/list exposes exactly the 8+1 parameters on enqueue_task
    bus_dir = tmp_path / "bus_slim_schema"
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
    assert proc.stdin is not None and proc.stdout is not None
    try:
        proc.stdin.write(json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}},
        }) + "\n")
        proc.stdin.flush()
        proc.stdout.readline()
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n")
        proc.stdin.flush()
        tools_resp = json.loads(proc.stdout.readline())
        enq_tool = next(t for t in tools_resp["result"]["tools"] if t["name"] == "enqueue_task")
        prop_names = set(enq_tool["inputSchema"]["properties"].keys())
        assert prop_names == {
            "prompt",
            "cwd",
            "mode",
            "model",
            "conversation_id",
            "timeout_seconds",
            "skip_permissions",
            "use_sandbox",
            "extra_args",
        }
    finally:
        proc.stdin.close()
        proc.terminate()
        proc.wait(timeout=5)

    # 2. extra_args security guard and plan-mode guard
    with pytest.raises(PermissionError, match="AGY_ALLOW_SKIP_PERMISSIONS"):
        build_agy_command(
            {"prompt": "x", "mode": "accept-edits", "extra_args": ["--dangerously-skip-permissions"]},
            "agy",
            allow_skip_permissions=False,
        )
    plan_cmd = build_agy_command(
        {"prompt": "x", "mode": "plan", "extra_args": ["--disable-slash-commands", "--effort", "high"]},
        "agy",
    )
    assert "--disable-slash-commands" not in plan_cmd
    assert "--effort" in plan_cmd and "high" in plan_cmd

    # 3. Legacy DB without extra_args column migrates cleanly
    legacy_dir = tmp_path / "bus_legacy_extra"
    legacy_dir.mkdir()
    (legacy_dir / "logs").mkdir()
    conn = sqlite3.connect(str(legacy_dir / "bus.db"))
    try:
        conn.execute(
            """
            CREATE TABLE tasks (
                id TEXT PRIMARY KEY,
                prompt TEXT NOT NULL,
                cwd TEXT NOT NULL,
                mode TEXT NOT NULL DEFAULT 'accept-edits',
                use_sandbox INTEGER NOT NULL DEFAULT 1,
                conversation_id TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                exit_code INTEGER,
                summary TEXT,
                log_path TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        conn.execute(
            "INSERT INTO tasks (id, prompt, cwd, log_path, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?);",
            ("old-1", "legacy", str(tmp_path), str(legacy_dir / "logs" / "old-1.log"), "2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"),
        )
        conn.commit()
    finally:
        conn.close()

    old_row = db.get_task("old-1", bus_dir=legacy_dir)
    assert old_row is not None
    assert old_row["extra_args"] == []
    new_enq = db.enqueue_task(prompt="new", cwd=str(tmp_path), extra_args=["--effort", "low"], bus_dir=legacy_dir)
    new_row = db.get_task(new_enq["task_id"], bus_dir=legacy_dir)
    assert new_row is not None and new_row["extra_args"] == ["--effort", "low"]


def test_truncate_git_diff_stat_preserves_summary_tail() -> None:
    from agy_bus.worker import MAX_GIT_DIFF_CHARS, truncate_git_diff_stat

    file_lines = [f" src/module_{i:02d}/very_long_filename_example.py | {i + 1} +++-" for i in range(30)]
    tail = " 30 files changed, 480 insertions(+), 120 deletions(-)"
    full = "\n".join(file_lines + [tail])
    assert len(full) > MAX_GIT_DIFF_CHARS

    truncated = truncate_git_diff_stat(full, MAX_GIT_DIFF_CHARS)
    assert len(truncated) <= MAX_GIT_DIFF_CHARS
    assert truncated.endswith(tail.strip())
    assert "...[truncated; see log_path for full diff]" in truncated
    assert "module_00" in truncated


def test_prune_tasks_enforces_max_tasks_cap(tmp_path: Path) -> None:
    bus_dir = tmp_path / "bus_prune_cap"
    repo = tmp_path / "repo"
    repo.mkdir()

    for i in range(6):
        t = db.enqueue_task(prompt=f"recent task {i}", cwd=str(repo), bus_dir=bus_dir)
        Path(t["log_path"]).write_text(f"log {i}\n", encoding="utf-8")
        db.complete_task(t["task_id"], "done", 0, f"ok {i}", bus_dir=bus_dir)

    # All 6 tasks are brand new (< 7 days), so only max_tasks=3 should prune the oldest 3.
    res = db.prune_tasks(keep_days=7, keep_min=2, max_tasks=3, bus_dir=bus_dir)
    assert res["deleted_tasks"] == 3
    assert res["deleted_logs"] == 3
    assert res["max_tasks"] == 3
    remaining = db.list_tasks(limit=20, bus_dir=bus_dir)
    assert len(remaining) == 3


def test_wait_pr_ci_readonly_detection_and_script_behavior(tmp_path: Path) -> None:
    # 1. Auto-readonly detection covers installed wait_pr_ci.sh directly and via bash/sh
    script_path = Path(__file__).resolve().parents[1] / "scripts" / "wait_pr_ci.sh"
    assert script_path.is_file()
    assert mcp_server.is_readonly_shell_command(f"{script_path} 580") is True
    assert mcp_server.is_readonly_shell_command(f"bash {script_path} 580 --interval 10") is True
    assert mcp_server.is_readonly_shell_command("bash /tmp/other.sh 580") is False

    # 2. Functional test of scripts/wait_pr_ci.sh with a mock `gh` CLI

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    state_file = tmp_path / "gh_calls.txt"
    mock_gh = bin_dir / "gh"
    mock_gh.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "mode = os.environ['MOCK_GH_MODE']\n"
        "sf = Path(os.environ['MOCK_GH_STATE'])\n"
        "n = int(sf.read_text()) if sf.exists() else 0\n"
        "n += 1\n"
        "sf.write_text(str(n))\n"
        "if mode == 'pending_then_pass':\n"
        "    if n == 1:\n"
        "        print(json.dumps([{'name': 'lint', 'bucket': 'pass', 'state': 'SUCCESS'}, {'name': 'test', 'bucket': 'pending', 'state': 'IN_PROGRESS'}]))\n"
        "        sys.exit(8)\n"
        "    print(json.dumps([{'name': 'lint', 'bucket': 'pass', 'state': 'SUCCESS'}, {'name': 'test', 'bucket': 'pass', 'state': 'SUCCESS'}]))\n"
        "    sys.exit(0)\n"
        "if mode == 'fail_fast':\n"
        "    print(json.dumps([{'name': 'lint', 'bucket': 'fail', 'state': 'FAILURE', 'link': 'https://example/1'}, {'name': 'test', 'bucket': 'pending', 'state': 'IN_PROGRESS'}]))\n"
        "    sys.exit(1)\n"
        "if mode == 'always_pending':\n"
        "    print(json.dumps([{'name': 'test', 'bucket': 'pending', 'state': 'IN_PROGRESS'}]))\n"
        "    sys.exit(8)\n",
        encoding="utf-8",
    )
    mock_gh.chmod(0o755)

    base_env = os.environ.copy()
    base_env["PATH"] = f"{bin_dir}:{base_env.get('PATH', '')}"
    base_env["MOCK_GH_STATE"] = str(state_file)

    # Case A: exit code 8 on poll 1 -> pass on poll 2
    state_file.unlink(missing_ok=True)
    env_a = {**base_env, "MOCK_GH_MODE": "pending_then_pass"}
    r_a = subprocess.run([str(script_path), "580", "--interval", "0", "--max-polls", "3"], env=env_a, capture_output=True, text=True)
    assert r_a.returncode == 0, r_a.stdout + r_a.stderr
    assert "PENDING" in r_a.stdout and "PASS" in r_a.stdout

    # Case B: fail-fast on first poll even when another check is still pending
    state_file.unlink(missing_ok=True)
    env_b = {**base_env, "MOCK_GH_MODE": "fail_fast"}
    r_b = subprocess.run([str(script_path), "580", "--interval", "0", "--max-polls", "5"], env=env_b, capture_output=True, text=True)
    assert r_b.returncode == 1
    assert "FAILED checks:" in r_b.stdout and "lint" in r_b.stdout
    assert int(state_file.read_text()) == 1

    # Case C: timeout returns 124 after max-polls
    state_file.unlink(missing_ok=True)
    env_c = {**base_env, "MOCK_GH_MODE": "always_pending"}
    r_c = subprocess.run([str(script_path), "580", "--interval", "0", "--max-polls", "2"], env=env_c, capture_output=True, text=True)
    assert r_c.returncode == 124
    assert int(state_file.read_text()) == 2


def test_install_sh_build_worker_path_and_plist_template(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parents[1]
    install_sh = root / "install.sh"
    plist_tpl = root / "scripts" / "com.local.agy-bus.worker.plist.example"

    # 1. install.sh passes bash syntax check and template uses __WORKER_PATH__
    syntax = subprocess.run(["bash", "-n", str(install_sh)], capture_output=True, text=True)
    assert syntax.returncode == 0, syntax.stderr
    assert "__WORKER_PATH__" in plist_tpl.read_text(encoding="utf-8")

    # 2. Extract and run build_worker_path() in an isolated fake HOME with pnpm + .local/bin
    fake_home = tmp_path / "fake_home"
    (fake_home / "Library" / "pnpm" / "bin").mkdir(parents=True)
    (fake_home / ".local" / "bin").mkdir(parents=True)
    (fake_home / ".zprofile").write_text('export PATH="/custom/zsh/bin:$PATH"\n', encoding="utf-8")

    func_lines: list[str] = []
    in_func = False
    for line in install_sh.read_text(encoding="utf-8").splitlines():
        if line.startswith("build_worker_path() {"):
            in_func = True
        if in_func:
            func_lines.append(line)
            if line == "}":
                break
    assert func_lines, "build_worker_path() not found in install.sh"

    env = os.environ.copy()
    env["HOME"] = str(fake_home)
    env["PATH"] = "/usr/bin:/bin:/opt/homebrew/bin:./relative_ignored"
    proc = subprocess.run(
        ["bash", "-c", "\n".join(func_lines) + "\nbuild_worker_path"],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    entries = proc.stdout.strip().split(":")
    assert len(entries) == len(set(entries)), f"Duplicate PATH entries: {entries}"
    assert "./relative_ignored" not in entries
    assert str(fake_home / "Library" / "pnpm" / "bin") in entries
    assert str(fake_home / ".local" / "bin") in entries
    assert "/opt/homebrew/bin" in entries
    if Path("/bin/zsh").exists():
        assert "/custom/zsh/bin" in entries


def test_wait_pr_ci_multi_pr_and_default_max_polls(tmp_path: Path) -> None:
    script_path = Path(__file__).resolve().parents[1] / "scripts" / "wait_pr_ci.sh"
    script_text = script_path.read_text(encoding="utf-8")
    assert "MAX_POLLS=36" in script_text

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    state_file = tmp_path / "gh_multi_state.json"
    mock_gh = bin_dir / "gh"
    mock_gh.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "mode = os.environ['MOCK_GH_MODE']\n"
        "sf = Path(os.environ['MOCK_GH_STATE'])\n"
        "pr = sys.argv[3]\n"
        "counts = json.loads(sf.read_text()) if sf.exists() else {}\n"
        "counts[pr] = counts.get(pr, 0) + 1\n"
        "sf.write_text(json.dumps(counts))\n"
        "if mode == 'multi_pass':\n"
        "    # PR 601 passes on poll 1; PR 602 passes on poll 2 (PR 601 must not be re-polled)\n"
        "    if pr == '601':\n"
        "        print(json.dumps([{'name': 'ci', 'bucket': 'pass', 'state': 'SUCCESS'}]))\n"
        "        sys.exit(0)\n"
        "    if counts[pr] == 1:\n"
        "        print(json.dumps([{'name': 'ci', 'bucket': 'pending', 'state': 'IN_PROGRESS'}]))\n"
        "        sys.exit(8)\n"
        "    print(json.dumps([{'name': 'ci', 'bucket': 'pass', 'state': 'SUCCESS'}]))\n"
        "    sys.exit(0)\n"
        "if mode == 'multi_fail_fast':\n"
        "    if pr == '601':\n"
        "        print(json.dumps([{'name': 'ci', 'bucket': 'pending', 'state': 'IN_PROGRESS'}]))\n"
        "        sys.exit(8)\n"
        "    print(json.dumps([{'name': 'build', 'bucket': 'fail', 'state': 'FAILURE'}]))\n"
        "    sys.exit(1)\n"
        "if mode == 'multi_timeout':\n"
        "    print(json.dumps([{'name': 'e2e', 'bucket': 'pending', 'state': 'IN_PROGRESS'}]))\n"
        "    sys.exit(8)\n",
        encoding="utf-8",
    )
    mock_gh.chmod(0o755)

    base_env = os.environ.copy()
    base_env["PATH"] = f"{bin_dir}:{base_env.get('PATH', '')}"
    base_env["MOCK_GH_STATE"] = str(state_file)

    # Multi-PR pass with comma + positional args, skipping already-passed PR on poll 2
    state_file.unlink(missing_ok=True)
    r_pass = subprocess.run(
        [str(script_path), "601,602", "--interval", "0", "--max-polls", "3"],
        env={**base_env, "MOCK_GH_MODE": "multi_pass"},
        capture_output=True,
        text=True,
    )
    assert r_pass.returncode == 0, r_pass.stdout + r_pass.stderr
    assert "ALL PASS: PR #601 #602" in r_pass.stdout
    counts = json.loads(state_file.read_text())
    assert counts == {"601": 1, "602": 2}

    # Multi-PR fail-fast exits immediately with failing PR tag
    state_file.unlink(missing_ok=True)
    r_fail = subprocess.run(
        [str(script_path), "601", "602", "--interval", "0", "--max-polls", "5"],
        env={**base_env, "MOCK_GH_MODE": "multi_fail_fast"},
        capture_output=True,
        text=True,
    )
    assert r_fail.returncode == 1
    assert "FAILED checks (PR #602):" in r_fail.stdout

    # Multi-PR timeout reports remaining pending summary on stderr
    state_file.unlink(missing_ok=True)
    r_to = subprocess.run(
        [str(script_path), "--pr", "601", "--pr", "602", "--interval", "0", "--max-polls", "2"],
        env={**base_env, "MOCK_GH_MODE": "multi_timeout"},
        capture_output=True,
        text=True,
    )
    assert r_to.returncode == 124
    assert "PR #601: e2e" in r_to.stderr and "PR #602: e2e" in r_to.stderr


def test_task_log_size_circuit_breaker_and_shell_summary_header(tmp_path: Path) -> None:
    from agy_bus.worker import format_shell_summary

    # 1. format_shell_summary keeps leading header + trailing error stack when truncated
    noisy_out = ("ok line\n" * 1000) + "FATAL: root cause at line 99"
    summary = format_shell_summary("Command exited with code 101.", noisy_out, max_chars=300)
    assert len(summary) <= 300
    assert summary.startswith("Command exited with code 101.\n")
    assert "...[truncated; showing tail;" in summary
    assert "FATAL: root cause at line 99" in summary

    # 2. Per-task log size circuit breaker caps stream output while keeping RESULT footer
    bus_dir = tmp_path / "bus_log_cap"
    repo = tmp_path / "repo"
    repo.mkdir()
    db.init_db(bus_dir)

    t = db.enqueue_task(
        prompt=f"{sys.executable} -c \"for i in range(400): print('X' * 40, i)\"",
        cwd=str(repo),
        mode="plan",
        kind="shell",
        bus_dir=bus_dir,
    )
    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            poll_interval=0.05,
            task_log_max_bytes=1024,
            notify=False,
        )
    )
    claimed = db.claim_next_task(bus_dir=bus_dir)
    assert claimed is not None
    worker.execute_task(claimed)

    done = db.get_task(t["task_id"], bus_dir=bus_dir)
    assert done is not None and done["status"] == "done"
    log_path = Path(done["log_path"])
    log_text = log_path.read_text(encoding="utf-8")
    assert "...[log output truncated at 1024 bytes;" in log_text
    assert "--- RESULT ---" in log_text
    assert "log_truncated: true (max_bytes=1024, omitted_lines=" in log_text
    assert log_path.stat().st_size < 4096


def test_finished_task_log_level_and_prune_triggers(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import logging
    from agy_bus.worker import (
        DEFAULT_PRUNE_EVERY_N_TASKS,
        DEFAULT_PRUNE_INTERVAL,
        finished_task_log_level,
    )

    # 1. Log level classification matrix
    assert finished_task_log_level("shell", "done", 0) == logging.INFO
    assert finished_task_log_level("shell", "failed", 1) == logging.INFO
    assert finished_task_log_level("shell", "failed", 101) == logging.INFO
    assert finished_task_log_level("shell", "failed", 8) == logging.INFO
    assert finished_task_log_level("shell", "cancelled", -15) == logging.INFO
    assert finished_task_log_level("shell", "failed", 124) == logging.WARNING
    assert finished_task_log_level("shell", "failed", -1) == logging.WARNING
    assert finished_task_log_level("agy", "failed", 1) == logging.WARNING
    assert finished_task_log_level("agy", "done", 0) == logging.INFO

    # 2. Prune defaults & count-based trigger before interval elapses
    assert DEFAULT_PRUNE_INTERVAL == 21600.0
    assert DEFAULT_PRUNE_EVERY_N_TASKS == 100
    monkeypatch.setenv("AGY_PRUNE_INTERVAL", "3600")
    monkeypatch.setenv("AGY_PRUNE_EVERY_N_TASKS", "50")
    monkeypatch.setenv("AGY_TASK_LOG_MAX_BYTES", "1048576")
    cfg_env = WorkerConfig.from_env()
    assert cfg_env.prune_interval == 3600.0
    assert cfg_env.prune_every_n_tasks == 50
    assert cfg_env.task_log_max_bytes == 1048576

    bus_dir = tmp_path / "bus_prune_count"
    repo = tmp_path / "repo"
    repo.mkdir()
    db.init_db(bus_dir)
    for i in range(4):
        t = db.enqueue_task(prompt=f"echo {i}", cwd=str(repo), kind="shell", bus_dir=bus_dir)
        db.complete_task(t["task_id"], "done", 0, "ok", bus_dir=bus_dir)

    worker = AgyBusWorker(
        WorkerConfig(
            bus_dir=bus_dir,
            prune_interval=99999.0,
            prune_every_n_tasks=2,
            retention_days=7,
            retention_min=1,
            retention_max=2,
            notify=False,
        )
    )
    worker._last_prune_ts = time.monotonic()
    worker._tasks_since_prune = 1
    worker._prune_if_needed()
    assert len(db.list_tasks(limit=10, bus_dir=bus_dir)) == 4

    worker._tasks_since_prune = 2
    worker._prune_if_needed()
    assert len(db.list_tasks(limit=10, bus_dir=bus_dir)) == 2
    assert worker._tasks_since_prune == 0


def test_wait_pr_ci_delay_workflow_and_run_modes(tmp_path: Path) -> None:
    script_path = Path(__file__).resolve().parents[1] / "scripts" / "wait_pr_ci.sh"
    assert db.is_readonly_shell_command(f"{script_path} 155 --delay 5") is True
    assert db.is_readonly_shell_command(f"{script_path} --run 50635387684 --delay 3") is True
    assert db.is_readonly_shell_command(f"{script_path} --workflow release.yml --repo owner/repo") is True

    # Invalid / conflicting args must exit 2 without invoking gh
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    gh_called = tmp_path / "gh_called"
    mock_gh = fake_bin / "gh"
    mock_gh.write_text(
        f"""#!/usr/bin/env bash
touch "{gh_called}"
echo "unexpected gh call" >&2
exit 99
""",
        encoding="utf-8",
    )
    mock_gh.chmod(0o755)
    env = os.environ.copy()
    env["PATH"] = f"{fake_bin}:{env.get('PATH', '')}"

    for bad_args in (
        ["--delay"],
        ["--delay", "-1"],
        ["--delay", "abc"],
        ["--run"],
        ["--run", "0"],
        ["--workflow"],
        ["--repo"],
        ["155", "--run", "1001"],
        ["--run", "1001", "--workflow", "ci.yml"],
    ):
        res = subprocess.run(
            ["/bin/bash", str(script_path), *bad_args],
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert res.returncode == 2, f"bad_args={bad_args} got rc={res.returncode} stderr={res.stderr}"
    assert not gh_called.exists()

    # Functional test for --run (pending -> pass), --run (job fail-fast), and --workflow + --repo
    state_file = tmp_path / "run_state"
    mock_gh.write_text(
        f"""#!/usr/bin/env bash
count=0
if [[ -f "{state_file}" ]]; then
  count=$(cat "{state_file}")
fi
count=$((count + 1))
echo "$count" > "{state_file}"

if [[ "$1" == "run" && "$2" == "list" ]]; then
  echo '[{{"databaseId": 7777, "status": "in_progress", "conclusion": "", "name": "Release", "url": "https://example/run/7777"}}]'
  exit 0
fi

if [[ "$1" == "run" && "$2" == "view" ]]; then
  rid="$3"
  if [[ "$rid" == "8888" ]]; then
    echo '{{"status": "in_progress", "conclusion": "", "name": "CI", "url": "https://example/run/8888", "jobs": [{{"name": "test", "status": "completed", "conclusion": "failure", "url": "https://example/job/1"}}]}}'
    exit 0
  fi
  if [[ "$count" -le 2 ]]; then
    echo '{{"status": "in_progress", "conclusion": "", "name": "Release", "url": "https://example/run/7777", "jobs": [{{"name": "build", "status": "in_progress", "conclusion": ""}}]}}'
    exit 0
  fi
  echo '{{"status": "completed", "conclusion": "success", "name": "Release", "url": "https://example/run/7777", "jobs": [{{"name": "build", "status": "completed", "conclusion": "success"}}]}}'
  exit 0
fi
exit 1
""",
        encoding="utf-8",
    )
    mock_gh.chmod(0o755)

    # 1. --workflow resolves run 7777, polls pending then pass
    res_wf = subprocess.run(
        [
            "/bin/bash",
            str(script_path),
            "--workflow",
            "release.yml",
            "--repo",
            "owner/repo",
            "--delay",
            "0",
            "--interval",
            "0",
            "--max-polls",
            "5",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert res_wf.returncode == 0, res_wf.stdout + res_wf.stderr
    assert "Resolved workflow 'release.yml' -> run 7777" in res_wf.stdout
    assert "PASS: Release (success)" in res_wf.stdout

    # 2. --run 8888 fails fast when a job fails even while run is still in_progress
    res_fail = subprocess.run(
        [
            "/bin/bash",
            str(script_path),
            "--run",
            "8888",
            "--interval",
            "0",
            "--max-polls",
            "5",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert res_fail.returncode == 1
    assert "FAILED run 8888: test (failure)" in res_fail.stdout


def test_get_task_status_log_slice_pagination_and_security(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bus_dir = tmp_path / "bus_slice"
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.setenv("AGY_BUS_DIR", str(bus_dir))
    db.init_db(bus_dir)

    t = db.enqueue_task(prompt="echo test", cwd=str(repo), kind="shell", bus_dir=bus_dir)
    tid = t["task_id"]
    db.complete_task(tid, "done", 0, "ok", bus_dir=bus_dir)

    log_file = db.get_trusted_task_log_path(tid, bus_dir=bus_dir)
    log_file.write_text("".join(f"line-{i:02d}\n" for i in range(1, 13)), encoding="utf-8")

    # Page 1: lines 1..5
    r1 = asyncio.run(mcp_server.get_task_status(tid, log_start_line=1, log_limit_lines=5))
    assert r1["log_slice"] == "line-01\nline-02\nline-03\nline-04\nline-05\n"
    assert r1["log_slice_meta"] == {
        "start_line": 1,
        "end_line": 5,
        "returned_lines": 5,
        "total_lines": 12,
        "has_more": True,
    }

    # Page 2: lines 6..12
    r2 = asyncio.run(mcp_server.get_task_status(tid, log_start_line=6, log_limit_lines=10))
    assert r2["log_slice"].startswith("line-06\n")
    assert r2["log_slice"].endswith("line-12\n")
    assert r2["log_slice_meta"] == {
        "start_line": 6,
        "end_line": 12,
        "returned_lines": 7,
        "total_lines": 12,
        "has_more": False,
    }

    # Past EOF
    r3 = asyncio.run(mcp_server.get_task_status(tid, log_start_line=99, log_limit_lines=10))
    assert r3["log_slice"] == ""
    assert r3["log_slice_meta"]["returned_lines"] == 0
    assert r3["log_slice_meta"]["has_more"] is False

    # Symlink refusal (A5 invariant)
    secret = tmp_path / "secret.txt"
    secret.write_text("TOP_SECRET\n", encoding="utf-8")
    log_file.unlink()
    log_file.symlink_to(secret)
    r_sym = asyncio.run(mcp_server.get_task_status(tid, log_start_line=1, log_limit_lines=5))
    assert "TOP_SECRET" not in r_sym["log_slice"]
    assert "refused untrusted log file" in r_sym["log_slice"]

    # Char cap protection
    log_file.unlink()
    log_file.write_text(("A" * 1000 + "\n") * 50, encoding="utf-8")
    r_cap = asyncio.run(mcp_server.get_task_status(tid, log_start_line=1, log_limit_lines=50))
    assert len(r_cap["log_slice"]) <= mcp_server.LOG_SLICE_MAX_CHARS
    assert r_cap["log_slice_meta"]["truncated_chars"] is True
    assert r_cap["log_slice_meta"]["has_more"] is True



