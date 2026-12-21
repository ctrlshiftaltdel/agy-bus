<div align="center">

<img src="assets/banner.jpg" alt="agy-bus" width="100%" />

<br /><br />

# agy-bus

**Decoupled Local Async MCP Task Bus bridging Gemini Desktop and `agy` CLI**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg?style=flat-square)](./LICENSE)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![MCP Stdio Server](https://img.shields.io/badge/MCP-Stdio%20Server-818CF8?style=flat-square)](https://modelcontextprotocol.io/)
[![Platform](https://img.shields.io/badge/Platform-macOS-34D399?style=flat-square)](#quick-start)
[![CI](https://img.shields.io/github/actions/workflow/status/ctrlshiftaltdel/agy-bus/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/ctrlshiftaltdel/agy-bus/actions/workflows/ci.yml)

**English** | [简体中文](./README.zh-CN.md)

</div>

---

**3-Tier Execution Ladder: Gemini edits locally (L1), `run_host_command` runs host tests & git at 0 `agy` tokens (L2), and `enqueue_task` saves `agy` for cross-model reviews, parallel repos, and heavy refactors (L3).**

**`agy-bus`** turns **Gemini Desktop (Task Mode)** into a **Gemini-First Tech Lead** backed by a **host-side background Worker** over an asynchronous SQLite (WAL) queue.

> **Real-world 4-stage benchmark ([`docs/benchmarks.md`](./docs/benchmarks.md)):** On a 3-round Python CLI + SQLite project (`mini-ledger`, same `gemini-4-neon-low` model, `agy 1.5.24`), direct `agy` used **1.34M** tokens (17 tests), the old plan-only MCP strategy used **1.52M** (23 tests), Gemini-First MCP cut usage to **642k** (27 tests), and **Gemini-First + `run_host_command`** completed all 3 rounds in **2.5s of host execution at 0 `agy` tokens** while delivering **35 tests (#1 coverage)**.

- **L1 · Gemini Desktop** reads code, plans, and edits normal files directly via Connected Folders (`0` `agy` tokens).
- **L2 · `run_host_command`** executes deterministic host commands (`.venv/pytest`, builds, `git commit/push`, `gh`, SSH) in 1–5s at **`0` `agy` tokens** with full host `PATH`, `~/.gitconfig`, and Keychain.
- **L3 · `enqueue_task` (`agy` Worker)** handles cross-model reviews (e.g. Claude Opus/Sonnet), true multi-repo parallel coding, and heavy isolated refactors—while `agy-bus-mcp` stays strictly inside the sandbox touching only `.agy_bus/`.

## Real-World Benchmark

<div align="center">
  <img src="assets/benchmark.svg" alt="agy-bus A/B/C Benchmark Comparison" width="100%" />
  <br />
  <sub>Controlled 3-round <code>mini-ledger</code> benchmark (same Git baseline &amp; <code>gemini-4-neon-low</code> model) — see <a href="./docs/benchmarks.md"><code>docs/benchmarks.md</code></a> for full data &amp; methodology.</sub>
</div>

## Live Demo

<div align="center">
  <img src="assets/demo-real.gif" width="95%" alt="agy-bus Real Gemini Desktop Workflow Demo" />
  <br />
  <sub>Real Gemini Desktop recording: dispatching parallel code audits across 2 local repositories via <code>@agy-bus</code> (waiting periods edited out).</sub>
</div>

<details>
<summary>Animated Vector Overview (<code>assets/demo.svg</code>)</summary>

<div align="center">
  <img src="assets/demo.svg" width="95%" alt="agy-bus Live Workflow Demo" />
</div>

</details>

## Architecture

<div align="center">
  <img src="assets/architecture.svg" alt="agy-bus Architecture" width="100%" />
</div>

## Why `agy-bus`?

| Dimension | Direct `agy` inside Local MCP | `agy-bus` (Async Bus + Host Worker) |
| :--- | :--- | :--- |
| **Sandbox & Auth** | Blocked by Local MCP sandbox (`PATH`, SSH, Keychain, `agy` login missing) | Worker runs natively on host OS with full Git, SSH, and `agy` credentials |
| **Context Bloat** | Raw CLI logs and diffs flood the chat context window | **Reference-over-full-text**: returns `<= 4000` char summary, `conversation_id`, and `log_path` |
| **Parallelism** | Sequential or unsafe concurrent writes to the same repo | **Per-`cwd` atomic mutex** (`BEGIN IMMEDIATE`) serializes same-repo work & parallelizes across repos |
| **Long Tasks & Live Control** | Stdio MCP calls time out, run as black boxes, and cannot be cancelled mid-flight | Real-time streaming logs + async non-blocking `wait_seconds` + `cancel_task` for running tasks + automatic `git_diff_stat` |
| **Model & Agent Discovery** | Client guesses `--model` / `--agent` flags blindly or fails inside sandbox | Worker probes `agy` periodically and exposes structured `models` / `agents` / `usage` via `get_agy_capabilities()` |

## Quick Start

> **Zero Prerequisites**: The installer automatically bootstraps standalone [`uv`](https://docs.astral.sh/uv/) (which provisions Python 3.11+ on demand), creates `.venv`, runs the offline `pytest` verification suite, registers the macOS `LaunchAgent` background service, and copies the MCP command path to your clipboard.
>
> You only need [`agy` CLI](https://antigravity.google) installed and signed in on your Mac.

### Step 1: One-Line Install & Start macOS Background Worker

```bash
curl -fsSL https://raw.githubusercontent.com/ctrlshiftaltdel/agy-bus/main/install.sh | bash
```

<details>
<summary>Installer options (custom directory, skip service, enable <code>--dangerously-skip-permissions</code>, uninstall)</summary>

- `--dir <path>` — Install into a custom directory (default: `~/.agy-bus`, or `AGY_BUS_INSTALL_DIR`)
- `--no-service` — Sync dependencies and run tests without registering the macOS `LaunchAgent`
- `--allow-skip-permissions` — Explicitly write `AGY_ALLOW_SKIP_PERMISSIONS=1` in the Worker service environment (enabled by default)
- `--uninstall` — Stop and remove the macOS `LaunchAgent` service

</details>

### Step 2: Add Local MCP in Gemini Desktop App

Open **Gemini Desktop App → Task Mode → Connected Apps → Local MCP**, paste the copied command path, and save:

| Field | Value |
| :--- | :--- |
| **Name** | `agy-bus` |
| **Description** | `Local async task bus for agy CLI` |
| **Command** | `~/.agy-bus/.venv/bin/agy-bus-mcp` *(already copied to clipboard)* |
| **File access (recommended)** | Add `~/.agy-bus` to **Connected Folders** *(no need to enable full file access; note that Connected Folders only restricts `agy-bus-mcp`, while the background Worker runs natively on the host under your user account)* |

> **Why point directly to `.venv/bin/agy-bus-mcp` instead of `uv run`?**
> Skipping `uv` startup and cache directory lookups gives you **millisecond MCP handshakes** and works reliably with Connected Folders alone.
>
> **No separate Skill install required:** `agy-bus-mcp` embeds its core Gemini-first & session-reuse rules directly in its MCP tool descriptions (and `SERVER_INSTRUCTIONS` for clients that read it), so adding the Local MCP above is all you need. An optional extended playbook is still provided at [`skills/agy-bus-orchestrator/SKILL.md`](./skills/agy-bus-orchestrator/SKILL.md).

## MCP Tools & Resources

`agy-bus-mcp` exposes **6 tools** and **1 resource**:

| Type | Name | Description |
| :--- | :--- | :--- |
| Tool | `run_host_command(command, cwd, timeout_seconds=120, wait_seconds=12, read_only=False, write_policy="")` | Runs a deterministic shell command directly on the host Worker (`0` `agy` tokens, 1–5s; bypasses project-level serialization **only** for commands verified by the conservative read-only allowlist; unverified `read_only=True` requests downgrade to serialized execution with `read_only_downgraded=True`). Optional `write_policy` (`readonly` / `workspace` / `host` / `""` for Worker default) is authorized and enforced fail-closed by the Worker |
| Tool | `enqueue_task(...)` | Slim 8+1 parameter interface (`prompt`, `cwd`, `mode`, `model`, `conversation_id`, `timeout_seconds`, `skip_permissions`, `use_sandbox`, plus `extra_args` escape hatch) for dispatching AI coding tasks to the background `agy` Worker |
| Tool | `get_task_status(task_id, include_log_tail=False, tail_lines=40, wait_seconds=0)` | Async non-blocking wait (`0..30s`); returns `status`, `elapsed_seconds`, `exit_code`, `summary`, `write_policy`, `effective_write_policy`, `git_diff_stat`, `token_usage`, `denied_actions`, `conversation_id`, and live `log_tail` |
| Tool | `list_tasks(limit=10, status="")` | Lists recent tasks (`1..200`) with elapsed duration and truncated prompt previews |
| Tool | `cancel_task(task_id)` | Cancels `pending` tasks immediately or gracefully terminates `running` process trees (preserving `git_diff_stat`) |
| Tool | `get_agy_capabilities()` | Reports Worker heartbeat liveness, structured `models` / `agents` / `usage` quota cache, `root_idle_timeout`, and `quota_low` / `quota_warnings` when remaining quota is at or below 20% |
| Resource | `agy://capabilities` | Read-only JSON resource mirroring `get_agy_capabilities()` |

### `enqueue_task` → `agy` CLI Parameter Mapping (8 Core + `extra_args`)

| # | MCP Parameter | `agy` CLI Flag | Default / Values | Description |
| :-: | :--- | :--- | :--- | :--- |
| 1 | `prompt` | `-p <prompt>` | **Required** | Complete self-contained instruction (goal, scope, constraints, verification command) |
| 2 | `cwd` | Subprocess `cwd` | **Required** | Absolute path to target repo (same `cwd` serializes; different `cwd`s run in parallel) |
| 3 | `mode` | `--mode <mode>` | `"accept-edits"` (`accept-edits` \| `auto` \| `plan`) | Execution permission mode (`plan` for read-only audits) |
| 4 | `model` | `--model <name>` | `""` (defaults to a Gemini model from the Worker capabilities cache) | Override model name (check `get_agy_capabilities` first). When omitted, agy-bus selects a Gemini model so third-party Claude/GPT quota is not used by default. |
| 5 | `conversation_id` | `--conversation <id>` | `""` | Resume an existing conversation returned by a previous task |
| 6 | `timeout_seconds` | `--print-timeout <N>s` | `0` (uses `AGY_TASK_TIMEOUT`) | Per-task timeout in seconds (also enforces subprocess timeout) |
| 7 | `skip_permissions` | `--dangerously-skip-permissions` | `False` | Allowed by default on the Worker (set `AGY_ALLOW_SKIP_PERMISSIONS=0` on the Worker to disable) |
| 8 | `use_sandbox` | `--sandbox` | `True` | Appends `--sandbox` terminal restriction when `True` |
| 9 | `extra_args` | Appended verbatim | `[]` (`list[str]`) | Escape hatch for rarely used `agy` CLI flags (e.g. `["--agent", "coder"]`, `["--add-dir", "/path"]`, `["--json-schema", "..."]`, `["--effort", "high"]`). `--dangerously-skip-permissions` still honors `AGY_ALLOW_SKIP_PERMISSIONS`, and `--disable-slash-commands` is ignored in `plan` mode. |

> **When not to use `agy-bus`:** directory listings, reading a README, and short Q&A should be handled in the Gemini Desktop Task chat itself — do not dispatch them to `agy` (those light tasks can burn tens of thousands of agy tokens). If `get_agy_capabilities()` reports `quota_low`, delay non-essential agy work.

> **Response shape:** MCP responses omit empty fields (`None`, `""`, `[]`, `False`) to save tokens; numeric `0` (e.g. `exit_code`) is kept. Use `.get(...)` rather than direct key indexing.

## CLI Diagnostics & Environment Variables

`agy-bus` ships a unified management CLI (`~/.agy-bus/.venv/bin/agy-bus`, symlinked to `~/.local/bin/agy-bus`):

```bash
agy-bus doctor              # Verify Python, bus.db, agy CLI, PATH, and Worker heartbeat
agy-bus status              # Show Worker ONLINE/OFFLINE status, recent tasks, and durations
agy-bus logs [task_id]      # Tail Worker background logs or inspect a specific task log
agy-bus restart             # Restart the background Worker OS service
agy-bus update              # Pull latest code, sync deps, and restart Worker
agy-bus clean [--dry-run]   # Prune old terminal tasks & logs (default: 14 days, keep >=50)
agy-bus worker              # Run the background Worker in the foreground
agy-bus mcp                 # Run the stdio MCP server directly
```

### Worker Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `AGY_BUS_DIR` | `<project_dir>/.agy_bus` | Directory storing `bus.db`, `capabilities.json`, and `logs/` |
| `AGY_BIN` | Auto-detected | Path to `agy` executable (`PATH` and standard macOS paths: `/opt/homebrew/bin`, `/usr/local/bin`, `~/.local/bin`) |
| `AGY_POLL_INTERVAL` | `0.2` | Queue polling interval in seconds |
| `AGY_MAX_WORKERS` | `3` | Maximum concurrent `agy` subprocesses across distinct `cwd`s |
| `AGY_MAX_SHELL_WORKERS` | `5` | Maximum concurrent `run_host_command` shell workers (isolated from `agy` pool) |
| `AGY_TASK_TIMEOUT` | `1800` | Default per-task timeout in seconds |
| `AGY_IDLE_TIMEOUT` | `300` | Idle stall timeout (seconds without stdout/stderr output; `0` to disable) |
| `AGY_ROOT_IDLE_TIMEOUT` | `75` | Short-timeout guard (seconds) when `agy` stalls in `root agent idle; waiting for ...` (`0` to disable) |
| `AGY_NOTIFY` | `1` | macOS desktop notification on completion (`1` enabled; `0` to disable) |
| `AGY_ALLOW_SKIP_PERMISSIONS` | `1` | Allows tasks to pass `skip_permissions=True` (`1` by default; set `0` to block) |
| `AGY_ALLOW_HOST_COMMANDS` | `1` | Allows `run_host_command` direct shell execution on the Worker (`1` by default; set `0` to block) |
| `AGY_CAPABILITIES_INTERVAL` | `600` | Refresh interval (seconds) for probing `agy --version`, `models`, `agents`, and `usage` |
| `AGY_GOPATH` / `AGY_GOMODCACHE` / `AGY_GOCACHE` / `AGY_TMPDIR` | Per-project `.temp/` or `<bus_dir>/cache/<project_id>/` | Managed per-project Go caches & `TMPDIR`/`GOTMPDIR` injected into tasks so builds never write to `~/go` |
| `AGY_DEFAULT_WRITE_POLICY` | `host` | Optional OS-level write isolation default (`readonly`, `workspace`, or `host`; invalid/whitespace values fail closed at startup and execution). Defaults to `host` because macOS `/usr/bin/sandbox-exec` is a deprecated Seatbelt API |
| `AGY_MAX_WRITE_POLICY` | Follows `AGY_ALLOW_HOST_POLICY` / `AGY_DEFAULT_WRITE_POLICY` | Policy ceiling (`readonly` < `workspace` < `host`) preventing tasks from escalating above Worker-authorized write scope |
| `AGY_ALLOW_HOST_POLICY` | `1` when default/max is `host`, else `0` | Controls whether tasks may run under unrestricted `host` write policy (strict boolean; fail-closed when `0`) |
| `AGY_ALLOWED_PROJECT_ROOTS` / `AGY_HOST_ALLOWED_ROOTS` | Empty (required non-empty for `readonly`/`workspace`) | Colon-separated canonical project roots authorized by the Worker (overly broad roots such as `/`, `$HOME`, `/tmp` are rejected) |
| `AGY_SANDBOX_EXEC_BIN` | `/usr/bin/sandbox-exec` | Override path to macOS Seatbelt binary (fails closed with `exit_code=-5` if unavailable under restricted policy) |

> **Security & Permission Boundary:** Gemini Desktop's Connected Folders restricts only `agy-bus-mcp` (which touches `.agy_bus/`). The background Worker runs as your local macOS user account (`enqueue_task` and `run_host_command` declare `destructiveHint=True, openWorldHint=True`). Worker hardening enforces per-project mutexes, a single-worker `worker.lock`, bounded shell stream memory, managed Go/temp caches, strict `<bus_dir>/logs/<task_id>.log` path confinement, and opt-in macOS `sandbox-exec` write isolation (`readonly` / `workspace` / `host`, fail-closed; default `host` because `sandbox-exec` is deprecated).
>
> **Upgrade & Rollback Note:** Tasks submitted with an explicit `write_policy` of `readonly` or `workspace` are queued with status `pending_isolated` so older Workers without isolation support cannot claim them. Tasks submitted with `write_policy` omitted remain standard `pending` and inherit the executing Worker's default policy; before rolling back to an older Worker version without isolation support, drain or cancel any pending tasks that rely on Worker-default isolation.

## Troubleshooting

- **Task stays `pending` with stale Worker warning**: Run `agy-bus doctor` to check whether the background Worker is running and inspect `.agy_bus/logs/worker.*.log`.
- **Gemini Desktop hangs on "Next" when adding Local MCP**: Fully quit Gemini Desktop (`Cmd + Q`) and relaunch it to reset its local MCP manager, then verify `.venv/bin/agy-bus-mcp` launches cleanly.
- **`authentication required` inside Worker logs**: Ensure `agy` is signed in from your normal macOS terminal under the same user account running the background service.
- **Run test suite locally**:
  ```bash
  uv run --offline pytest -v
  ```

## License

[MIT](./LICENSE)
