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
| **Context Bloat** | Raw CLI logs and diffs flood the chat context window | **Reference-over-full-text**: returns `<= 1500` char summary, `conversation_id`, and `log_path` |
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
| **Allow full file access** | **Checked** *(or add `~/.agy-bus` to Connected Folders instead)* |

> **Why point directly to `.venv/bin/agy-bus-mcp` instead of `uv run`?**
> Skipping `uv` startup and cache directory lookups gives you **millisecond MCP handshakes** and works reliably even without Full File Access.
>
> **No separate Skill install required:** `agy-bus-mcp` embeds its core Gemini-first & session-reuse rules directly in its MCP tool descriptions (and `SERVER_INSTRUCTIONS` for clients that read it), so adding the Local MCP above is all you need. An optional extended playbook is still provided at [`skills/agy-bus-orchestrator/SKILL.md`](./skills/agy-bus-orchestrator/SKILL.md).

## MCP Tools & Resources

`agy-bus-mcp` exposes **6 tools** and **1 resource**:

| Type | Name | Description |
| :--- | :--- | :--- |
| Tool | `run_host_command(command, cwd, timeout_seconds=120, wait_seconds=12)` | Runs a deterministic shell command directly on the host Worker (`0` `agy` tokens, 1–5s; ideal for `pytest`, builds, `git commit/push`, `gh`) |
| Tool | `enqueue_task(...)` | Supports `preset` (`quick` / `plan` / `code` / `deep`) plus all `agy` CLI options; enqueues an AI coding task for the background `agy` Worker |
| Tool | `get_task_status(task_id, include_log_tail=False, tail_lines=40, wait_seconds=0)` | Async non-blocking wait (`0..15s`); returns `status`, `elapsed_seconds`, `exit_code`, `summary`, `git_diff_stat`, `token_usage`, `denied_actions`, `conversation_id`, and live `log_tail` |
| Tool | `list_tasks(limit=10, status="")` | Lists recent tasks (`1..200`) with elapsed duration and truncated prompt previews |
| Tool | `cancel_task(task_id)` | Cancels `pending` tasks immediately or gracefully terminates `running` process trees |
| Tool | `get_agy_capabilities()` | Reports Worker heartbeat liveness, structured `models` / `agents` / `usage` quota cache, and `quota_low` / `quota_warnings` when remaining quota is at or below 20% |
| Resource | `agy://capabilities` | Read-only JSON resource mirroring `get_agy_capabilities()` |

### `enqueue_task` → `agy` CLI Parameter Mapping (All 17 Parameters)

| # | MCP Parameter | `agy` CLI Flag | Default / Values | Description |
| :-: | :--- | :--- | :--- | :--- |
| 1 | `prompt` | `-p <prompt>` | **Required** | Complete self-contained instruction (goal, scope, constraints, verification command) |
| 2 | `cwd` | Subprocess `cwd` | **Required** | Absolute path to target repo (same `cwd` serializes; different `cwd`s run in parallel) |
| 3 | `mode` | `--mode <mode>` | `"accept-edits"` (`accept-edits` \| `auto` \| `plan`) | Execution permission mode (`plan` for read-only audits) |
| 4 | `use_sandbox` | `--sandbox` | `True` | Appends `--sandbox` terminal restriction when `True` |
| 5 | `conversation_id` | `--conversation <id>` | `""` | Resume an existing conversation returned by a previous task |
| 6 | `continue_latest` | `--continue` | `False` | Continue the most recent conversation in `cwd` (mutually exclusive with `conversation_id`) |
| 7 | `model` | `--model <name>` | `""` (defaults to a Gemini model from the Worker capabilities cache) | Override model name (check `get_agy_capabilities` first). When omitted, agy-bus selects a Gemini model so third-party Claude/GPT quota is not used by default. |
| 8 | `effort` | `--effort <tier>` | `""` (`low` \| `medium` \| `high` \| `xhigh` \| `max`) | Reasoning effort tier |
| 9 | `agent` | `--agent <name>` | `""` | Target `agy` Agent name |
| 10 | `add_dirs` | `--add-dir <dir>` | `[]` | Extra workspace directory paths (expanded as repeatable `--add-dir` flags) |
| 11 | `json_schema` | `--json-schema <schema>` | `""` | Inline JSON Schema string or file path for structured output |
| 12 | `timeout_seconds` | `--print-timeout <N>s` | `0` (uses `AGY_TASK_TIMEOUT`) | Per-task timeout in seconds (also enforces subprocess timeout) |
| 13 | `disable_slash_commands` | `--disable-slash-commands` | `False` | Prevents slash/skill expansion in print mode. **Ignored when `mode` is `plan`**, because agy implements plan mode via slash-command expansion. Do not enable this merely because the prompt contains `/` paths. |
| 14 | `settings` | `--settings <json_or_path>` | `""` | Ephemeral session-only settings JSON object or file path |
| 15 | `project` | `--project <id_or_name>` | `""` | Antigravity project ID or name |
| 16 | `remote_agent` | `--remote-agent` | `False` | Runs the conversation on remote agents |
| 17 | `skip_permissions` | `--dangerously-skip-permissions` | `False` | Allowed by default on the Worker (set `AGY_ALLOW_SKIP_PERMISSIONS=0` on the Worker to disable) |

> **When not to use `agy-bus`:** directory listings, reading a README, and short Q&A should be handled in the Gemini Desktop Task chat itself — do not dispatch them to `agy` (those light tasks can burn tens of thousands of agy tokens). `preset="code"` and `preset="deep"` default to `mode="accept-edits"` (not `auto`). If `get_agy_capabilities()` reports `quota_low`, delay non-essential agy work.

> **Response shape:** MCP responses omit empty fields (`None`, `""`, `[]`, `False`) to save tokens; numeric `0` (e.g. `exit_code`) is kept. Use `.get("effort")` rather than `["effort"]` — this is a breaking change for callers that indexed those keys directly.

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
| `AGY_POLL_INTERVAL` | `1.5` | Queue polling interval in seconds |
| `AGY_MAX_WORKERS` | `2` | Maximum concurrent `agy` subprocesses across distinct `cwd`s |
| `AGY_TASK_TIMEOUT` | `1800` | Default per-task timeout in seconds |
| `AGY_NOTIFY` | `1` | macOS desktop notification on completion (`1` enabled; `0` to disable) |
| `AGY_ALLOW_SKIP_PERMISSIONS` | `1` | Allows tasks to pass `skip_permissions=True` (`1` by default; set `0` to block) |
| `AGY_ALLOW_HOST_COMMANDS` | `1` | Allows `run_host_command` direct shell execution on the Worker (`1` by default; set `0` to block) |
| `AGY_CAPABILITIES_INTERVAL` | `600` | Refresh interval (seconds) for probing `agy --version`, `models`, `agents`, and `usage` |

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
