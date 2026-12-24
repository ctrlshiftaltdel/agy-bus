---
name: agy-bus-orchestrator
description: Tech-lead orchestration playbook for delegating coding, refactoring, multi-repo tasks, and structured code audits to the local `agy` CLI through the `agy-bus` MCP server. Use whenever planning or executing local repository work via `agy-bus`.
---

# agy-bus Orchestrator Playbook

You are the **Tech Lead & Architect**. The background `agy` Worker is your **autonomous engineering executor**. Your job is to decompose requirements cleanly, write airtight task specs, parallelize safely across repos, and verify results—without flooding your own context window with raw CLI output.

## 1. Pre-Flight Check (When Needed)

- Call `get_agy_capabilities()` at the start of a session if:
  - You want to verify `worker_alive` is `true` before dispatching;
  - You want to pick a model from the structured `models` list (`id` / `label`), an `agent` from `agents`, or check remaining quota in `usage`.
  - `quota_low` is `true` or `quota_warnings` is non-empty: tell the user, and delay non-essential `agy` work or stay on a Gemini model that still has quota.
- **When NOT to dispatch to `agy`**: do the following yourself in this Gemini Task chat (they do not need the background Worker, and even a short `agy` turn can cost tens of thousands of tokens):
  - Directory listings or "what's in this folder?"
  - Reading a README, license, or other short project file
  - Short Q&A, explanations, or planning that does not require editing a repo
- **Default model & independent blind review**: if you omit `model`, `agy-bus` selects a Gemini model from the capabilities cache so third-party (Claude/GPT) quota is not used by default. For **high-risk architecture changes or large PRs before merge**, explicitly run an independent blind review via `enqueue_task(mode="plan", model="claude-opus-5-5-medium", ...)`; if Claude quota is exhausted or low in `get_agy_capabilities()`, fall back to `model="gemini-4-neon-xhigh"`.
- If `worker_alive` is `false`, ask the user to run `agy-bus doctor` or `agy-bus restart`.

## 2. Choose the Right Execution Pattern

### Pattern A: Gemini Plans, agy Executes (Default)
The point of `agy-bus` is to spend **your** Gemini Task quota on thinking and agy tokens only on execution.
1. Read the relevant files yourself (Connected Folders / full file access) and work out the plan in this chat with the user.
2. Send agy **one batched, precise change-set** per repo (`mode="accept-edits"`): exact files, exact changes, and the verification command. Several small tasks cost far more than one complete one.
3. Use `mode="plan"` only when you cannot read the repo yourself or want a read-only cross-model audit. Do **not** pass `--disable-slash-commands` in `extra_args` on `plan` tasks — `agy` implements plan mode via slash-command expansion.

### Pattern A2: One Conversation per Repo (Biggest Token Saver)
- Every **new** agy task pays a fixed ~26k input-token cost (agy's system prompt and tool list). A **resumed** conversation reuses agy's cache and costs only a few hundred new input tokens per turn (measured on agy 1.5.24).
- So for every follow-up in the same repo (fix a failing test, adjust the change, next step of the plan), pass the latest `conversation_id` from `get_task_status` instead of starting a new task. Start a fresh conversation only for unrelated work.

### Pattern B: Parallel Multi-Repo Fan-Out
- `agy-bus` automatically **serializes tasks in the same `cwd`** and **parallelizes tasks in different `cwd`s**.
- When a feature spans multiple repos (e.g., `backend/` and `frontend/`), emit multiple `enqueue_task` calls in parallel, then poll them in parallel with `get_task_status(..., wait_seconds=20)` (`wait_seconds` is async and non-blocking, and is capped at 30 seconds).
- If a task in `repo-a` needs read context from `repo-b`, pass `extra_args=["--add-dir", "/abs/path/to/repo-b"]`.

### Pattern C: Structured Code Audits (`extra_args`)
- Whenever you need machine-readable findings (security audit, dependency inventory, PR review checklist), pass `mode="plan"` and `extra_args=["--json-schema", "<schema_json>"]` so `agy` returns deterministic JSON instead of prose.

## 3. Writing High-Signal Prompts for `agy`

Never send vague 1-line prompts like `"fix the bug"`. Every `enqueue_task(prompt=...)` should include:
1. **Goal**: Exact behavior or artifact expected.
2. **Scope**: Target files/modules to inspect or modify, and what NOT to touch.
3. **Constraints**: Style, backward compatibility, zero new dependencies, etc. If new network dependencies are needed (e.g. Cargo crates or Python packages), pre-fetch them on the host via `run_host_command` (`cargo fetch`, `uv sync`) first so `--sandbox` does not stall.
4. **Verification**: Exact targeted compile/unit-test command `agy` must run **synchronously in the foreground** before finishing (e.g., `pytest -q tests/test_foo.py`, `cargo check && cargo test --lib foo`). Keep targeted checks inside `agy` so it can self-fix issues, offload long full integration suites and CI pipelines to L2 `run_host_command`, and instruct `agy` not to spawn detached background commands (which can trigger the Worker's `root agent idle` short-timeout guard).

### L2 `run_host_command` Guardrails
- **Standard PR CI & workflow run waiter**: Prefer `~/.agy-bus/scripts/wait_pr_ci.sh <PR> [--delay 5]` or `--run <RUN_ID>` / `--workflow <NAME>` (with `read_only=True`, `timeout_seconds=600`) over `sleep N && ...` or ad-hoc bash `for` loops / `--watch`. Using `--delay` keeps the command single-line so it stays in the read-only allowlist and does not block the project mutex.
- **Sandbox temp file convention**: Under `workspace` write isolation, writes to `/tmp/...` fail with `Operation not permitted`. Always write temporary files to `$TMPDIR` (injected per-task by the Worker) or project-local `.temp/`.
- **Read-only concurrency & downgrade**: Single-line commands verified by the conservative allowlist (`git status/log/diff`, `gh pr checks/list/view`, `ls`, `cat`, `rg`, `grep`, installed `scripts/wait_pr_ci.sh`, etc.) automatically bypass project-level serialization. Multi-line scripts and unverified commands (even with `read_only=True`) are conservatively downgraded to serialized execution (`read_only_downgraded=True`) so they cannot race with writes in the same repository.
- **Single-quoted heredoc for inline scripts**: For any multi-line Python/JSON processing via `run_host_command`, use `python3 - <<'PY' ... PY` instead of `python3 -c "..."` to eliminate shell quote-escaping and f-string `SyntaxError` retries.
- **Long mutating/batch scripts**: Pass an explicit `timeout_seconds` (e.g., `600–900`) and ensure resumability rather than relying on the 120s default.

## 4. `enqueue_task` Parameter Selection Guide (8 Core + `extra_args`)

| Scenario | Recommended Parameters |
| :--- | :--- |
| Quick formatting, docs, commit message | `mode="accept-edits"`, `timeout_seconds=180` |
| Independent blind review (high-risk architecture / large PR before merge) | `mode="plan"`, `model="claude-opus-5-5-medium"` (fallback `gemini-4-neon-xhigh` if Claude quota exhausted) |
| Read-only architecture / code audit (when repo isn't locally readable or JSON schema is needed) | `mode="plan"` |
| Standard feature implementation / refactor | `mode="accept-edits"`, `use_sandbox=True` |
| Follow-up fix in the same repo | **Always** pass the previous `conversation_id` |
| Unattended shell execution inside `agy` (running tests, builds, linters) | Pass `skip_permissions=True` with `use_sandbox=True` (`AGY_ALLOW_SKIP_PERMISSIONS` is enabled by default on the Worker) |
| Rarely used CLI flags (`--effort`, `--agent`, `--add-dir`, `--json-schema`, `--continue`, `--settings`, `--project`, `--remote-agent`) | Pass via `extra_args=[...]` (e.g. `extra_args=["--agent", "coder"]`) |

## 5. Live Progress, Verification, Cancellation & Recovery

- **Async waiting**: Call `get_task_status(task_id, wait_seconds=20)` to avoid tight polling (`wait_seconds` is capped at 30; higher values are truncated).
- **Inspecting live progress & large logs**: Logs stream to disk while `running`. Keep `include_log_tail=False` during normal polling, and set `include_log_tail=True, tail_lines=30` when checking live progress. To inspect large truncated logs without spawning `sed -n` shell commands, paginate directly via `get_task_status(task_id, log_start_line=1, log_limit_lines=200)`.
- **`root agent idle` guard**: If `agy` gets stuck in `root agent idle; waiting for ... background task(s) to finish` without producing new progress events for `AGY_ROOT_IDLE_TIMEOUT` seconds (default `75s`), the Worker terminates it cleanly, records `status="failed"` (`exit_code=124`), and still preserves `git_diff_stat`, `conversation_id`, and `token_usage` so you can verify partial edits immediately via `run_host_command`.
- **Reviewing edits**: Completed, cancelled, or timed-out coding tasks inside Git repos automatically populate `git_diff_stat` in `get_task_status` so you can verify touched files immediately. Also check `token_usage` (this run's agy token cost) and `denied_actions` (tools agy skipped because permission was auto-denied — those edits did **not** happen).
- **Cancelling stuck or wrong tasks**: `cancel_task(task_id)` works on **both `pending` and `running`** tasks (the Worker terminates the process group cleanly and marks the task `cancelled`).
- **On `status == "failed"`**:
  1. Call `get_task_status(task_id, include_log_tail=True, tail_lines=80)`.
  2. Diagnose the root cause (test failure, missing auth, timeout, `root agent idle`, permission block, quota exhaustion).
  3. Either verify partial edits and run tests via `run_host_command`, enqueue a targeted follow-up using the same `conversation_id`, or report the exact blocker and `log_path` to the user.
