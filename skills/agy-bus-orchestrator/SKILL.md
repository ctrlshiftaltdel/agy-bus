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
- **Default model**: if you omit `model`, `agy-bus` selects a Gemini model from the capabilities cache so third-party (Claude/GPT) quota is not used by default. Prefer an explicit Gemini `id` from `get_agy_capabilities()` when you care which tier is used.
- **Model vs. Effort rule**: If a chosen `model` ID already includes a tier suffix (e.g., `gemini-4-hydrogen-high`), leave `effort` empty so you don't conflict with the model's built-in tier.
- If `worker_alive` is `false`, ask the user to run `agy-bus doctor` or `agy-bus restart`.

## 2. Choose the Right Execution Pattern

### Pattern A: Gemini Plans, agy Executes (Default)
The point of `agy-bus` is to spend **your** Gemini Task quota on thinking and agy tokens only on execution.
1. Read the relevant files yourself (Connected Folders / full file access) and work out the plan in this chat with the user.
2. Send agy **one batched, precise change-set** per repo (`preset="code"`): exact files, exact changes, and the verification command. Several small tasks cost far more than one complete one.
3. Use `preset="plan"` only when you cannot read the repo yourself. Do **not** set `disable_slash_commands=True` on plan tasks — agy implements plan mode via slash-command expansion, and that flag silently disables it.

### Pattern A2: One Conversation per Repo (Biggest Token Saver)
- Every **new** agy task pays a fixed ~26k input-token cost (agy's system prompt and tool list). A **resumed** conversation reuses agy's cache and costs only a few hundred new input tokens per turn (measured on agy 1.5.24).
- So for every follow-up in the same repo (fix a failing test, adjust the change, next step of the plan), pass the latest `conversation_id` from `get_task_status` instead of starting a new task. Start a fresh conversation only for unrelated work.

### Pattern B: Parallel Multi-Repo Fan-Out
- `agy-bus` automatically **serializes tasks in the same `cwd`** and **parallelizes tasks in different `cwd`s**.
- When a feature spans multiple repos (e.g., `backend/` and `frontend/`), emit multiple `enqueue_task` calls in parallel, then poll them in parallel with `get_task_status(..., wait_seconds=12)` (`wait_seconds` is async and non-blocking, and is capped at 15 seconds).
- If a task in `repo-a` needs read context from `repo-b`, pass `add_dirs=["/abs/path/to/repo-b"]`.

### Pattern C: Structured Code Audits (`json_schema`)
- Whenever you need machine-readable findings (security audit, dependency inventory, PR review checklist), pass `preset="plan"` and an inline `json_schema` object so `agy` returns deterministic JSON instead of prose.

## 3. Writing High-Signal Prompts for `agy`

Never send vague 1-line prompts like `"fix the bug"`. Every `enqueue_task(prompt=...)` should include:
1. **Goal**: Exact behavior or artifact expected.
2. **Scope**: Target files/modules to inspect or modify, and what NOT to touch.
3. **Constraints**: Style, backward compatibility, zero new dependencies, etc. If new network dependencies are needed (e.g. Cargo crates or Python packages), pre-fetch them on the host via `run_host_command` (`cargo fetch`, `uv sync`) first so `--sandbox` does not stall.
4. **Verification**: Exact targeted compile/unit-test command `agy` must run **synchronously in the foreground** before finishing (e.g., `pytest -q tests/test_foo.py`, `cargo check && cargo test --lib foo`). Keep targeted checks inside `agy` so it can self-fix issues, offload long full integration suites and CI pipelines to L2 `run_host_command`, and instruct `agy` not to spawn detached background commands (which can leave the root agent idle-waiting).

### L2 `run_host_command` Guardrails
- Use `read_only=True` for non-mutating inspection/diagnostic commands so they bypass same-`cwd` serialization.
- For long-running mutating/batch scripts (e.g. media/build pipelines), pass an explicit `timeout_seconds` (e.g., `600–900`) and ensure resumability rather than cutting timeouts aggressively.
- For CI checks, prefer a bounded polling loop over an unbounded `gh pr checks --watch` that can hit the default 120s timeout or block the same `cwd` queue.

## 4. Preset & Parameter Selection Guide

| Scenario | Recommended Parameters |
| :--- | :--- |
| Quick formatting, docs, commit message | `preset="quick"` (`accept-edits`, `timeout_seconds=180`) |
| Read-only architecture / code audit (only when repo isn't locally readable or `json_schema` is needed) | `preset="plan"` (`mode="plan"`) |
| Standard feature implementation | `preset="code"` (`mode="accept-edits"`, `use_sandbox=True`) |
| Deep debugging or multi-file refactor | `preset="deep"` (`mode="accept-edits"`; plan it in this chat first) |
| Follow-up fix in the same repo | **Always** pass the previous `conversation_id` (or `continue_latest=True` if no ID on hand) |
| Prompt must not expand `/` slash-commands or Skills | Set `disable_slash_commands=True` **only** when `mode` is not `plan`, and only if slash expansion would actually misread the prompt. Never enable this just because a path contains `/`. |
| Unattended CI-like shell execution (running tests, builds, linters) | Pass `skip_permissions=True` with `use_sandbox=True` (in headless print mode, `mode="accept-edits"` only auto-approves file edits and auto-denies shell `command` tools; `mode="auto"` is not available on every account; `AGY_ALLOW_SKIP_PERMISSIONS` is enabled by default on the Worker). |

## 5. Live Progress, Verification, Cancellation & Recovery

- **Async waiting**: Call `get_task_status(task_id, wait_seconds=12)` to avoid tight polling (`wait_seconds` is capped at 15; higher values are truncated).
- **Inspecting live progress**: Logs stream to disk while `running`. Keep `include_log_tail=False` during normal polling, and set `include_log_tail=True, tail_lines=30` only when the user asks what a long-running task is currently doing.
- **Reviewing edits**: Completed coding tasks inside Git repos automatically populate `git_diff_stat` in `get_task_status` so you can verify touched files immediately. Also check `token_usage` (this run's agy token cost) and `denied_actions` (tools agy skipped because permission was auto-denied — those edits did **not** happen).
- **Cancelling stuck or wrong tasks**: `cancel_task(task_id)` works on **both `pending` and `running`** tasks (the Worker terminates the process group cleanly and marks the task `cancelled`).
- **On `status == "failed"`**:
  1. Call `get_task_status(task_id, include_log_tail=True, tail_lines=80)`.
  2. Diagnose the root cause (test failure, missing auth, timeout, permission block, quota exhaustion).
  3. Either enqueue a targeted follow-up using the same `conversation_id`, or report the exact blocker and `log_path` to the user.
