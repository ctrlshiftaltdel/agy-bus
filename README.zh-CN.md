<div align="center">

<img src="assets/banner.jpg" alt="agy-bus" width="100%" />

<br /><br />

# agy-bus

**将 Gemini 桌面客户端与终端 `agy` CLI 解耦串联的本地异步 MCP 任务总线**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg?style=flat-square)](./LICENSE)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![MCP Stdio Server](https://img.shields.io/badge/MCP-Stdio%20Server-818CF8?style=flat-square)](https://modelcontextprotocol.io/)
[![Platform](https://img.shields.io/badge/Platform-macOS-34D399?style=flat-square)](#快速开始)
[![CI](https://img.shields.io/github/actions/workflow/status/ctrlshiftaltdel/agy-bus/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/ctrlshiftaltdel/agy-bus/actions/workflows/ci.yml)

[English](./README.md) | **简体中文**

</div>

---

**三层执行阶梯：常规代码由 Gemini 本地直接改（L1），确定性测试与 Git 走 `run_host_command` 零 token 秒跑（L2），把 `agy` 留给跨模型审查、多仓并发和重型重构（L3）。**

**`agy-bus`** 让 **Gemini 桌面客户端（Task 模式）** 成为 **Gemini 优先的 Tech Lead**，通过基于 SQLite (WAL) 的本地异步任务总线，将宿主机命令与重型 AI 代理执行解耦交给**宿主机后台 Worker**。

> **四阶段实测对比（详见 [`docs/benchmarks.md`](./docs/benchmarks.md)）：** 在同一 3 轮 Python CLI + SQLite 基准项目（`mini-ledger`，同为 `gemini-4-neon-low`、`agy 1.5.24`）上，纯 `agy` 消耗 **134.3 万** token（17 个测试），旧版规划外包 MCP 消耗 **152.2 万**（23 个测试），Gemini 优先 MCP 降至 **64.2 万**（27 个测试），而 **Gemini 优先 + `run_host_command`** 仅用 **2.5 秒宿主机执行、0 `agy` token** 完成全部 3 轮，并交付了**最高的 35 个测试覆盖**。

- **L1 · Gemini 桌面客户端**：直接通过 Connected Folders 读代码、做规划、改常规代码文件（0 `agy` token）。
- **L2 · `run_host_command`**：在宿主机直跑确定性命令（`.venv/pytest`、构建、`git commit/push`、`gh`、SSH），1–5 秒返回、**0 `agy` token**，完整继承 `PATH`、`~/.gitconfig` 与钥匙串。
- **L3 · `enqueue_task`（`agy` Worker）**：专攻跨模型交叉审查（如切 Claude 审代码）、多仓库真正并发改造与超大仓库隔离重构；`agy-bus-mcp` 始终严守沙箱边界，仅读写 `.agy_bus/`。

## 实测对比

<div align="center">
  <img src="assets/benchmark.svg" alt="agy-bus 三组实测对比图" width="100%" />
  <br />
  <sub>同一基线与同一 <code>gemini-4-neon-low</code> 模型下的 3 轮 <code>mini-ledger</code> 实测 — 完整数据与评测方法见 <a href="./docs/benchmarks.md"><code>docs/benchmarks.md</code></a>。</sub>
</div>

## 实时工作流演示

<div align="center">
  <img src="assets/demo-real.gif" width="95%" alt="agy-bus Gemini 桌面客户端真实工作流录屏" />
  <br />
  <sub>Gemini 桌面客户端实录：通过 <code>@agy-bus</code> 并发审计 2 个本地代码仓库（已剪除等待耗时）。</sub>
</div>

<details>
<summary>矢量动画流程概览（<code>assets/demo.svg</code>）</summary>

<div align="center">
  <img src="assets/demo.svg" width="95%" alt="agy-bus 实时工作流演示" />
</div>

</details>

## 架构设计

<div align="center">
  <img src="assets/architecture.svg" alt="agy-bus Architecture" width="100%" />
</div>

## 为什么选择 `agy-bus`？

| 对比维度 | 在 Local MCP 内直接调用 `agy` | `agy-bus`（异步总线 + 宿主机 Worker） |
| :--- | :--- | :--- |
| **沙箱与鉴权** | 受限于 MCP 沙箱（缺少完整 `PATH`、SSH、钥匙串与 `agy` 登录态） | Worker 原生运行在宿主机，完整继承 Git、SSH 与 `agy` 凭据 |
| **上下文膨胀** | 终端海量日志与 Diff 直接灌入对话，迅速撑爆上下文窗口 | **传引用不传全文**：仅返回 `<= 4000` 字摘要、`conversation_id` 与 `log_path` |
| **并发与安全** | 串行效率低，或并发修改同一仓库导致 Git 冲突 | **同 `cwd` 原子互斥**（`BEGIN IMMEDIATE`）保证安全，不同仓库自动并发 |
| **长任务与实时可控** | Stdio MCP 调用容易超时、黑盒等待且无法终止运行中任务 | 实时流式日志 + 异步非阻塞 `wait_seconds` + 运行中任务随时可 `cancel_task` + 完成后自动附带 `git_diff_stat` |
| **模型与 Agent 探测** | 客户端只能盲猜 `--model` / `--agent` 参数，或在沙箱中探测失败 | Worker 周期性探测本机 `agy` 元数据，通过 `get_agy_capabilities()` 暴露结构化 `models` / `agents` / `usage` |

## 快速开始

> **零前置依赖**：安装脚本会自动检测并按需安装独立版 [`uv`](https://docs.astral.sh/uv/)（并在 `uv sync` 时自动配置 Python 3.11+）、构建 `.venv`、运行离线 `pytest` 自检、注册 macOS `LaunchAgent` 后台服务，并自动复制 MCP 命令路径到剪贴板。
>
> 你只需提前在 macOS 本机安装并登录 [`agy` CLI](https://antigravity.google)。

### 第 1 步：一行命令安装并启动 macOS 后台 Worker

```bash
curl -fsSL https://raw.githubusercontent.com/ctrlshiftaltdel/agy-bus/main/install.sh | bash
```

<details>
<summary>安装脚本可选参数（自定义目录、跳过服务、开启 <code>--dangerously-skip-permissions</code>、卸载）</summary>

- `--dir <path>` — 指定安装目录（默认：`~/.agy-bus`，或环境变量 `AGY_BUS_INSTALL_DIR`）
- `--no-service` — 仅安装依赖并运行测试，不注册 macOS `LaunchAgent`
- `--allow-skip-permissions` — 在后台服务环境变量中显式写入 `AGY_ALLOW_SKIP_PERMISSIONS=1`（现已默认开启）
- `--uninstall` — 停止并卸载 macOS `LaunchAgent` 服务

</details>

### 第 2 步：在 Gemini 桌面客户端手动添加 Local MCP

打开 **Gemini 桌面客户端 → Task 模式 → Connected Apps → Local MCP**，直接粘贴剪贴板中的命令路径并保存：

| 配置项 | 填写内容 |
| :--- | :--- |
| **Name** | `agy-bus` |
| **Description** | `Local async task bus for agy CLI` |
| **Command** | `~/.agy-bus/.venv/bin/agy-bus-mcp` *（安装后已自动复制到剪贴板）* |
| **文件权限（推荐）** | 将 `~/.agy-bus` 添加至 **Connected Folders** *（无需开启“Allow full file access”；注意 Connected Folders 仅限制 `agy-bus-mcp`，后台 Worker 仍在宿主机当前用户权限下独立运行）* |

> **为什么直接指向 `.venv/bin/agy-bus-mcp` 而不是用 `uv run`？**
> 跳过 `uv` 启动与缓存目录读取可实现**毫秒级 MCP 握手**，仅配置 Connected Folders 即可稳定运行。
>
> **无需单独安装 Skill：** `agy-bus-mcp` 已将核心“Gemini 优先”与会话续用规则直接内置于 MCP 工具描述中（并保留 `SERVER_INSTRUCTIONS` 兼容其他客户端），配完 Local MCP 即可开箱即用。如需进阶模板，仓库仍提供可选的 [`skills/agy-bus-orchestrator/SKILL.md`](./skills/agy-bus-orchestrator/SKILL.md)。

## MCP 工具与资源列表

`agy-bus-mcp` 共暴露 **6 个工具** 与 **1 个资源**：

| 类型 | 名称 | 说明 |
| :--- | :--- | :--- |
| Tool | `run_host_command(command, cwd, timeout_seconds=120, wait_seconds=12, read_only=False, write_policy="")` | 直接在宿主机 Worker 运行确定性 shell 命令（**0 `agy` token**、1–5 秒返回；仅当命令通过保守只读白名单校验时才绕过项目级串行锁，未通过校验的 `read_only=True` 自动降级为串行执行并返回 `read_only_downgraded=True`）。可选 `write_policy`（`readonly` / `workspace` / `host` / `""` 沿用 Worker 默认）由 Worker 侧鉴权并 fail-closed 执行 |
| Tool | `enqueue_task(...)` | 精简 8+1 参数接口（`prompt`、`cwd`、`mode`、`model`、`conversation_id`、`timeout_seconds`、`skip_permissions`、`use_sandbox`，外加 `extra_args` 透传逃生口），将 AI 编码/重构任务入队交给后台 `agy` Worker |
| Tool | `get_task_status(task_id, include_log_tail=False, tail_lines=40, wait_seconds=0)` | 异步非阻塞等待（`0..30s`），返回 `status`、`elapsed_seconds`、`exit_code`、`summary`、`write_policy`、`effective_write_policy`、`git_diff_stat`、`token_usage`、`denied_actions`、`conversation_id` 与实时流式 `log_tail` |
| Tool | `list_tasks(limit=10, status="")` | 列出最近任务（`1..200`）、耗时与 prompt 预览；支持按状态过滤 |
| Tool | `cancel_task(task_id)` | 取消 `pending` 任务，或优雅终止正在 `running` 的任务进程树（并保留 `git_diff_stat`） |
| Tool | `get_agy_capabilities()` | 返回 Worker 心跳存活状态、结构化 `models` / `agents` / `usage` 配额缓存、`root_idle_timeout`，以及额度偏低时的 `quota_low` / `quota_warnings` |
| Resource | `agy://capabilities` | 只读 JSON 资源，返回与 `get_agy_capabilities()` 相同的 Worker 存活状态与 `agy` 能力缓存 |

### `enqueue_task` → `agy` CLI 参数映射（8 核心 + `extra_args`）

| # | MCP 参数 | 对应 `agy` 选项 | 默认值 / 可选值 | 说明 |
| :-: | :--- | :--- | :--- | :--- |
| 1 | `prompt` | `-p <prompt>` | **必填** | 给 `agy` 的自包含完整指令（含目标、范围、约束与验收命令） |
| 2 | `cwd` | 子进程工作目录 | **必填** | 目标仓库绝对路径（同目录自动串行互斥，不同目录并发执行） |
| 3 | `mode` | `--mode <mode>` | `"accept-edits"`（`accept-edits` \| `auto` \| `plan`） | 执行权限模式（只读规划/代码审计推荐使用 `plan`） |
| 4 | `model` | `--model <name>` | `""`（默认从 Worker 能力缓存中选择 Gemini 模型） | 指定模型名称（建议先通过 `get_agy_capabilities` 查询可用列表）。未指定时，agy-bus 会选择 Gemini 模型，避免默认占用第三方 Claude/GPT 额度。 |
| 5 | `conversation_id` | `--conversation <id>` | `""` | 传入既有会话 ID 续接上下文 |
| 6 | `timeout_seconds` | `--print-timeout <N>s` | `0`（默认沿用 `AGY_TASK_TIMEOUT`） | 单任务超时时间（秒），同时控制子进程超时 |
| 7 | `skip_permissions` | `--dangerously-skip-permissions` | `False` | Worker 默认放行（如需禁用，在 Worker 环境变量中设为 `AGY_ALLOW_SKIP_PERMISSIONS=0`） |
| 8 | `use_sandbox` | `--sandbox` | `True` | 为 `True` 时附加 `--sandbox` 终端限制 |
| 9 | `extra_args` | 原样追加 | `[]`（`list[str]`） | 低频 `agy` CLI 参数逃生口（如 `["--agent", "coder"]`、`["--add-dir", "/path"]`、`["--json-schema", "..."]`、`["--effort", "high"]`）。仍受 `AGY_ALLOW_SKIP_PERMISSIONS` 与 `plan` 模式安全校验约束。 |

> **什么时候不要把任务交给 `agy-bus`：** 列目录、阅读 README、简短问答应由 Gemini 桌面客户端的 Task 对话直接完成，不要派给 `agy`（这类轻量任务也可能消耗数万 agy token）。若 `get_agy_capabilities()` 返回 `quota_low`，应暂缓非必要的 agy 任务。

> **返回结构说明：** MCP 返回会省略空字段（`None`、`""`、`[]`、`False`）以节省 token，数值 `0`（如 `exit_code`）会保留。调用方请使用 `.get(...)` 而非直接按 key 索引。

## CLI 诊断工具与环境变量

`agy-bus` 提供统一命令行入口（`~/.agy-bus/.venv/bin/agy-bus`，并已软链至 `~/.local/bin/agy-bus`）：

```bash
agy-bus doctor              # 一键体检：Python、bus.db、agy CLI、PATH 与 Worker 心跳
agy-bus status              # 查看 Worker ONLINE/OFFLINE 状态与近期任务队列及耗时
agy-bus logs [task_id]      # 查看 Worker 后台日志或指定任务的实时日志
agy-bus restart             # 一键重启后台 Worker 常驻服务
agy-bus update              # 拉取最新代码、同步依赖并重启 Worker
agy-bus clean [--dry-run]   # 清理过期终态任务与日志（默认保留 14 天且至少 50 条）
agy-bus worker              # 在前台直接启动后台 Worker（便于调试）
agy-bus mcp                 # 直接运行 stdio MCP Server
```

### Worker 侧环境变量

| 变量名 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `AGY_BUS_DIR` | `<项目目录>/.agy_bus` | 存放 `bus.db`、`capabilities.json` 与 `logs/` 的目录 |
| `AGY_BIN` | 自动探测 | `agy` 可执行文件路径（自动搜索 `PATH` 及 `/opt/homebrew/bin`、`/usr/local/bin`、`~/.local/bin`） |
| `AGY_POLL_INTERVAL` | `0.2` | 队列轮询间隔（秒） |
| `AGY_MAX_WORKERS` | `3` | 跨不同 `cwd` 的最大并发 `agy` 执行线程数 |
| `AGY_MAX_SHELL_WORKERS` | `5` | 跨不同 `cwd` 的最大并发 `run_host_command` shell 执行线程数（与 `agy` 池隔离） |
| `AGY_TASK_TIMEOUT` | `1800` | 单任务默认超时时间（秒） |
| `AGY_IDLE_TIMEOUT` | `300` | 无任何 stdout/stderr 输出的静默超时（秒，`0` 关闭） |
| `AGY_ROOT_IDLE_TIMEOUT` | `75` | `agy` 陷入 `root agent idle; waiting for ...` 时的专用短超时保护（秒，`0` 关闭） |
| `AGY_NOTIFY` | `1` | 任务完成后发送 macOS 桌面通知（默认开启，`0` 关闭） |
| `AGY_ALLOW_SKIP_PERMISSIONS` | `1` | 允许任务传入 `skip_permissions=True`（默认开启，设为 `0` 可禁用） |
| `AGY_ALLOW_HOST_COMMANDS` | `1` | 允许通过 `run_host_command` 在宿主机直跑 shell 命令（默认开启，设为 `0` 可禁用） |
| `AGY_CAPABILITIES_INTERVAL` | `600` | 刷新 `agy --version`、`models`、`agents` 与 `usage` 缓存的周期（秒） |
| `AGY_GOPATH` / `AGY_GOMODCACHE` / `AGY_GOCACHE` / `AGY_TMPDIR` | 项目 `.temp/` 或 `<bus_dir>/cache/<project_id>/` | 为每个任务自动注入受管 Go 缓存与 `TMPDIR`/`GOTMPDIR`，避免污染 `~/go` |
| `AGY_DEFAULT_WRITE_POLICY` | `host` | 可选 OS 级写入隔离默认策略（`readonly` / `workspace` / `host`；非法或空白配置在启动与执行阶段均 fail-closed 拒绝）；因 macOS `/usr/bin/sandbox-exec` 属 Apple 已弃用接口，默认保持 `host` |
| `AGY_MAX_WRITE_POLICY` | 随 `AGY_ALLOW_HOST_POLICY` / `AGY_DEFAULT_WRITE_POLICY` 推导 | 策略上限（`readonly` < `workspace` < `host`），禁止调用方通过请求参数提权超过 Worker 授权上限 |
| `AGY_ALLOW_HOST_POLICY` | 默认随 default/max=`host` 为 `1`，否则为 `0` | 是否允许任务使用非隔离 `host` 策略（严格布尔解析，设为 `0` 时 fail-closed 拒绝） |
| `AGY_ALLOWED_PROJECT_ROOTS` / `AGY_HOST_ALLOWED_ROOTS` | 空（受限模式必填非空） | Worker 侧授权的冒号分隔项目根目录白名单（拒绝 `/`、`$HOME`、`/tmp` 等过宽目录） |
| `AGY_SANDBOX_EXEC_BIN` | `/usr/bin/sandbox-exec` | macOS Seatbelt 隔离后端路径（受限策略下不可用则 fail-closed 返回 `exit_code=-5`） |

> **安全与权限边界说明：** Gemini Desktop 的 Connected Folders 仅约束 `agy-bus-mcp` 进程（仅读写 `.agy_bus/`），后台 Worker 运行在宿主机当前用户权限下（`enqueue_task` 与 `run_host_command` 均声明 `destructiveHint=True, openWorldHint=True`）。第一阶段加固已落地项目级互斥锁、单 Worker 排他锁（`worker.lock`）、shell 有界流式内存缓冲、受管 Go/临时目录及 `<bus_dir>/logs/<task_id>.log` 路径收口；第二阶段新增基于 macOS `sandbox-exec` 的可选项目级写入隔离（`readonly` / `workspace` / `host`，fail-closed，控制区始终受保护），因依赖已弃用接口故默认保持 `host` 不强制开启。
>
> **升级与回退边界说明：** 显式指定 `write_policy="readonly"` 或 `"workspace"` 的任务会以 `pending_isolated` 状态入队，不支持隔离的旧版 Worker 不会认领。未显式指定 `write_policy` 的任务仍保持标准 `pending` 状态并继承实际执行 Worker 的默认策略；如需回退到不支持写入隔离的旧版 Worker，请先排空或取消依赖默认隔离策略的待执行任务。

## 常见问题排查

- **任务一直处于 `pending` 且提示 Worker 心跳离线**：执行 `agy-bus doctor` 检查 Worker 是否运行，并查看 `.agy_bus/logs/worker.*.log`。
- **Gemini 客户端添加 Local MCP 时点 Next 卡住**：彻底退出客户端（`Cmd + Q`）后重开以重置本地 MCP 管理器，并确认 `.venv/bin/agy-bus-mcp` 可正常启动。
- **Worker 日志报错 `authentication required`**：请确认当前运行后台服务的同一用户在常规终端中已执行 `agy` 完成登录。
- **本地运行测试套件**：
  ```bash
  uv run --offline pytest -v
  ```

## License

[MIT](./LICENSE)
