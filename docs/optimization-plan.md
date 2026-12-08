# agy-bus 优化方案（精巧可靠路线）

> 基于 2026-12-07 约 21 小时生产日志（341 条任务：`shell` 322 条占 94.4%、`agy` 19 条占 5.6%；712 次 MCP 调用）与 `src/agy_bus/`（2,629 行）源码审计整理。
>
> 仓库基准：`https://github.com/ctrlshiftaltdel/agy-bus`（上游参考：`https://github.com/backtomyfuture/agy-bus`）

## 背景与核心目标

`agy-bus` 的定位是**精巧可靠的本地异步任务总线**，而不是覆盖全部 CLI 参数的“大而全”封装。实测日志暴露了四个主要矛盾：

1. **槽位饥饿**：重型 `agy` 与轻量 `shell` 共用 2 个 worker 槽位，长耗时 `gh pr checks --watch` / 轮询命令把槽位占满，导致 `<1s` 短命令最长排队 **108.0s**。
2. **短命令延迟过高**：94.4% 为 `shell` 命令（41.8% `<1s`、64.9% `<3s`，中位耗时 `1.56s`），却受限于 `1.5s` 轮询周期，入队到启动等待中位数高达 **0.84s**（p90 `1.45s`）。
3. **排障信息丢失与截断**：
   - `agy` 失败率 42.1%（8/19），当模型先输出文本后触发 `429 RESOURCE_EXHAUSTED` 时，`parse_agy_output` 会用前序文本覆盖 `result.error` / `AGY_ERROR`。
   - 43.4%（148/341）任务摘要被 `1500` 字符截断，导致调用方额外发起 10 次 `run_host_command` 读 `.agy_bus/logs/`。
   - `git_diff_stat` 在自动 `git commit` 场景下 18/19 为空；Worker/MCP 自身日志无 `WARNING` 分级、无轮转；短 `shell` 每天触发 300+ 次桌面通知。
4. **接口与代码膨胀**：`enqueue_task` 暴露 18 个参数、`tasks` 表 31 列，其中 **10 个字段实际使用率为 0/341**。

---

## 方案 1（P0 · 可靠性止血）：修复错误吞没与 429 配额即时感知

### 目标
确保任何 `agy` 失败任务的 `summary` 都优先暴露真实错因，且命中 `429 RESOURCE_EXHAUSTED` 后立即刷新 `capabilities.json` 的配额缓存，不再空等 600s。

### 设计要点
1. **错误优先提取（`src/agy_bus/worker.py`）**：
   - 新增 `parse_agy_error(stdout, stderr)`：
     - 从 `stream-json` 末段 `event == "result"` 中提取 `result.error`（尤其是 `result.status == "ERROR"` 时）；
     - 从 `stderr` 中提取 `AGY_ERROR: {...}` 的 `short_error`（或回退到非空 `stderr` 文本）。
   - `parse_agy_output(stdout, stderr, prefer_error=False)`：当 `prefer_error=True`（即 `exit_code != 0`）时，优先返回 `parse_agy_error` 的结果；若有额外前序正文且不重复，可简洁附注，绝不让前序正文吞掉错误信息。
2. **429 配额即时刷新（`src/agy_bus/worker.py`）**：
   - 新增 `is_quota_exhausted_error(stdout, stderr)` 检测 `RESOURCE_EXHAUSTED` / `code 429` / `quota reached`。
   - 任务结束命中该条件时，在 Worker 实例上重置 `_last_capabilities_ts = 0.0`（加锁），使主循环下一轮立即重新采集 `agy usage` 并写入 `capabilities.json`。

### 涉及文件与验证
- 文件：`src/agy_bus/worker.py`、`tests/test_bus.py`
- 验收：构造“先输出文本 + 后报 `AGY_ERROR` 429 + `result.status=ERROR`”的 `stream-json` 单测，验证 `summary` 首要包含 429 错误，且 `_last_capabilities_ts` 被重置以触发刷新。

---

## 方案 2（P0 · 并发与低延迟）：拆分 `agy`/`shell` 并发池 + 缩短本地轮询间隔

### 目标
彻底消除长耗时 `shell` 轮询命令对其他目录短命令和 `agy` 任务的槽位饥饿，并将短命令入队等待中位数从 `0.84s` 压低至 `~0.1s`，同时保持“纯 SQLite 单文件队列”的极简架构。

### 设计要点
1. **按类型领任务（`src/agy_bus/db.py`）**：
   - `claim_next_task(busy_cwds=(), allowed_kinds=None, bus_dir=None)` 增加可选参数 `allowed_kinds: Iterable[str] | None = None`。
   - 当指定 `allowed_kinds` 时仅挑选 `kind` 在集合内且 `cwd` 不在 `busy_cwds` 的最早 `pending` 任务；`allowed_kinds=None` 时保持原行为完全向后兼容。
2. **分离并发配额（`src/agy_bus/worker.py`）**：
   - 默认并发配额：
     - `DEFAULT_MAX_WORKERS = 3`（`agy` 任务并发上限，环境变量 `AGY_MAX_WORKERS`，默认 **3**）
     - `DEFAULT_MAX_SHELL_WORKERS = 5`（`shell` 命令并发上限，环境变量 `AGY_MAX_SHELL_WORKERS`，默认 **5**）
   - `ThreadPoolExecutor` 总容量设为 `max_workers + max_shell_workers`（默认 `3 + 5 = 8`）。
   - Worker 内部按 `kind` 分别跟踪 `_active_agy_futures` 与 `_active_shell_futures`（或按 kind 计数），两者**共用同一套 `_busy_cwds` 同目录互斥锁**。
   - `_poll_and_dispatch` 根据当前剩余配额计算 `allowed_kinds`（例如 `agy` 满但 `shell` 有空位时仅领 `shell`，反之亦然），实现无饥饿调度。
   - `capabilities.json` 同步暴露 `max_workers`（3）与 `max_shell_workers`（5）。
3. **缩短轮询延迟（`src/agy_bus/worker.py`、`src/agy_bus/mcp_server.py`）**：
   - `DEFAULT_POLL_INTERVAL` 从 `1.5s` 调整为 `0.2s`。
   - `mcp_server.get_task_status` 内部等待步长 `asyncio.sleep(0.5)` 调整为 `0.15s`。
4. **同步 LaunchAgent 模板（`scripts/com.local.agy-bus.worker.plist.example`）**：
   - 更新 `AGY_POLL_INTERVAL` 为 `0.2`、`AGY_MAX_WORKERS` 为 `3`，并新增 `AGY_MAX_SHELL_WORKERS` 为 `5`。

### 涉及文件与验证
- 文件：`src/agy_bus/db.py`、`src/agy_bus/worker.py`、`src/agy_bus/mcp_server.py`、`scripts/com.local.agy-bus.worker.plist.example`、`tests/test_bus.py`
- 验收：
  - 单测覆盖：`shell` 占满 5 个槽位时不同 `cwd` 的 `agy` 任务仍可立即并发执行；`agy` 占满 3 个槽位时不同 `cwd` 的 `shell` 任务仍可立即并发执行；相同 `cwd` 的 `agy` 与 `shell` 依然严格串行；`allowed_kinds` 过滤正确。
  - 全量 `pytest` 通过。

---

## 方案 3（P1 · 体验与可观测性）：放宽摘要 + 修正 `git_diff_stat` + 日志/通知治理

> 状态：已实施（随方案 1、2 一并发布）

### 设计要点
1. **放宽摘要上限**：`MAX_SUMMARY_CHARS` 从 `1500` 调整为 `4000`，显著降低截断率与二次 `cat`/`sed` 读日志的开销。
2. **修正 `git_diff_stat` 盲区**：`agy` 非 `plan` 任务启动前记录 `start_sha = git rev-parse HEAD`；结束时若工作区干净但 `HEAD != start_sha`，改为采集 `git diff --stat <start_sha>..HEAD`。
3. **桌面通知降噪**：`send_notification` 默认仅对 `kind == "agy"` 或耗时 `>= 60s` 的长任务触发，消除短 `shell` 弹窗与无效 `osascript` 子进程开销。
4. **运维日志分级、轮转与可观测指标**：
   - Worker 日志中失败/超时任务改用 `WARNING` 级别；完成日志统一输出结构化指标：
     `kind=<agy|shell> status=<...> exit_code=<...> queue_ms=<...> run_s=<...> truncated=<0|1> diff_stat=<0|1> notify=<0|1> active_agy=<n>/<max> active_shell=<n>/<max>`
   - 命中 `429 / RESOURCE_EXHAUSTED` 时输出 `WARNING` 记录强制刷新配额缓存。
   - `mcp_server.log` 改用 `RotatingFileHandler(maxBytes=5MB, backupCount=2)`，并在 `get_task_status` 记录 `tool=get_task_status task_id=<...> kind=<...> status=<...> wait_ms=<...> tail=<0|1> truncated=<0|1>`，方便后续直接从日志评估队列等待、双池水位、截断率与通知降噪效果。

---

## 方案 4（P2 · 架构瘦身）：收敛 `enqueue_task` 参数面与样板代码

> 状态：待实施（作为独立清理 PR）

### 设计要点
1. **`enqueue_task` 参数精简**：从 18 个参数收敛为 **8 个核心参数**（`prompt`、`cwd`、`mode`、`model`、`conversation_id`、`timeout_seconds`、`skip_permissions`、`use_sandbox`）+ **1 个逃生口** `extra_args: list[str] = []`。
2. **移除 0% 使用率透传与 `preset` 映射层**：移除 `preset`、`effort`、`agent`、`add_dirs`、`json_schema`、`continue_latest`、`disable_slash_commands`、`settings`、`project`、`remote_agent` 的冗余参数校验与胶水代码，降低每次对话的 MCP Tool Schema token 开销。
3. **向后兼容**：保留既有 `bus.db` 的旧表列不删表，确保老任务历史仍可正常读取。
