# agy-bus 演进与观察计划

## 已落地优化（2026-12-24）

基于 2026-12-16 ~ 2026-12-24 全周期（1,378 条任务）及 12-22 启用默认 `workspace` 写入隔离后 170 条任务（成功率 91.8%、零 ERROR、P50 排队 148ms）的复盘，落地以下 4 项改进：

1. **CI 轮询脚本增强（`scripts/wait_pr_ci.sh`）**：新增 `--delay <SEC>`（内置初始等待，避免 `sleep 5 && wait_pr_ci.sh` 破坏单行只读白名单导致 300s+ 队头阻塞）、`--run <RUN_ID>`（支持多 run 并发监控与单 job 失败早退）、`--workflow <NAME>`（自动解析最新 run）及 `--repo/-R <OWNER/REPO>`，非法/冲突参数均在调用 `gh` 前以退出码 2 快速失败。
2. **沙箱临时文件约定（`mcp_server.py`、`SKILL.md`）**：明确在 `workspace` 写入隔离下优先写入 Worker 注入的 `$TMPDIR` 或项目内 `.temp/`，避免硬编码 `/tmp/...` 触发 `Operation not permitted`。
3. **大日志按行分页读取（`mcp_server.py` `get_task_status`）**：新增 `log_start_line`（1-indexed）与 `log_limit_lines`（默认 200、上限 500、单次上限 32k 字符），沿用 A5 `dir_fd + O_NOFOLLOW` 安全读取并返回 `log_slice` + `log_slice_meta`（`start_line`/`end_line`/`returned_lines`/`total_lines`/`has_more`），减少截断后反复 `sed -n` 的 shell 往返。
4. **独立盲审显式触发规则（`mcp_server.py`、`SKILL.md`）**：保留日常 `Gemini-first` 省配额路径的同时，明确在高风险架构改动或大 PR 合并前显式调用 `enqueue_task(mode="plan", model="claude-opus-5-5-medium")` 做独立盲审；若 Claude 额度不足/用尽，自动回退至 `model="gemini-4-neon-xhigh"`。

## 已落地加固（2026-12-21 · 第一阶段 A1–A6）

按照 `docs/WORKER-HARDENING.zh-CN.md` 第一阶段要求，完成 6 项核心加固并通过隔离环境回归验收：

1. **受管 Go 缓存与临时目录（A1）**：Worker 为每个任务自动注入项目级 `GOPATH` / `GOMODCACHE` / `GOCACHE` / `TMPDIR` / `GOTMPDIR`（优先复用项目内 `.temp/{gopath,gocache,tmp}`，否则使用 `<bus_dir>/cache/<project_id>/`），不污染 `~/go` 与 Worker 自身环境，拒绝外指符号链接与不可写路径。
2. **只读并发收紧与项目级互斥（A2）**：统一 `db.classify_readonly_shell_command` 分类器，未通过只读校验的 `read_only=True` 降级为串行执行并返回 `read_only_downgraded=True` / `read_only_reason`；调度互斥键收敛至项目根（尊重 `GIT_CEILING_DIRECTORIES`）；`enqueue_task` 与 `run_host_command` 的 MCP 注解更新为 `destructiveHint=True, openWorldHint=True`。
3. **单 Worker 排他锁与终态写保护（A3）**：新增 `<bus_dir>/worker.lock` 非阻塞排他锁（重复启动退出码 2）、`db.complete_task` 条件终态写回，以及 `cli restart/update` 运行中任务检查与 `launchctl unload` 退出码校验。
4. **Shell 有界流式缓冲（A4）**：新增 `BoundedStreamBuffer`（16 KiB 分块读取、64 KiB 内存预算、增量 UTF-8 解码与首尾字符边界修剪），磁盘日志截断时不再误导性提示“见 log_path 查看完整输出”。
5. **任务日志路径收口（A5）**：集中校验 `<bus_dir>/logs/<task_id>.log` 并基于 `dir_fd + O_NOFOLLOW` 执行读写与清理，`prune_tasks` 输出 `planned_logs/deleted_logs/missing_logs/rejected_logs/failed_logs`。
6. **CI 轮询脚本参数校验（A6）**：`scripts/wait_pr_ci.sh` 在 `shift 2` 前校验缺失值、非负 `--interval` 与正整数 `--max-polls`，非法入参直接退出码 2 且不调用 `gh`。

> **第二阶段（B1–B3 · 2026-12-21）**：已完成 macOS `sandbox-exec`（Seatbelt）项目级写入隔离原型验证、策略与授权模型实现（`src/agy_bus/isolation.py`，支持 `readonly` / `workspace` / `host`、Worker 侧根目录白名单、控制区保护、每任务独立临时目录及 fail-closed），并在 macOS 27.2.1 (arm64) 真机隔离树通过 B3.1–B3.8 验收。因 `/usr/bin/sandbox-exec` 为 Apple 已弃用接口且本次未切换线上 LaunchAgent，按文档约束默认策略保持 `AGY_DEFAULT_WRITE_POLICY=host`（显式 opt-in 启用）。

## 已落地优化（2026-12-20）

基于 2026-12-18 ~ 2026-12-20 期间 `bus.db` 664 条活跃任务记录（`shell` 658 条、`agy` 6 条；12-17 重启后累计完成 784 条，连续运行约 72 小时零崩溃、排队等待 P50 仅 0.13s、`agy` 100% 成功且缓存命中率 88.7%）的复盘，已完成以下 4 项改进并重启 Worker 生效：

1. **CI 轮询缓冲与多 PR 支持（`scripts/wait_pr_ci.sh`）**：默认 `MAX_POLLS` 从 40 调至 36（约 540s），在 600s 宿主超时前留出 60s 缓冲以便优雅退出并打印剩余 pending 检查；新增多 PR 入参支持（位置参数、逗号分隔或重复 `--pr`），已通过的 PR 自动跳过后续轮询，任一 PR 失败即早退。
2. **单任务日志体积熔断与失败摘要头尾保留（`worker.py`）**：新增 `DEFAULT_TASK_LOG_MAX_BYTES=2 MiB`（`AGY_TASK_LOG_MAX_BYTES`），防止极端输出撑大单日志，超限后停止落盘并在 `--- RESULT ---` 尾部强制记录 `log_truncated` 与省略行数；新增 `format_shell_summary`，在 shell 失败/超时截断时保留顶部退出码/超时说明与尾部报错栈。
3. **Worker 日志告警降级（`worker.py`）**：新增 `finished_task_log_level`，将常规 `shell` 非零退出（如 `cargo test` 退出码 101、`gh pr checks` 退出码 1/8）降级为 `INFO`，仅对超时（`124`）、内部/异常信号失败（`exit_code < 0` 或 `None`）及 `agy` 失败保留 `WARNING`，提升排障信噪比。
4. **高频裁剪双触发（`worker.py`）**：`DEFAULT_PRUNE_INTERVAL` 从 24 小时缩至 6 小时（`AGY_PRUNE_INTERVAL`），并新增 `DEFAULT_PRUNE_EVERY_N_TASKS=100`（`AGY_PRUNE_EVERY_N_TASKS`），避免单日高频任务导致队列在裁剪间隙超出 500 上限。

## 已落地优化（2026-12-17）

基于 2026-12-16 ~ 2026-12-17 期间 233 条真实任务记录（`shell` 226 条、`agy` 7 条）的效率复盘，已完成以下 4 项改进：

1. **标准 CI 轮询脚本（`scripts/wait_pr_ci.sh`）**：统一使用 `gh pr checks --json` 解析状态，兼容 `gh` 返回码 8，遇到任一失败/取消的 check 立即早退，并纳入 `mcp_server.py` 只读自动识别白名单（默认免同目录写锁）。
2. **只读命令规范化**：明确多行/循环诊断脚本须显式传 `read_only=True`，减少对同 `cwd` 写任务的串行阻塞。
3. **一次性脚本防错约定**：多行 Python/JSON 脚本统一使用单引号 heredoc（`python3 - <<'PY'`），避免 `python3 -c "..."` 引号转义和 f-string 语法错误引发的无效重试。
4. **核心工程增强**：
   - `worker.py`：`collect_git_diff_stat` 截断超长 diff 时保留尾部统计汇总行（`N files changed, +X, -Y`）。
   - `db.py` / `worker.py`：默认保留期收紧至 7 天（`AGY_RETENTION_DAYS=7`），并新增任务总数上限裁剪（`AGY_RETENTION_MAX=500`），避免高频使用下日志与 SQLite 膨胀。

## 待观察项

### 项 5：单次 `agy` 任务粒度控制（暂缓硬约束，持续观察）

- **背景数据**：
  - 2026-12-16 ~ 12-17：7 次 `agy` 任务 100% 成功，整体缓存命中率 **97.9%**，均值耗时 8.7 分钟，最长单次（Wave B11）976 秒（16.3 分钟）。
  - 2026-12-18 ~ 12-20：6 次 `agy` 任务 100% 成功（0 次权限拒绝），综合缓存命中率 **88.7%**（`mmcp` 会话 `061ad972` 连续复用 5 次），均值耗时 **4.7 分钟**，最长 **7.3 分钟（437 秒）**，无一超过 900 秒，暂未触及拆分阈值。
- **候选方案**：对预计耗时超过 10 分钟的大型 Wave / 重构，拆分为“核心逻辑实现 + 数据/测试补齐”两段式执行并复用同一 `conversation_id`，在保持高缓存命中率的同时降低单次超时或大面积回滚风险。
- **观察指标**（后续项目推进中定期检查 `bus.db`）：
  - 单次 `agy` 任务超时（`exit_code=124`）或 `root agent idle` 触发频率；
  - 单次耗时超过 900 秒的任务占比及失败回滚成本；
  - 拆分后总耗时与 token 消耗是否显著优于单次大任务。
- **决策阈值**：若后续 20 次 `agy` 任务中出现 >= 2 次因单任务过重导致的超时或回滚，再将两段式拆分写入 `skills/agy-bus-orchestrator/SKILL.md` 作为默认编排规则；否则维持当前灵活粒度。
