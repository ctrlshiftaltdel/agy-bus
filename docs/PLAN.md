# agy-bus 演进与观察计划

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
