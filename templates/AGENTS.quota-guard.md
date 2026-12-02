# Codex Quota Guard — Agent Operating Rules (Collaborative Policy)

> **重要说明（协作式约束边界）**：  
> 本规则依赖 `AGENTS.md` 与本地 MCP / CLI 工具协同生效。它不能保证模型在单次长推理内部立即中断，也不能强行接管已运行的 Windows Codex Desktop 会话。目标是尽早感知低额度风险、在安全边界完成收尾与交接，最大化利用已有订阅额度。

## 1. 任务恢复优先读交接文件

在开始或恢复一个项目会话时：
1. 若工作区存在 `.handoff/`，**优先阅读** `.handoff/NEXT_PROMPT.md`、`.handoff/HANDOFF.md`、`.handoff/state.json` 与 `.handoff/TEST_RESULTS.md`，不要重新通读全部历史对话。
2. 调用 `get_handoff_status` 检查哪些测试仍为 `VALID_EVIDENCE`、哪些因代码变动标记为 `NEEDS_RERUN`。
3. 若 `handoff_completeness` 为 `snapshot_only`，说明上一轮未能完成语义总结；修改代码前先运行 `git status` 与 `git diff` 核实未完成改动。

## 2. 额度检查时机

- 开始新的开发阶段前，调用 MCP 工具 `get_execution_policy`（或运行 `quota-guard check`）。
- 启动高消耗任务（大范围重构、长推理分析、多子代理并行、全量重跑测试）前，必须先检查 `get_execution_policy`。
- **跨时段或限流中断后恢复会话，必须实际重新调用 `get_execution_policy`**：严禁直接复用上一轮对话上下文、历史工具输出或 `.handoff/` 中保存的旧 `STOP` / 低额度快照；若历史记录中的 `limiting_resets_at_iso` 已过期或 `queried_at_iso` 明显早于当前时间，更不可凭记忆宣称“刚检查过仍为 `STOP`”。
- 不要绕过监控缓存频繁触发实时上游查询；优先读取本地监控服务缓存。

## 3. 严格遵守额度状态机

| 状态 | 默认阈值（5 小时短窗 / 7 天周窗） | 必须遵守的行为策略 |
|---|---|---|
| `NORMAL` | 5h `> 20%` 且 周 `> 10%` | 正常执行任务；允许开启新模块与子代理；在重要里程碑调用 `save_checkpoint` 更新 `.handoff/`。 |
| `WARNING` | 5h `10%~20%` 或 周 `5%~10%` | 缩小任务粒度；**禁止开启大型独立任务或非必要子代理**；提高 `save_checkpoint` 更新频率；尽量收尾当前模块。 |
| `DRAINING` | 5h `5%~10%` 或 周 `3%~5%` | **禁止开启新任务及非必要子代理**；仅完成当前模块必要收尾；保存已验证的测试证据到 `.handoff/TEST_RESULTS.md`；调用 `save_checkpoint(..., completeness="complete")` 生成完整交接报告；准备结束本轮。 |
| `STOP` | 5h `<= 5%`、周 `<= 3%` 或已耗尽 | **禁止开启任何新开发或高消耗推理任务**；不重复运行已有有效证据的测试；保存必要交接信息（若无法完成则提示用户/脚本执行 `quota-guard snapshot`）；在安全边界立即结束本轮。 |
| `UNKNOWN` / `STALE` | 未知或缓存过期 | **严禁假设剩余 100%**；禁止开启新的高消耗任务；保留最近有效状态并提示检查本地监控服务（`quota-guard doctor`）。 |

## 4. 增量交接与测试证据纪律

- **增量更新**：在每个重要里程碑即通过 `save_checkpoint` 更新 `.handoff/`，不要等到最后 5% 才开始写交接报告。
- **禁止伪造测试结果**：仅记录实际执行过的测试命令、时间、通过/失败/跳过数和失败原因。
- **避免重复验证**：对 `.handoff/TEST_RESULTS.md` 中标记为 `VALID_EVIDENCE` 且相关代码、依赖和运行环境未发生变化的测试，不重复执行；一旦相关代码/依赖/环境变化，必须重新验证受影响测试。
- **Git 安全**：不要为了交接而自动 `git add -A` 或提交密钥、私有文件及无关改动。
