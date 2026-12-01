# 测试覆盖与验证方法

在项目根目录完成虚拟环境安装后，可运行以下两项检查。

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests
.\.venv\Scripts\python.exe scripts\lint.py
```

默认测试使用合成额度数据和临时文件。`tests/test_live_readonly.py` 中的真实接口用例仅在显式设置 `CODEX_QUOTA_GUARD_LIVE_TEST=1` 时运行。

## 离线测试覆盖

| # | 测试场景 | 对应测试文件与用例 |
|---|---|---|
| 1 | 正常额度 (>20%) | `test_quota_query.py::test_normal_single_pool_picks_lower_remaining_window`, `test_cli_and_mcp.py::test_cli_check_exit_codes_for_all_states` |
| 2 | 20% / 10% / 5% 精确边界值（含自定义阈值） | `test_state_machine.py::test_exact_boundary_values_20_10_5`, `test_custom_configurable_thresholds` |
| 3 | 多额度池取最低剩余百分比 | `test_quota_query.py::test_multi_pool_takes_minimum_remaining`, `test_explicit_config_model_mapping_uses_minimum_of_mapped_pools` |
| 4 | 未知模型额度（拒绝字符串猜测，返回 `UNKNOWN`） | `test_quota_query.py::test_unknown_model_never_guesses_by_string`, `test_cli_and_mcp.py::test_cli_check_exit_codes_for_all_states` |
| 5 | 查询超时（有限次重试 + 指数退避，不返回 100%） | `test_quota_query.py::test_query_timeout_and_failure_with_bounded_backoff` |
| 6 | 查询失败 / 字段缺失（不解释为 100%，保留上次有效值标为 `STALE`） | `test_quota_query.py::test_missing_fields_never_interpreted_as_100_percent`, `test_query_timeout_and_failure_with_bounded_backoff` |
| 7 | 数据过期 (`STALE` 与保守策略) | `test_quota_query.py::test_staleness_detection`, `test_state_machine.py::test_unknown_and_stale_policies_are_conservative`, `test_monitor.py::test_abnormal_exit_crash_recovery_via_os_lock` |
| 8 | 额度突然从 15% 降至 0% (`WARNING` 直达 `STOP`) | `test_state_machine.py::test_sudden_drop_from_15_to_0_jumps_straight_to_stop` |
| 9 | 额度重置（发射 `QUOTA_RESET` 并重置周期去重键） | `test_state_machine.py::test_quota_reset_emits_event_and_rearms_cycle_dedup` |
| 10 | 监控服务异常退出与恢复（真实子进程 `os._exit(99)`） | `test_monitor.py::test_abnormal_exit_crash_recovery_via_os_lock` |
| 11 | 重复通知去重与稀疏更新元数据保留 | `test_quota_query.py::test_sparse_notification_merge_preserves_metadata`, `test_state_machine.py::test_duplicate_notifications_deduplicated_within_same_cycle`, `test_monitor.py::test_monitor_merges_duplicate_notifications_without_duplicate_events` |
| 12 | 多工程并发读共享缓存 + 单实例监控防重复轮询 | `test_monitor.py::test_monitor_single_instance_prevents_duplicate_polling`, `test_multi_project_concurrent_cache_reads` |
| 13 | 交接文件写入失败（结构化报错且不破坏既有 `state.json`） | `test_handoff.py::test_handoff_write_failure_surfaces_structured_error_without_corrupting_existing` |
| 14 | Windows 文件锁（`msvcrt.locking` 排他锁 + WinError 32/5 重试与临时文件清理） | `test_atomic_io_windows.py`（全部 3 个用例） |
| 15 | Git 工作区存在未提交修改（只读记录、失效旧测试、不自动提交） | `test_handoff.py::test_incremental_checkpoint_and_test_evidence_invalidation_on_dirty_git` |
| 16 | 模型无法完成最后一次交接（零 LLM `snapshot_only` 降级） | `test_handoff.py::test_degraded_zero_llm_safety_snapshot_when_model_out_of_quota`, `test_cli_and_mcp.py::test_cli_handoff_and_snapshot_commands` |
| 17 | 不支持现有 Desktop 会话控制 | `test_cli_and_mcp.py::test_cli_doctor_reports_desktop_control_limitation` |
| 18 | MCP stdio 协议与全部 4 个工具 + 配置文件拒绝密钥字段 | `test_cli_and_mcp.py::test_mcp_server_stdio_protocol_and_all_four_tools`, `test_quota_query.py::test_config_rejects_secrets` |

`tests/test_dual_window_thresholds.py` 还覆盖 5 小时与 7 天窗口的独立阈值，以及 CLI、MCP 和监控服务对同一快照的判定。`tests/test_monitor.py` 验证低额度时缩短轮询间隔，以及通知在等待期间改变间隔的行为。
