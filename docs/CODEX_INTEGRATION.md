# Codex 集成指南（CLI / MCP / AGENTS.md）

> **安全原则**：本项目**不会自动修改**你的 `~/.codex/config.toml` 或任何已有 `AGENTS.md`。以下全部为只读参考示例，由你确认后手动合入。

---

## 1. 方案 A：CLI 集成

可执行命令：`quota-guard`（或 `.\.venv\Scripts\python.exe -m codex_quota_guard`）。

### 常用命令

| 命令 | 用途 | 备注 |
|---|---|---|
| `quota-guard status [--live] [--model M] [--json]` | 查看额度详情、瓶颈池、重置时间与建议策略 | 默认读本地监控缓存；`--live` 执行一次只读官方查询 |
| `quota-guard watch [--once] [--interval S] [--low-quota-interval S] [--json]` | 启动单实例本地监控服务 | 默认每 60 秒轮询，WARNING / DRAINING 时每 20 秒轮询，同时监听通知 |
| `quota-guard check [--live] [--model M] [--json]` | 脚本/自动化策略门禁检查 | 返回确定性退出码（见下表） |
| `quota-guard snapshot --project <DIR> [--json]` | 零 LLM 降级安全快照 | 模型无额度时保存 Git、额度及既有记录，标为 `snapshot_only` |
| `quota-guard handoff --project <DIR> ...` | 查看或增量更新 `.handoff/` | 支持记录任务、决策、阻塞项与已验证测试证据 |
| `quota-guard doctor [--project <DIR>] [--live] [--json]` | 全链路健康诊断 | 明确报告 Windows Desktop 主动控制限制 |
| `quota-guard mcp-serve [--project <DIR>]` | 以 stdio 模式启动本地 MCP Server | 供 Codex MCP 客户端拉起 |

### `quota-guard check` 退出状态码

下表的百分比为 5 小时窗口默认阈值。7 天窗口默认在剩余 10%、5%、3% 时依次进入 WARNING、DRAINING、STOP。两个窗口取更严格的状态。

| 退出码 | 含义 | 推荐脚本行为 |
|---|---|---|
| `0` | `NORMAL` (>20%) | 正常继续 |
| `10` | `WARNING` (10% < r <= 20%) | 缩小任务粒度，提高检查点频率 |
| `20` | `DRAINING` (5% < r <= 10%) | 禁止新大任务，开始收尾与完整交接 |
| `30` | `STOP` (<=5% 或 `EXHAUSTED`) | 停止新开发，保存快照/交接后安全结束 |
| `40` | `UNKNOWN` 或 `STALE` | 保守处理，禁止高消耗任务，检查监控服务 |
| `2` | 配置/参数/写入错误 | 修复配置或磁盘权限 |

---

## 2. 方案 B：本地 MCP Server 接入

本地 MCP Server（纯 Python 标准库 stdio JSON-RPC 2.0）提供四个工具：

1. `get_quota_status` — 优先读取本地监控缓存（避免每次调用触发上游查询）。
2. `get_execution_policy` — 返回状态机状态（`NORMAL`/`WARNING`/`DRAINING`/`STOP`/`UNKNOWN`/`STALE`）及允许/禁止动作清单。
3. `save_checkpoint` — 原子更新目标工程 `.handoff/` 四文件并附加当前缓存额度状态。
4. `get_handoff_status` — 检查 `.handoff/` 完整性、Git 偏移以及哪些历史测试仍为 `VALID_EVIDENCE` 或 `NEEDS_RERUN`。

### 接入步骤（手动确认后添加）

方式 1：将 [templates/codex-mcp.example.toml](../templates/codex-mcp.example.toml) 的片段追加到 `~/.codex/config.toml`，并将 `command` 改为本机虚拟环境中 Python 的绝对路径：

```toml
[mcp_servers.codex_quota_guard]
command = "C:\\path\\to\\codex-quota-guard\\.venv\\Scripts\\python.exe"
args = ["-m", "codex_quota_guard", "mcp-serve"]
startup_timeout_sec = 10
tool_timeout_sec = 15
```

方式 2：使用 Codex 官方子命令注册（由你手动执行）：

```powershell
codex mcp add codex_quota_guard -- "C:\path\to\codex-quota-guard\.venv\Scripts\python.exe" -m codex_quota_guard mcp-serve
```

建议配合常驻运行 `quota-guard watch`，这样 Codex 每次调用 MCP 工具时都以毫秒级读取本地缓存，零额外网络请求、零模型推理消耗。

---

## 3. 方案 C：AGENTS.md 行为规则接入

模板文件位于 [templates/AGENTS.quota-guard.md](../templates/AGENTS.quota-guard.md)。

接入方式（任选其一，**切勿直接覆盖原有规则**）：
- **单项目接入**：将 `templates/AGENTS.quota-guard.md` 的内容追加到目标工程根目录的 `AGENTS.md` 中。
- **全局接入**：经你确认后，将其追加到 `~/.codex/AGENTS.md`。

### 协作式约束的明确边界

- `AGENTS.md` 与 MCP 属于**协作式规则约束**：代理在阶段切换、启动高消耗任务前主动调用 `get_execution_policy` 并遵守状态机。
- 它**不能**在单次长达数分钟的模型内部推理中强制中断模型思考。
- 若本轮仍意外撞到 Usage Limit 导致最后一次语义交接未完成，可直接在终端运行：
  ```powershell
  .\.venv\Scripts\quota-guard.cmd snapshot --project "C:\path\to\your-repo"
  ```
  生成 `snapshot_only` 交接文件，供下一轮 Codex 通过 `.handoff/NEXT_PROMPT.md` 快速恢复。

---

## 4. 方案 D：关于主动控制与 Codex Desktop 会话的说明

在 Windows 11 上使用下列版本时（详见 [FEASIBILITY.md](FEASIBILITY.md)）：
- Windows 平台下 `codex-cli 0.150.1` 的 `codex app-server daemon` 报错 `only supported on Unix platforms`。
- 独立启动的 `codex app-server --stdio` 无法接入或向已运行的 Codex Desktop（`26.1120.6357.0`）会话发送 `turn/steer` 或 `turn/interrupt`。
- 因此本版本默认 `enable_active_control = false`，不使用未经验证的私有 IPC、不逆向客户端协议、不模拟键盘输入。
