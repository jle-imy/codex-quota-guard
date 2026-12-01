# Windows 上的 Codex 额度接口与集成限制

以下结果来自 Windows 11 上的 `codex-cli 0.150.1` 和 Codex Desktop `26.1120.6357.0`。项目使用 Python 3.10+ 标准库，通过子进程与本地 CLI 通信。

## App Server 协议与 Windows 进程通信方式调查

通过官方命令 `codex app-server generate-json-schema` 导出了 `codex-cli 0.150.1` 的完整 JSON Schema（v1 + v2），并实测了进程通信方式：

| 通信方式 / 命令 | Windows 11 实测结果 | 说明 |
|---|---|---|
| `codex app-server --stdio` | **可用（推荐）** | 标准输入输出换行分隔 JSON-RPC 2.0，握手 `initialize` -> `initialized` 稳定成功 |
| `codex app-server daemon` | **不可用（平台限制）** | 实测报错：`Error: codex app-server daemon lifecycle is only supported on Unix platforms` |
| `codex app-server proxy --sock` | **不可用（依赖 Unix daemon）** | 仅用于代理到 Unix domain socket 守护进程 |
| `codex app-server --listen ws://IP:PORT` | 协议支持（按需） | 仅作用于自行启动的独立 app-server，不会接管已运行的 Desktop 会话 |

### 重点接口 Schema 核查结果（来自 `codex-cli 0.150.1` 官方 Schema）

1. **`account/rateLimits/read`**（Request/Response）
   - 返回 `GetAccountRateLimitsResponse`：
     - `rateLimits`: `RateLimitSnapshot`（向后兼容单池视图）
     - `rateLimitsByLimitId`: `Record<string, RateLimitSnapshot> | null`（多池视图，按 `limit_id` 索引，例如 `"codex"`）
     - `rateLimitResetCredits`: `{ availableCount, credits }`（只读展示，本项目**绝不调用** `account/rateLimitResetCredit/consume`）
   - 每个 `RateLimitSnapshot` 包含：
     - `limitId`, `limitName`, `planType`
     - `primary`: `{ usedPercent: int, windowDurationMins: int | null, resetsAt: int | null }`
     - `secondary`: `{ usedPercent: int, windowDurationMins: int | null, resetsAt: int | null }`
     - `credits`: `{ hasCredits, unlimited, balance }`
     - `individualLimit`: `{ limit, remainingPercent, resetsAt, used } | null`
     - `rateLimitReachedType`: 枚举或 `null`（例如 `"rate_limit_reached"`）
     - `spendControlReached`: `bool | null`
2. **`account/rateLimits/updated`**（Server Notification）
   - Schema 明确说明：*"Sparse rolling rate-limit update. Clients should merge available values into the most recent `account/rateLimits/read` response or refetch that snapshot. Nullable account metadata may be unavailable in a rolling update and does not clear a previously observed value."*
   - 仅在**同一个 app-server 连接内发生轮次消耗**时由该 server 推送。
3. **`turn/steer`**（Request）
   - `TurnSteerParams` 必需字段：`threadId`, `expectedTurnId`（前置条件，必须匹配当前活跃轮次）, `input: UserInput[]`。
   - 仅能作用于**同一 app-server 实例拥有的活跃轮次**。
4. **`turn/interrupt`**（Request）
   - `TurnInterruptParams` 必需字段：`threadId`, `turnId`。同样仅作用于同一 app-server 拥有的活跃轮次。
5. **`thread/resume`**（Request）
   - 用于在当前 app-server 连接中恢复已保存的会话线程；若目标线程正被其他写入进程占用，会触发活跃写入冲突，不能用于安全劫持正在运行的 Desktop 会话。

---

## 八项核心可行性实测结论

| # | 验证项 | 实测结论 | 实测证据与工程影响 |
|---|---|---|---|
| 1 | **能否通过官方接口获得真实额度** | **可行** | `codex app-server --stdio` 执行 `account/rateLimits/read` 返回当前账号的额度快照。 |
| 2 | **能否区分短周期、长周期以及模型专属额度** | **短/长周期可行；模型专属池协议支持但需显式字段** | 实测返回 `primary`（`windowDurationMins: 300`，5 小时窗口）和 `secondary`（`windowDurationMins: 10080`，7 天窗口）。多个额度池可通过 `rateLimitsByLimitId` 中不同的键区分。 |
| 3 | **能否获得额度重置时间** | **可行** | `primary.resetsAt` 与 `secondary.resetsAt` 均为精确的 Unix 秒级时间戳。 |
| 4 | **能否直接读取指定模型适用的额度池** | **当前官方协议未提供显式映射** | 实测 `model/list`（含 `includeHidden: true`）返回的 `Model` Schema 中**不包含任何 `limitId` 或额度池归属字段**。因此严格遵守约束：**绝不通过字符串猜测模型所属额度池**；当显式指定未映射模型时返回 `UNKNOWN`（并附带账户原始额度池供诊断），仅支持协议未来显式字段或用户手动配置的 `model_pool_map`。 |
| 5 | **额度变化通知能否在独立监控进程中接收** | **不能跨进程被动接收** | Windows 上无共享 `codex app-server daemon`。独立启动的 `codex app-server --stdio` 仅收到 `remoteControl/status/changed`，不会收到其他 CLI/Desktop 进程触发的 `account/rateLimits/updated`。因此监控进程需**监听通知 + 低频轮询 `account/rateLimits/read`（默认 60 秒）**。 |
| 6 | **能否接入已经运行的 Codex Desktop 会话** | **不可行（官方未支持）** | Windows 下 `codex app-server daemon` 明确不支持，Desktop `26.1120.6357.0` 未暴露公开官方控制套接字。本项目不逆向内部 IPC，不模拟键鼠。 |
| 7 | **能否向正在运行的轮次发送收尾指令** | **仅限自托管 app-server；不可控外部 Desktop 会话** | `turn/steer` / `turn/interrupt` 要求同一 app-server 持有 `threadId` 与 `expectedTurnId`。对现有 Desktop/独立 CLI 会话无法从外部强制注入。 |
| 8 | **额度查询是否会额外消耗模型推理额度** | **不会** | 连续两次调用 `account/rateLimits/read`，返回的 `primary.usedPercent` 与 `secondary.usedPercent` 完全一致，未创建 thread/turn，无任何模型推理调用。 |

---

## 架构决策结论

1. **额度采集层**：使用官方 `codex app-server --stdio` 只读调用 `account/rateLimits/read`，同时支持合并长连接上收到的稀疏 `account/rateLimits/updated` 通知；默认每 60 秒轮询，进入 WARNING 或 DRAINING 后每 20 秒轮询。
2. **模型与额度池策略**：
   - 未指定模型（默认账户级监控）：评估所有已确认有效额度池的 `primary`、`secondary`（及存在时的 `individualLimit`），按各窗口的阈值判定状态，并标注触发最严格状态的额度池和窗口。
   - 指定 `--model`：仅使用协议显式声明或本地配置 `model_pool_map` 中明确绑定的额度池；若无确认映射，绝不猜测，明确返回 `UNKNOWN`（原因：`model_pool_unmapped`）。
3. **集成方案**：由于 Windows 下无法安全接入已运行的 Codex Desktop 会话，项目通过 CLI、本地共享监控服务、MCP Server 和 AGENTS.md 向代理提供额度状态与交接工具。
4. **安全与只读边界**：绝不读取 `~/.codex/auth.json` 等凭据文件，绝不调用 `account/rateLimitResetCredit/consume`，绝不修改用户全局 Codex 配置或覆盖现有 `AGENTS.md`。
