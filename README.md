# Codex Quota Guard

一个给 Windows 11 上的 Codex CLI / Desktop 用的本地额度监控与进度交接小工具。

用 Codex 跑长任务时，最麻烦的事情就是代码改到一半突然撞到 Usage Limit：改动散在工作区里，哪些测试还有效也说不清，等额度重置回来开新会话，又得把上下文和进度从头交代一遍。

这个项目的思路很直接：**不绕过限额，也不靠付费 API**，而是趁着还有一点余量的时候，让 Codex 自己提前知道“快见底了”，主动缩小任务、收尾并把进度写进项目的 `.handoff/` 目录，方便下一轮无缝接着干。整个核心只用 Python 标准库实现，运行时**零第三方依赖**（Python 3.10+）。

---

## 它能做什么

1. **低频只读查额度，多项目共用一份缓存**
   通过官方 `codex app-server --stdio` 的只读 JSON-RPC 接口查询剩余额度（不碰 Cookie，不消耗模型推理），由单个后台监控进程定期刷新到 `%LOCALAPPDATA%\codex-quota-guard\cache.json`。多个项目同时用时直接读本地缓存，不会重复请求上游。

2. **双窗口状态机分级刹车**
   同时看 5 小时滚动窗口和 7 天周窗口，多额度池并存时按最紧的那个算，默认阈值如下（可在配置里自定义）：

   | 状态 | 5 小时窗口剩余 | 7 天周窗口剩余 | 建议行为 | `check` 退出码 |
   | --- | --- | --- | --- | --- |
   | `NORMAL` | `> 20%` | `> 10%` | 正常推进 | `0` |
   | `WARNING` | `10% ~ 20%` | `5% ~ 10%` | 缩小任务粒度，勤写检查点 | `10` |
   | `DRAINING` | `5% ~ 10%` | `3% ~ 5%` | 不开新大坑，开始收尾和写交接 | `20` |
   | `STOP` | `<= 5%` 或耗尽 | `<= 3%` 或耗尽 | 停止新改动，保存交接/快照后结束 | `30` |
   | `UNKNOWN` / `STALE` | 查不到 / 未映射 / 缓存过期 | 同左 | 保守处理，禁止高消耗任务 | `40` |

3. **项目内 `.handoff/` 自主交接 + 兜底快照**
   在目标仓库下维护四个交接文件：`HANDOFF.md`、`state.json`、`TEST_RESULTS.md`、`NEXT_PROMPT.md`。
   - 会结合当前 Git 状态判断之前的测试记录还算不算数：代码没动过标 `VALID_EVIDENCE`，动过就自动标 `NEEDS_RERUN`，避免下一轮重复跑测试或误信过期结果。
   - 如果还是不幸在最后一步耗尽了额度、模型来不及写总结，可以直接在终端跑 `quota-guard snapshot`，零 LLM 消耗自动把 Git 状态、额度快照和已有任务记录存成 `snapshot_only` 兜底文件。

4. **通过 MCP + `AGENTS.md` 接入 Codex**
   内置纯标准库 stdio MCP Server，暴露 `get_quota_status`、`get_execution_policy`、`save_checkpoint`、`get_handoff_status` 四个工具。配合 `templates/AGENTS.quota-guard.md` 的规则片段，Codex 在开大任务或切换阶段前会自动查一次本地缓存策略，毫秒级返回。

---

## 快速开始（Windows 11）

前置环境：Windows 11、Python 3.10+、Git，以及已安装并登录 ChatGPT 的 Codex CLI。

### 1. 克隆并离线安装到虚拟环境

```powershell
git clone https://github.com/jle-imy/codex-quota-guard.git
cd codex-quota-guard

python -m venv .venv
# 零依赖离线注册包与 quota-guard.cmd
.\.venv\Scripts\python.exe scripts\install_local.py
```

先跑一下环境自检（加 `--live` 会做一次只读官方接口测试）：

```powershell
.\.venv\Scripts\quota-guard.cmd doctor
.\.venv\Scripts\quota-guard.cmd doctor --live
```

### 2. 启动后台监控 & 常用命令

```powershell
# 1) 启动单实例本地监控（默认 60 秒轮询，低额度时切到 20 秒；可单独开个终端或挂计划任务）
.\.venv\Scripts\quota-guard.cmd watch

# 2) 查看当前剩余额度、瓶颈窗口和重置时间
.\.venv\Scripts\quota-guard.cmd status

# 3) 脚本/门禁检查（支持 --json 和确定性退出码）
.\.venv\Scripts\quota-guard.cmd check --json

# 4) 在目标仓库记录一次交接，或额度耗尽时做零 LLM 兜底快照
.\.venv\Scripts\quota-guard.cmd handoff --project "C:\path\to\your-repo" --phase "Refactor" --task "Split config loader"
.\.venv\Scripts\quota-guard.cmd snapshot --project "C:\path\to\your-repo"
```

---

## 接入 Codex（MCP + AGENTS.md）

本工具**不会擅自改写**你的 `~/.codex/config.toml` 或任何已有 `AGENTS.md`，全部提供只读模板由你自己决定怎么加：

1. **注册本地 MCP Server**（也可以把 `templates/codex-mcp.example.toml` 的片段追加到 `~/.codex/config.toml`，并填入实际安装路径）：
   ```powershell
   codex mcp add codex_quota_guard -- "C:\path\to\codex-quota-guard\.venv\Scripts\python.exe" -m codex_quota_guard mcp-serve
   ```
2. **追加协作规则**：将 [templates/AGENTS.quota-guard.md](templates/AGENTS.quota-guard.md) 里的规则片段按需追加到目标项目的 `AGENTS.md`（或全局 `~/.codex/AGENTS.md`）。

更完整的配置说明、Windows 开机自启任务计划写法以及自定义阈值示例，见：
- [docs/WINDOWS_INSTALL.md](docs/WINDOWS_INSTALL.md)
- [docs/CODEX_INTEGRATION.md](docs/CODEX_INTEGRATION.md)

---

## 几个设计原则

- **绝不把“不知道”当成 100%**：查询失败、字段缺失、缓存过期或未配置模型映射时，一律保守返回 `UNKNOWN` / `STALE`，不靠字符串猜模型属于哪个额度池。
- **配置防呆与安全边界**：加载配置时会主动拒绝包含 `token` / `secret` / `api_key` / `cookie` 等字段的文件；项目目录里的 `quota-guard.json` 也不能覆盖可执行文件路径或状态目录。
- **针对 Windows 的稳健读写**：监控服务用 `msvcrt.locking` 做内核排他锁防止多开重复轮询，缓存和交接文件都走“同目录临时文件 + `fsync` + 共享锁重试 `os.replace`”，进程异常退出后锁会自动释放。
- **不越权操作 Git**：只读检查工作区状态，绝不替你自动 `git add` 或 `git commit`。

---

## 已知局限与不做的事

先把边界说清楚，避免预期落差：

- **无法强行打断正在进行的长推理**：MCP 和 `AGENTS.md` 属于协作式约束，只能在模型调工具或切换步骤时生效，在耗尽前刹车属于尽力保证（best-effort）。
- **无法从外部接管 Windows 版 Codex Desktop 已有会话**：目前 Windows 上 `codex app-server daemon` 不受支持（仅 Unix 可用），Desktop 也没有公开控制接口，因此不做逆向私有 IPC 或模拟键鼠。
- **模型到额度池没有官方映射字段**：`model/list` 目前不返回 `limitId`。默认按账号下所有额度池取最严的那个；如果你显式传 `--model <name>` 但没在配置里写 `model_pool_map`，会直接返回 `UNKNOWN`。
- **明确不做的功能**：不绕过 Usage Limit、不自动消耗重置券、不自动切账号/切模型、不强杀 Codex 进程，也不做重型 GUI。

---

## 运行测试与检查

```powershell
# 运行全部离线合成测试（默认跳过需要联网/真实登录的只读用例）
.\.venv\Scripts\python.exe -m unittest discover -s tests

# 运行零依赖静态检查（AST、类型标注与防误提交密钥检查）
.\.venv\Scripts\python.exe scripts\lint.py
```

---

## 项目结构与延伸文档

```text
.
├── src/codex_quota_guard/
│   ├── atomic_io.py       # Windows 原子写入重试与内核排他文件锁
│   ├── cli.py             # CLI 子命令与退出码
│   ├── codex_rpc.py       # codex app-server --stdio 只读 JSON-RPC 客户端
│   ├── config.py          # 配置校验与防密钥护栏
│   ├── handoff.py         # .handoff/ 交接管理、测试有效性判断与降级快照
│   ├── mcp_server.py      # 纯标准库 stdio MCP Server
│   ├── models.py          # 数据模型与序列化
│   ├── monitor.py         # 单实例后台监控与共享缓存
│   ├── quota_query.py     # 多池归一化、模型映射与过期判定
│   └── state_machine.py   # 双窗口状态机、重置识别与事件去重
├── templates/             # AGENTS.md 规则片段、配置与 MCP 接入示例
├── scripts/               # 离线安装脚本与静态检查脚本
├── tests/                 # 单元测试、并发/异常恢复回归测试与只读实时验证
└── docs/
    ├── WINDOWS_INSTALL.md     # Windows 11 安装、配置与后台自启说明
    ├── CODEX_INTEGRATION.md   # CLI / MCP / AGENTS.md 接入指南
    ├── FEASIBILITY.md         # Codex 官方接口与 Windows 限制调研记录
    └── TEST_REPORT.md         # 测试覆盖范围与本地验证方法
```

## License

[MIT](LICENSE)
