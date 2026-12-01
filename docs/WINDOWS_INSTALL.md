# Windows 11 安装与启动说明

## 1. 前置条件

- Windows 11 (x64)
- Python 3.10+（在 PowerShell 中用 `python --version` 检查）
- Codex CLI 已安装且已完成 ChatGPT 登录（已验证版本：`codex-cli 0.150.1`）
- Git 已安装（用于只读工作区状态检查）

## 2. 创建独立虚拟环境并安装

项目运行时**零第三方依赖**（纯 Python 标准库），离线环境也可直接完成安装：

```powershell
# 从克隆仓库的上一级目录运行
cd .\codex-quota-guard

# 若尚未创建 .venv：
python -m venv .venv

# 方式 A（推荐，完全离线零依赖）：写入 .pth 与 quota-guard.cmd
.\.venv\Scripts\python.exe scripts\install_local.py

# 方式 B（有网络且安装了 setuptools 时可选）：
# .\.venv\Scripts\pip.exe install -e .
```

验证安装：

```powershell
.\.venv\Scripts\quota-guard.cmd --version
.\.venv\Scripts\quota-guard.cmd doctor
```

如需在任意终端直接使用 `quota-guard`，可将 虚拟环境中 `.venv\Scripts` 的绝对路径 添加到当前用户的 `PATH`（不会修改 Codex 全局配置）。

## 3. 配置文件（可选，严禁包含密钥）

默认无需任何配置文件即可工作。如需自定义阈值、轮询间隔或显式 `model_pool_map`：

1. 复制 [templates/config.example.json](../templates/config.example.json) 到 `%LOCALAPPDATA%\codex-quota-guard\config.json`（或通过 `--config` / `CODEX_QUOTA_GUARD_CONFIG` 指定路径）。
2. 加载器会自动拒绝任何包含 `token` / `secret` / `api_key` / `password` / `cookie` / `credential` 字段的配置。

## 4. 共享状态目录与文件

默认状态目录：`%LOCALAPPDATA%\codex-quota-guard\`（可通过 `CODEX_QUOTA_GUARD_STATE_DIR` 或 `--state-dir` 覆盖）：

- `cache.json`：原子写入的最新额度快照、状态机状态与去重周期键（多工程共享）。
- `events.jsonl`：去重后的状态变更与额度重置事件日志。
- `monitor.lock` + `monitor.lock.meta.json`：Windows `msvcrt` 内核排他锁与持有进程元数据。
- `monitor_status.json`：监控服务心跳与健康状态。

## 5. 启动本地监控服务

### 方式 A：前台终端运行（开发调试推荐）

```powershell
.\.venv\Scripts\quota-guard.cmd watch
```

单次轮询（刷新一次共享缓存后立即退出）：

```powershell
.\.venv\Scripts\quota-guard.cmd watch --once
```

### 方式 B：Windows 后台静默启动（PowerShell）

```powershell
Start-Process -WindowStyle Hidden `
  -FilePath (Resolve-Path .\.venv\Scripts\python.exe).Path `
  -ArgumentList "-m", "codex_quota_guard", "watch"
```

由于存在单实例 OS 排他锁，即使重复触发启动命令，第二个进程也会检测到锁已被占用并安全退出，不会产生重复上游查询。

### 方式 C：登录时自动启动（Windows 任务计划程序，可选）

如需开机登录后自动运行本地监控（无需管理员权限），可手动执行：

```powershell
$action = New-ScheduledTaskAction `
  -Execute (Resolve-Path .\.venv\Scripts\python.exe).Path `
  -Argument "-m codex_quota_guard watch"
$trigger = New-ScheduledTaskTrigger -AtLogOn
Register-ScheduledTask -TaskName "CodexQuotaGuardMonitor" -Action $action -Trigger $trigger -Description "Read-only local quota monitor for Codex"
```

停止监控只需在任务计划程序中结束任务或按 `Ctrl+C`（前台模式）；异常退出后内核会自动释放 `monitor.lock`，重新启动即可无缝恢复。
