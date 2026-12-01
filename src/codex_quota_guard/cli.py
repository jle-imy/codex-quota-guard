"""Phase 5A: Command-line interface for Codex Quota Guard (`quota-guard`).

Exit codes for `check`:
- 0  : NORMAL
- 10 : WARNING
- 20 : DRAINING
- 30 : STOP (or EXHAUSTED)
- 40 : UNKNOWN or STALE
- 2  : Configuration, argument, or runtime error
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from . import __version__
from .atomic_io import LockAlreadyHeldError
from .codex_rpc import CodexAppServerClient, CodexExecutableNotFoundError, CodexRpcError, find_codex_executable
from .config import ConfigError, GuardConfig, load_config
from .handoff import HandoffManager, HandoffStateReadError, HandoffWriteError, TestEvidenceRecord
from .mcp_server import QuotaGuardMcpServer
from .models import GuardState, HandoffCompleteness, QuotaSnapshot, StateTransitionEvent, unix_to_iso
from .monitor import (
    QuotaMonitor,
    build_cache_missing_snapshot,
    is_monitor_running,
    is_ordinary_usage_denied_for_account,
    read_cached_quota,
    read_recent_events,
    record_ordinary_usage_gate,
)
from .quota_query import QuotaQueryService
from .state_machine import classify_snapshot, policy_for_state

EXIT_CODES: dict[GuardState, int] = {
    GuardState.NORMAL: 0,
    GuardState.WARNING: 10,
    GuardState.DRAINING: 20,
    GuardState.STOP: 30,
    GuardState.UNKNOWN: 40,
    GuardState.STALE: 40,
}


def _emit_json(data: Any) -> None:
    print(json.dumps(data, indent=2, ensure_ascii=False))


def _resolve_current_quota(
    config: GuardConfig,
    *,
    live: bool = False,
    requested_model: str | None = None,
) -> tuple[QuotaSnapshot, GuardState, bool, str]:
    now = time.time()
    monitor_running, _ = is_monitor_running(config)

    if live:
        service = QuotaQueryService(config)
        cached = read_cached_quota(config, now=now, requested_model=requested_model)
        prev_snap = cached.snapshot if cached else None
        prior_denied = is_ordinary_usage_denied_for_account(config, cached_record=cached)
        snap = service.query_once(
            requested_model=requested_model,
            previous_snapshot=prev_snap,
            prior_ordinary_usage_denied=prior_denied,
        )
        if snap.ordinary_usage_allowed is not None:
            record_ordinary_usage_gate(
                config,
                snap.ordinary_usage_allowed,
                observed_at=snap.queried_at,
                source=snap.source,
            )
        state, checked = classify_snapshot(
            snap,
            config.thresholds,
            weekly_thresholds=config.weekly_thresholds,
            now=now,
            stale_after_seconds=config.stale_after_seconds,
        )
        return checked, state, monitor_running, "live"

    cached = read_cached_quota(config, now=now, requested_model=requested_model)
    if cached is not None:
        return cached.snapshot, cached.state, monitor_running, "cache"

    missing_snap, missing_state = build_cache_missing_snapshot(
        config,
        now=now,
        requested_model=requested_model,
    )
    origin = "ordinary_usage_gate" if missing_state == GuardState.STOP else "cache_missing"
    return missing_snap, missing_state, monitor_running, origin


def _cmd_status(args: argparse.Namespace, config: GuardConfig) -> int:
    snapshot, state, monitor_running, origin = _resolve_current_quota(
        config,
        live=args.live,
        requested_model=args.model,
    )
    policy = policy_for_state(
        state,
        thresholds=config.thresholds,
        weekly_thresholds=config.weekly_thresholds,
    )
    payload = {
        "origin": origin,
        "monitor_running": monitor_running,
        "state": state.value,
        "snapshot": snapshot.to_dict(),
        "policy": policy.to_dict(),
        "recent_events": [e.to_dict() for e in read_recent_events(config, limit=5)],
    }
    if args.json:
        _emit_json(payload)
        return 0

    rem = (
        f"{snapshot.effective_remaining_percent:.1f}%"
        if snapshot.effective_remaining_percent is not None
        else "UNKNOWN"
    )
    print(f"Codex Quota Guard v{__version__}")
    print(f"  State       : {state.value} (data status: {snapshot.status.value}, origin: {origin})")
    print(f"  Remaining   : {rem}")
    if snapshot.limiting_pool_id:
        win = snapshot.limiting_window or "n/a"
        mins = (
            f"{snapshot.limiting_window_duration_mins}m"
            if snapshot.limiting_window_duration_mins is not None
            else "n/a"
        )
        print(
            f"  Limiting    : pool={snapshot.limiting_pool_id} window={win} ({mins}) "
            f"resets_at={snapshot.limiting_resets_at_iso or 'n/a'}"
        )
    print(f"  Queried At  : {snapshot.queried_at_iso} (stale={snapshot.is_stale})")
    print(f"  Monitor     : {'running' if monitor_running else 'stopped'} ({config.state_dir})")
    if snapshot.model_mapping.requested_model:
        print(
            f"  Model Map   : model={snapshot.model_mapping.requested_model} "
            f"status={snapshot.model_mapping.status}"
        )
    if snapshot.failure_reason:
        print(f"  Reason      : {snapshot.failure_reason}")
    if snapshot.pools:
        print("  Pools:")
        for pid, pool in sorted(snapshot.pools.items()):
            parts: list[str] = []
            for w in pool.windows():
                dur = f"/{w.window_duration_mins}m" if w.window_duration_mins else ""
                parts.append(
                    f"{w.name}{dur}={w.remaining_percent:.1f}% rem (used {w.used_percent:.1f}%)"
                )
            print(f"    - {pid}: {', '.join(parts) if parts else 'no windows'}")
    print(f"  Policy      : {policy.summary}")
    return 0


def _cmd_check(args: argparse.Namespace, config: GuardConfig) -> int:
    snapshot, state, monitor_running, origin = _resolve_current_quota(
        config,
        live=args.live,
        requested_model=args.model,
    )
    policy = policy_for_state(
        state,
        thresholds=config.thresholds,
        weekly_thresholds=config.weekly_thresholds,
    )
    code = EXIT_CODES[state]
    payload = {
        "exit_code": code,
        "origin": origin,
        "monitor_running": monitor_running,
        "state": state.value,
        "status": snapshot.status.value,
        "effective_remaining_percent": snapshot.effective_remaining_percent,
        "limiting_pool_id": snapshot.limiting_pool_id,
        "limiting_window": snapshot.limiting_window,
        "limiting_resets_at_iso": snapshot.limiting_resets_at_iso,
        "is_stale": snapshot.is_stale,
        "failure_reason": snapshot.failure_reason,
        "policy": policy.to_dict(),
    }
    if args.json:
        _emit_json(payload)
    else:
        rem = (
            f"{snapshot.effective_remaining_percent:.1f}%"
            if snapshot.effective_remaining_percent is not None
            else "UNKNOWN"
        )
        print(f"[{state.value}] remaining={rem} exit_code={code} — {policy.summary}")
        if snapshot.failure_reason:
            print(f"  detail: {snapshot.failure_reason}")
    return code


def _cmd_watch(args: argparse.Namespace, config: GuardConfig) -> int:
    def _log_event(evt: StateTransitionEvent) -> None:
        if args.json:
            print(json.dumps({"event": evt.to_dict()}, ensure_ascii=False), flush=True)
        else:
            print(
                f"[{evt.occurred_at_iso}] EVENT {evt.event_type}: "
                f"{evt.from_state} -> {evt.to_state} | {evt.reason}",
                flush=True,
            )

    monitor = QuotaMonitor(config, on_event=_log_event)

    def _handle_sig(signum: int, _frame: Any) -> None:
        monitor.stop()

    try:
        signal.signal(signal.SIGINT, _handle_sig)
        signal.signal(signal.SIGTERM, _handle_sig)
    except (ValueError, OSError):
        pass

    try:
        if args.once:
            res = monitor.run_once()
            if args.json:
                _emit_json(
                    {
                        "mode": "once",
                        "state": res.state.value,
                        "snapshot": res.snapshot.to_dict(),
                        "policy": res.policy.to_dict(),
                        "events": [e.to_dict() for e in res.events],
                    }
                )
            else:
                rem = (
                    f"{res.snapshot.effective_remaining_percent:.1f}%"
                    if res.snapshot.effective_remaining_percent is not None
                    else "UNKNOWN"
                )
                print(
                    f"[{res.state.value}] poll complete (remaining={rem}, "
                    f"cache={config.cache_path})"
                )
            return 0

        if not args.json:
            adaptive_interval = min(
                config.poll_interval_seconds,
                config.low_quota_poll_interval_seconds,
            )
            print(
                f"Starting Codex Quota Guard monitor (interval={config.poll_interval_seconds:.0f}s, "
                f"low_quota_interval={adaptive_interval:.0f}s, "
                f"state_dir={config.state_dir}). Press Ctrl+C to stop.",
                flush=True,
            )
        cycles = monitor.run_forever(max_cycles=args.max_cycles)
        if not args.json:
            print(f"Monitor stopped cleanly after {cycles} poll cycle(s).")
        return 0
    except LockAlreadyHeldError as exc:
        err = {
            "error": str(exc),
            "already_running": True,
            "holder": exc.holder_info,
        }
        if args.json:
            _emit_json(err)
        else:
            pid = exc.holder_info.get("pid", "unknown")
            print(f"Monitor is already running (pid={pid}, lock={config.lock_path}).", file=sys.stderr)
        return 1


def _cmd_snapshot(args: argparse.Namespace, config: GuardConfig) -> int:
    project_root = Path(args.project).resolve()
    snapshot, state, _, _ = _resolve_current_quota(config, live=args.live)
    manager = HandoffManager(project_root)
    try:
        saved = manager.create_safety_snapshot(
            quota_snapshot=snapshot,
            guard_state=state,
            reason=args.reason,
        )
    except (HandoffWriteError, HandoffStateReadError, ValueError) as exc:
        if args.json:
            _emit_json(
                {
                    "error": str(exc),
                    "failed_file": getattr(exc, "failed_file", getattr(exc, "state_path", None)),
                }
            )
        else:
            print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if args.json:
        _emit_json({"handoff_dir": str(manager.handoff_dir), "state": saved})
    else:
        if saved.get("recovery_mode"):
            print(f"Preserved existing .handoff/ files and wrote isolated recovery snapshot to {manager.handoff_dir}")
            print(f"  Existing Err : {saved.get('existing_state_error')}")
            print(f"  Recovery     : {', '.join(saved.get('recovery_files', []))}")
        else:
            print(f"Saved zero-LLM safety snapshot to {manager.handoff_dir}")
        print(f"  Completeness : {saved['handoff_completeness']} (semantic handoff incomplete)")
        print(f"  Quota State  : {saved['quota']['state']}")
        print(
            f"  Git          : branch={saved['git'].get('branch')} "
            f"head={saved['git'].get('head_commit_short')} "
            f"dirty={saved['git'].get('is_dirty')}"
        )
    return 0


def _cmd_handoff(args: argparse.Namespace, config: GuardConfig) -> int:
    project_root = Path(args.project).resolve()
    manager = HandoffManager(project_root)

    is_update = any(
        [
            args.goal is not None,
            args.phase is not None,
            args.task is not None,
            args.add_completed,
            args.pending is not None,
            args.decision,
            args.issue is not None,
            args.blocker is not None,
            args.failed_attempt is not None,
            args.priority is not None,
            args.test_command is not None,
            args.complete,
        ]
    )

    if args.status or not is_update:
        status = manager.get_status()
        if args.json:
            _emit_json(status)
        else:
            if not status["exists"]:
                print(f"No .handoff/ state found in {project_root}")
                return 0
            if status.get("state_corrupted"):
                print(f"Handoff Status: CORRUPTED ({status['handoff_dir']})")
                print(f"  Error        : {status.get('state_read_error')}")
                return 0
            print(f"Handoff Status: {status.get('project_id', 'unknown')} ({status['handoff_dir']})")
            print(f"  Phase        : {status.get('current_phase')}")
            print(f"  Active Task  : {status.get('current_task') or 'n/a'}")
            print(f"  Completeness : {status.get('handoff_completeness')}")
            print(f"  Updated At   : {status.get('updated_at_iso')}")
            te = status["test_evidence_summary"]
            print(
                f"  Tests        : total={te['total_records']} valid={te['valid_records']} "
                f"needs_rerun={te['needs_rerun']}"
            )
        return 0

    snapshot, state, _, _ = _resolve_current_quota(config, live=args.live)
    test_record: TestEvidenceRecord | None = None
    if args.test_command:
        now = time.time()
        test_record = TestEvidenceRecord(
            command=args.test_command,
            executed_at=now,
            executed_at_iso=unix_to_iso(now) or "",
            passed=args.test_passed,
            failed=args.test_failed,
            skipped=args.test_skipped,
            exit_code=args.test_exit_code,
            failure_reason=args.test_failure_reason,
        )

    completeness = (
        HandoffCompleteness.COMPLETE if args.complete else HandoffCompleteness.PARTIAL
    )
    try:
        saved = manager.save_checkpoint(
            project_goal=args.goal,
            current_phase=args.phase,
            current_task=args.task,
            add_completed_tasks=args.add_completed or None,
            pending_tasks=args.pending,
            add_design_decisions=args.decision or None,
            known_issues=args.issue,
            blockers=args.blocker,
            failed_attempts=args.failed_attempt,
            next_priorities=args.priority,
            test_record=test_record,
            quota_snapshot=snapshot,
            guard_state=state,
            completeness=completeness,
        )
    except (HandoffWriteError, HandoffStateReadError, ValueError) as exc:
        if args.json:
            _emit_json(
                {
                    "error": str(exc),
                    "failed_file": getattr(exc, "failed_file", getattr(exc, "state_path", None)),
                }
            )
        else:
            print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if args.json:
        _emit_json({"handoff_dir": str(manager.handoff_dir), "state": saved})
    else:
        print(
            f"Updated .handoff/ in {manager.handoff_dir} "
            f"(completeness={saved['handoff_completeness']}, quota={saved['quota']['state']})"
        )
    return 0


def _cmd_doctor(args: argparse.Namespace, config: GuardConfig) -> int:
    checks: dict[str, Any] = {}
    overall_ok = True

    checks["python"] = {
        "ok": True,
        "version": platform.python_version(),
        "executable": sys.executable,
        "platform": platform.platform(),
    }

    try:
        codex_path = find_codex_executable(config.codex_executable)
        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0
        ver_proc = subprocess.run(
            [codex_path, "--version"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=10,
            check=False,
            creationflags=creationflags,
        )
        ver_text = (ver_proc.stdout or ver_proc.stderr).strip().splitlines()
        checks["codex_cli"] = {
            "ok": ver_proc.returncode == 0,
            "path": codex_path,
            "version": ver_text[-1] if ver_text else "unknown",
        }
        if ver_proc.returncode != 0:
            overall_ok = False
    except (CodexExecutableNotFoundError, OSError, subprocess.TimeoutExpired) as exc:
        checks["codex_cli"] = {"ok": False, "error": str(exc)}
        overall_ok = False

    monitor_running, monitor_meta = is_monitor_running(config)
    cached = read_cached_quota(config)
    checks["monitor"] = {
        "ok": True,
        "running": monitor_running,
        "state_dir": str(config.state_dir),
        "cache_exists": config.cache_path.exists(),
        "cached_state": cached.state.value if cached else None,
        "cached_is_stale": cached.snapshot.is_stale if cached else None,
        "holder": monitor_meta,
    }

    manager = HandoffManager(Path(args.project).resolve())
    handoff_status = manager.get_status()
    checks["handoff"] = {
        "ok": True,
        "project_root": handoff_status["project_root"],
        "exists": handoff_status["exists"],
        "completeness": handoff_status["handoff_completeness"],
        "files_present": handoff_status["files_present"],
    }

    checks["desktop_active_control"] = {
        "supported": False,
        "note": (
            "Windows Codex CLI does not support `codex app-server daemon` (Unix-only); "
            "external control of running Codex Desktop sessions is unsupported. "
            "Use CLI + Local Monitor + MCP + AGENTS.md collaborative mode."
        ),
    }

    if args.live:
        try:
            with CodexAppServerClient(
                codex_executable=config.codex_executable,
                timeout_seconds=config.rpc_timeout_seconds,
            ) as client:
                acc = client.read_account(refresh_token=False)
                rl = client.read_rate_limits()
            from .quota_query import parse_rate_limits_response

            snap = parse_rate_limits_response(
                rl,
                model_pool_map=config.model_pool_map,
                applicable_limit_ids=config.applicable_limit_ids,
            )
            checks["live_probe"] = {
                "ok": True,
                "account_redacted": acc,
                "status": snap.status.value,
                "effective_remaining_percent": snap.effective_remaining_percent,
                "limiting_pool_id": snap.limiting_pool_id,
                "limiting_window": snap.limiting_window,
            }
        except (CodexRpcError, OSError) as exc:
            checks["live_probe"] = {"ok": False, "error": str(exc)}
            overall_ok = False

    report = {
        "version": __version__,
        "overall_ok": overall_ok,
        "config": config.to_dict(),
        "checks": checks,
    }
    if args.json:
        _emit_json(report)
    else:
        print(f"Codex Quota Guard Doctor (v{__version__}) — {'OK' if overall_ok else 'ISSUES FOUND'}")
        print(f"  Python    : {checks['python']['version']} ({checks['python']['executable']})")
        cli_info = checks["codex_cli"]
        if cli_info["ok"]:
            print(f"  Codex CLI : {cli_info['version']} ({cli_info['path']})")
        else:
            print(f"  Codex CLI : FAIL ({cli_info.get('error')})")
        mon = checks["monitor"]
        print(
            f"  Monitor   : running={mon['running']} cache={mon['cache_exists']} "
            f"state={mon['cached_state']} stale={mon['cached_is_stale']}"
        )
        hf = checks["handoff"]
        print(
            f"  Handoff   : exists={hf['exists']} completeness={hf['completeness']} "
            f"root={hf['project_root']}"
        )
        print("  Desktop   : active session takeover NOT supported on Windows (collaborative MCP/CLI mode)")
        if "live_probe" in checks:
            lp = checks["live_probe"]
            if lp["ok"]:
                print(
                    f"  Live RPC  : OK (status={lp['status']}, "
                    f"remaining={lp['effective_remaining_percent']}%)"
                )
            else:
                print(f"  Live RPC  : FAIL ({lp.get('error')})")
    return 0 if overall_ok else 1


def _cmd_mcp_serve(args: argparse.Namespace, config: GuardConfig) -> int:
    server = QuotaGuardMcpServer(config, default_project_root=Path(args.project).resolve())
    return server.serve_stdio()


def _non_negative_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"must be an integer, got {value!r}") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0, got {parsed}")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="quota-guard",
        description="Codex Quota Guard — local quota awareness, monitoring, and autonomous handoff.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("--config", default=None, help="Path to JSON config file (no secrets).")
    parser.add_argument("--state-dir", default=None, help="Override shared state directory.")
    parser.add_argument("--codex-bin", default=None, help="Override Codex CLI executable path.")

    sub = parser.add_subparsers(dest="command", required=True)

    p_status = sub.add_parser("status", help="Show current quota status (cache by default).")
    p_status.add_argument("--live", action="store_true", help="Perform a read-only live RPC query.")
    p_status.add_argument("--model", default=None, help="Optional explicitly mapped model name.")
    p_status.add_argument("--json", action="store_true", help="Emit JSON output.")

    p_check = sub.add_parser(
        "check",
        help="Evaluate quota policy gate with deterministic exit codes (0/10/20/30/40).",
    )
    p_check.add_argument("--live", action="store_true", help="Perform a read-only live RPC query.")
    p_check.add_argument("--model", default=None, help="Optional explicitly mapped model name.")
    p_check.add_argument("--json", action="store_true", help="Emit JSON output.")

    p_watch = sub.add_parser("watch", help="Run the single-instance local quota monitor service.")
    p_watch.add_argument("--once", action="store_true", help="Run a single poll cycle and exit.")
    p_watch.add_argument(
        "--interval",
        type=float,
        default=None,
        help="Override poll interval in seconds (min 5, default 60).",
    )
    p_watch.add_argument(
        "--low-quota-interval",
        type=float,
        default=None,
        help="Override adaptive poll interval in seconds during WARNING/DRAINING (min 5, default 20).",
    )
    p_watch.add_argument(
        "--max-cycles",
        type=int,
        default=None,
        help="Optional maximum poll cycles before clean exit (useful for tests).",
    )
    p_watch.add_argument("--json", action="store_true", help="Emit JSON output.")

    p_snap = sub.add_parser(
        "snapshot",
        help="Write a zero-LLM safety snapshot to .handoff/ (marks semantic handoff incomplete).",
    )
    p_snap.add_argument("--project", default=".", help="Target project root directory.")
    p_snap.add_argument("--live", action="store_true", help="Query live quota instead of cache.")
    p_snap.add_argument(
        "--reason",
        default="Local zero-LLM safety snapshot triggered via CLI.",
        help="Reason recorded in handoff completeness note.",
    )
    p_snap.add_argument("--json", action="store_true", help="Emit JSON output.")

    p_handoff = sub.add_parser("handoff", help="Inspect or incrementally update .handoff/ files.")
    p_handoff.add_argument("--project", default=".", help="Target project root directory.")
    p_handoff.add_argument("--status", action="store_true", help="Inspect current .handoff/ status.")
    p_handoff.add_argument("--live", action="store_true", help="Query live quota instead of cache.")
    p_handoff.add_argument("--goal", default=None, help="Set current project goal.")
    p_handoff.add_argument("--phase", default=None, help="Set current development phase.")
    p_handoff.add_argument("--task", default=None, help="Set active task.")
    p_handoff.add_argument(
        "--add-completed",
        action="append",
        default=[],
        help="Append a completed task (repeatable).",
    )
    p_handoff.add_argument(
        "--pending",
        action="append",
        default=None,
        help="Set pending tasks list (repeatable).",
    )
    p_handoff.add_argument(
        "--decision",
        action="append",
        default=[],
        help="Append a key design decision and rationale (repeatable).",
    )
    p_handoff.add_argument("--issue", action="append", default=None, help="Set known issues.")
    p_handoff.add_argument("--blocker", action="append", default=None, help="Set blockers.")
    p_handoff.add_argument(
        "--failed-attempt",
        action="append",
        default=None,
        help="Set attempted-but-failed approaches.",
    )
    p_handoff.add_argument(
        "--priority",
        action="append",
        default=None,
        help="Set next task priorities.",
    )
    p_handoff.add_argument("--test-command", default=None, help="Record a verified test command.")
    p_handoff.add_argument("--test-passed", type=_non_negative_int, default=0, help="Verified passed test count (>= 0).")
    p_handoff.add_argument("--test-failed", type=_non_negative_int, default=0, help="Verified failed test count (>= 0).")
    p_handoff.add_argument("--test-skipped", type=_non_negative_int, default=0, help="Verified skipped count (>= 0).")
    p_handoff.add_argument("--test-exit-code", type=int, default=None, help="Test exit code.")
    p_handoff.add_argument("--test-failure-reason", default=None, help="Failure reason if failed.")
    p_handoff.add_argument(
        "--complete",
        action="store_true",
        help="Mark handoff_completeness as `complete`.",
    )
    p_handoff.add_argument("--json", action="store_true", help="Emit JSON output.")

    p_doctor = sub.add_parser("doctor", help="Diagnose local environment, monitor, and handoff health.")
    p_doctor.add_argument("--project", default=".", help="Project root to inspect for .handoff/.")
    p_doctor.add_argument(
        "--live",
        action="store_true",
        help="Run a read-only official app-server RPC check (redacted).",
    )
    p_doctor.add_argument("--json", action="store_true", help="Emit JSON output.")

    p_mcp = sub.add_parser("mcp-serve", help="Start the local stdio MCP server for Codex.")
    p_mcp.add_argument(
        "--project",
        default=".",
        help="Default project root when MCP calls omit project_root.",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    reconf = getattr(sys.stdout, "reconfigure", None)
    if callable(reconf):
        try:
            reconf(encoding="utf-8", errors="replace")
        except (OSError, ValueError, AttributeError):
            pass

    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = load_config(
            args.config,
            state_dir_override=args.state_dir,
            codex_executable_override=args.codex_bin,
            poll_interval_override=getattr(args, "interval", None),
            low_quota_poll_interval_override=getattr(args, "low_quota_interval", None),
            project_dir=getattr(args, "project", None),
        )
    except ConfigError as exc:
        if getattr(args, "json", False):
            _emit_json({"error": str(exc)})
        else:
            print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    handlers = {
        "status": _cmd_status,
        "check": _cmd_check,
        "watch": _cmd_watch,
        "snapshot": _cmd_snapshot,
        "handoff": _cmd_handoff,
        "doctor": _cmd_doctor,
        "mcp-serve": _cmd_mcp_serve,
    }
    return handlers[args.command](args, config)


if __name__ == "__main__":
    raise SystemExit(main())
