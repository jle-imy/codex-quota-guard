"""Phase 5B: Minimal pure-stdlib local MCP server (stdio JSON-RPC 2.0).

Exposes four collaborative tools to Codex:
- `get_quota_status`
- `get_execution_policy`
- `save_checkpoint`
- `get_handoff_status`

Design constraints:
- Explicit UTF-8 at the stdio boundary on all platforms (prevents Windows GBK/cp936
  silent corruption of Chinese / Unicode handoff content).
- Prefers reading the local monitor cache (`<state_dir>/cache.json`) so MCP tool
  calls do NOT spam the official Codex rate-limits endpoint.
- Strict input validation: malformed/incomplete tool arguments return a single-call
  error (`isError=True`) and NEVER terminate the MCP server loop.
- Never writes non-JSON-RPC output to stdout (all diagnostics go to stderr).
"""

from __future__ import annotations

import io
import json
import sys
import time
from pathlib import Path
from typing import Any, TextIO

from . import __version__
from .config import ConfigError, GuardConfig, resolve_project_config
from .handoff import HandoffManager, HandoffStateReadError, HandoffWriteError, TestEvidenceRecord
from .models import GuardState, HandoffCompleteness, QuotaSnapshot, unix_to_iso
from .monitor import (
    build_cache_missing_snapshot,
    is_monitor_running,
    is_ordinary_usage_denied_for_account,
    read_cached_quota,
    record_ordinary_usage_gate,
)
from .quota_query import QuotaQueryService
from .state_machine import classify_snapshot, policy_for_state

MCP_PROTOCOL_VERSION = "2024-11-05"


def _require_int(obj: dict[str, Any], key: str, *, min_value: int | None = None) -> int:
    if key not in obj or obj[key] is None:
        raise ValueError(f"test_result.{key} is required and must be an integer")
    val = obj[key]
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"test_result.{key} must be an integer, got {type(val).__name__}")
    if min_value is not None and val < min_value:
        raise ValueError(f"test_result.{key} must be >= {min_value}")
    return val


def _optional_int(
    obj: dict[str, Any],
    key: str,
    *,
    default: int | None = None,
    min_value: int | None = None,
) -> int | None:
    if key not in obj or obj[key] is None:
        return default
    val = obj[key]
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"test_result.{key} must be an integer, got {type(val).__name__}")
    if min_value is not None and val < min_value:
        raise ValueError(f"test_result.{key} must be >= {min_value}")
    return val


def _ensure_utf8_stream(stream: TextIO, *, is_input: bool) -> TextIO:
    """Force explicit UTF-8 encoding on real OS stdio streams (critical on Windows zh-CN)."""
    reconfigure = getattr(stream, "reconfigure", None)
    if callable(reconfigure):
        try:
            if is_input:
                reconfigure(encoding="utf-8", errors="replace")
            else:
                reconfigure(encoding="utf-8", errors="strict", newline="\n")
            return stream
        except (OSError, ValueError, AttributeError):
            pass

    buf = getattr(stream, "buffer", None)
    if buf is not None:
        if is_input:
            return io.TextIOWrapper(buf, encoding="utf-8", errors="replace")
        return io.TextIOWrapper(buf, encoding="utf-8", errors="strict", newline="\n", write_through=True)
    return stream


def _tool_definitions() -> list[dict[str, Any]]:
    return [
        {
            "name": "get_quota_status",
            "description": (
                "Read current Codex subscription quota status from the local shared monitor cache "
                "(preferred, zero upstream API overhead). Never fabricates 100% on missing/unmapped data."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "model": {
                        "type": "string",
                        "description": (
                            "Optional model identifier. Only evaluates pools explicitly mapped in "
                            "official metadata or local config; unmapped models return UNKNOWN."
                        ),
                    },
                    "allow_live_fallback": {
                        "type": "boolean",
                        "default": False,
                        "description": (
                            "If true and no local monitor cache exists, perform one read-only "
                            "official app-server query. Keep false when monitor is running."
                        ),
                    },
                    "project_root": {
                        "type": "string",
                        "description": (
                            "Optional target project root whose safe data config "
                            "(thresholds, applicable_limit_ids, model_pool_map) should be applied."
                        ),
                    },
                },
                "additionalProperties": False,
            },
        },
        {
            "name": "get_execution_policy",
            "description": (
                "Return the current quota state machine policy (NORMAL, WARNING, DRAINING, STOP, "
                "UNKNOWN, STALE) and concrete rules on whether new tasks, subagents, or handoff "
                "wrap-up are permitted."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "model": {
                        "type": "string",
                        "description": "Optional explicitly mapped model identifier.",
                    },
                    "allow_live_fallback": {
                        "type": "boolean",
                        "default": False,
                        "description": "Optional single live fallback if local cache does not exist.",
                    },
                    "project_root": {
                        "type": "string",
                        "description": (
                            "Optional target project root whose safe data config "
                            "(thresholds, applicable_limit_ids, model_pool_map) should be applied."
                        ),
                    },
                },
                "additionalProperties": False,
            },
        },
        {
            "name": "save_checkpoint",
            "description": (
                "Incrementally update `<project_root>/.handoff/` (HANDOFF.md, state.json, "
                "TEST_RESULTS.md, NEXT_PROMPT.md) atomically with current engineering progress, "
                "decisions, verified test results, and cached quota state."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "project_root": {
                        "type": "string",
                        "description": "Absolute or relative path to the target project root.",
                    },
                    "project_goal": {"type": "string"},
                    "current_phase": {"type": "string"},
                    "current_task": {"type": "string"},
                    "completed_tasks": {"type": "array", "items": {"type": "string"}},
                    "add_completed_tasks": {"type": "array", "items": {"type": "string"}},
                    "pending_tasks": {"type": "array", "items": {"type": "string"}},
                    "design_decisions": {"type": "array", "items": {"type": "string"}},
                    "add_design_decisions": {"type": "array", "items": {"type": "string"}},
                    "known_issues": {"type": "array", "items": {"type": "string"}},
                    "blockers": {"type": "array", "items": {"type": "string"}},
                    "failed_attempts": {"type": "array", "items": {"type": "string"}},
                    "next_priorities": {"type": "array", "items": {"type": "string"}},
                    "completeness": {
                        "type": "string",
                        "enum": ["complete", "partial", "snapshot_only"],
                        "default": "partial",
                    },
                    "completeness_note": {"type": "string"},
                    "test_result": {
                        "type": "object",
                        "description": "Optional verified test execution record (never fabricate!).",
                        "properties": {
                            "command": {"type": "string"},
                            "passed": {"type": "integer"},
                            "failed": {"type": "integer"},
                            "skipped": {"type": "integer", "default": 0},
                            "exit_code": {"type": "integer"},
                            "failure_reason": {"type": "string"},
                            "notes": {"type": "string"},
                        },
                        "required": ["command", "passed", "failed"],
                    },
                },
                "additionalProperties": False,
            },
        },
        {
            "name": "get_handoff_status",
            "description": (
                "Inspect `<project_root>/.handoff/` completeness, live Git workspace state, and "
                "which recorded test results remain valid vs require re-running."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "project_root": {
                        "type": "string",
                        "description": "Optional path to the target project root.",
                    },
                },
                "additionalProperties": False,
            },
        },
    ]


class QuotaGuardMcpServer:
    """Minimal stdio MCP server backed by shared local monitor cache and HandoffManager."""

    def __init__(
        self,
        config: GuardConfig,
        *,
        default_project_root: str | Path | None = None,
        query_service: QuotaQueryService | None = None,
        clock_fn: Any = time.time,
    ) -> None:
        self.config = config
        self.default_project_root = (
            Path(default_project_root).resolve() if default_project_root else Path.cwd().resolve()
        )
        self._query_service = query_service or QuotaQueryService(config, clock_fn=clock_fn)
        self._clock = clock_fn

    def _resolve_quota(
        self,
        *,
        requested_model: str | None = None,
        allow_live_fallback: bool = False,
        config_override: GuardConfig | None = None,
    ) -> tuple[QuotaSnapshot, GuardState, bool, dict[str, Any]]:
        """Read cached quota first; optionally fall back to one live read if cache missing."""
        effective_cfg = config_override or self.config
        now = float(self._clock())
        monitor_running, monitor_meta = is_monitor_running(effective_cfg)
        cached = read_cached_quota(effective_cfg, now=now, requested_model=requested_model)
        if cached is not None:
            return cached.snapshot, cached.state, monitor_running, monitor_meta

        if allow_live_fallback:
            svc = (
                self._query_service
                if effective_cfg is self.config
                else QuotaQueryService(effective_cfg, clock_fn=self._clock)
            )
            prior_denied = is_ordinary_usage_denied_for_account(effective_cfg)
            snap = svc.query_once(
                requested_model=requested_model,
                prior_ordinary_usage_denied=prior_denied,
            )
            if snap.ordinary_usage_allowed is not None:
                record_ordinary_usage_gate(
                    effective_cfg,
                    snap.ordinary_usage_allowed,
                    observed_at=snap.queried_at,
                    source=snap.source,
                )
            state, checked = classify_snapshot(
                snap,
                effective_cfg.thresholds,
                weekly_thresholds=effective_cfg.weekly_thresholds,
                now=now,
                stale_after_seconds=effective_cfg.stale_after_seconds,
            )
            return checked, state, monitor_running, monitor_meta

        missing_snap, missing_state = build_cache_missing_snapshot(
            effective_cfg,
            now=now,
            requested_model=requested_model,
            missing_reason="monitor_cache_missing (start `quota-guard watch` or pass allow_live_fallback=true)",
        )
        return missing_snap, missing_state, monitor_running, monitor_meta

    def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        """Dispatch an MCP tool call and return an MCP `tools/call` result dict."""
        if arguments is not None and not isinstance(arguments, dict):
            err_payload = {
                "error": f"Tool arguments must be a JSON object, got {type(arguments).__name__}",
                "tool": name,
            }
            return {
                "isError": True,
                "content": [{"type": "text", "text": json.dumps(err_payload, ensure_ascii=False)}],
                "structuredContent": err_payload,
            }
        args = arguments if isinstance(arguments, dict) else {}
        try:
            if name == "get_quota_status":
                payload = self._tool_get_quota_status(args)
            elif name == "get_execution_policy":
                payload = self._tool_get_execution_policy(args)
            elif name == "save_checkpoint":
                payload = self._tool_save_checkpoint(args)
            elif name == "get_handoff_status":
                payload = self._tool_get_handoff_status(args)
            else:
                return {
                    "isError": True,
                    "content": [{"type": "text", "text": f"Unknown tool: {name}"}],
                }
            return {
                "isError": False,
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(payload, indent=2, ensure_ascii=False),
                    }
                ],
                "structuredContent": payload,
            }
        except (
            ConfigError,
            HandoffWriteError,
            HandoffStateReadError,
            KeyError,
            TypeError,
            ValueError,
            OSError,
        ) as exc:
            err_payload = {"error": str(exc), "tool": name}
            return {
                "isError": True,
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(err_payload, indent=2, ensure_ascii=False),
                    }
                ],
                "structuredContent": err_payload,
            }

    def _config_for_project_arg(self, args: dict[str, Any]) -> tuple[Path, GuardConfig]:
        raw_root = args.get("project_root")
        if raw_root is not None and not isinstance(raw_root, str):
            raise ValueError("project_root must be a string")
        project_root = Path(raw_root).resolve() if raw_root else self.default_project_root
        if raw_root:
            return project_root, resolve_project_config(self.config, project_root)
        return project_root, self.config

    def _tool_get_quota_status(self, args: dict[str, Any]) -> dict[str, Any]:
        model = args.get("model")
        if model is not None and not isinstance(model, str):
            raise ValueError("model must be a string")
        allow_live = args.get("allow_live_fallback", False)
        if not isinstance(allow_live, bool):
            raise ValueError("allow_live_fallback must be a boolean")
        _, target_cfg = self._config_for_project_arg(args)
        snapshot, state, monitor_running, _ = self._resolve_quota(
            requested_model=model if model else None,
            allow_live_fallback=allow_live,
            config_override=target_cfg,
        )
        return {
            "state": state.value,
            "monitor_running": monitor_running,
            "cache_path": str(target_cfg.cache_path),
            "snapshot": snapshot.to_dict(),
        }

    def _tool_get_execution_policy(self, args: dict[str, Any]) -> dict[str, Any]:
        model = args.get("model")
        if model is not None and not isinstance(model, str):
            raise ValueError("model must be a string")
        allow_live = args.get("allow_live_fallback", False)
        if not isinstance(allow_live, bool):
            raise ValueError("allow_live_fallback must be a boolean")
        _, target_cfg = self._config_for_project_arg(args)
        snapshot, state, monitor_running, _ = self._resolve_quota(
            requested_model=model if model else None,
            allow_live_fallback=allow_live,
            config_override=target_cfg,
        )
        policy = policy_for_state(
            state,
            thresholds=target_cfg.thresholds,
            weekly_thresholds=target_cfg.weekly_thresholds,
        )
        return {
            "state": state.value,
            "status": snapshot.status.value,
            "effective_remaining_percent": snapshot.effective_remaining_percent,
            "limiting_pool_id": snapshot.limiting_pool_id,
            "limiting_window": snapshot.limiting_window,
            "limiting_resets_at_iso": snapshot.limiting_resets_at_iso,
            "queried_at_iso": snapshot.queried_at_iso,
            "is_stale": snapshot.is_stale,
            "failure_reason": snapshot.failure_reason,
            "monitor_running": monitor_running,
            "policy": policy.to_dict(),
        }

    def _tool_save_checkpoint(self, args: dict[str, Any]) -> dict[str, Any]:
        project_root, target_cfg = self._config_for_project_arg(args)
        snapshot, state, _, _ = self._resolve_quota(
            allow_live_fallback=False,
            config_override=target_cfg,
        )

        completeness_raw = args.get("completeness", "partial")
        if not isinstance(completeness_raw, str):
            raise ValueError("completeness must be a string")
        completeness = HandoffCompleteness(completeness_raw)

        test_record: TestEvidenceRecord | None = None
        raw_test = args.get("test_result")
        if raw_test is not None:
            if not isinstance(raw_test, dict):
                raise ValueError("test_result must be an object")
            cmd_val = raw_test.get("command")
            if not isinstance(cmd_val, str) or not cmd_val.strip():
                raise ValueError("test_result.command is required and must be a non-empty string")
            passed = _require_int(raw_test, "passed", min_value=0)
            failed = _require_int(raw_test, "failed", min_value=0)
            skipped = _optional_int(raw_test, "skipped", default=0, min_value=0)
            assert skipped is not None
            exit_code = _optional_int(raw_test, "exit_code", default=None)
            failure_reason = raw_test.get("failure_reason")
            if failure_reason is not None and not isinstance(failure_reason, str):
                raise ValueError("test_result.failure_reason must be a string")
            notes = raw_test.get("notes")
            if notes is not None and not isinstance(notes, str):
                raise ValueError("test_result.notes must be a string")

            now = float(self._clock())
            test_record = TestEvidenceRecord(
                command=cmd_val.strip(),
                executed_at=now,
                executed_at_iso=unix_to_iso(now) or "",
                passed=passed,
                failed=failed,
                skipped=skipped,
                exit_code=exit_code,
                failure_reason=failure_reason if failure_reason else None,
                notes=notes if notes else None,
            )

        def _opt_str(key: str) -> str | None:
            val = args.get(key)
            if val is None:
                return None
            if not isinstance(val, str):
                raise ValueError(f"{key} must be a string")
            return val

        def _opt_str_list(key: str) -> list[str] | None:
            val = args.get(key)
            if val is None:
                return None
            if not isinstance(val, list) or not all(isinstance(x, str) for x in val):
                raise ValueError(f"{key} must be a list of strings")
            return list(val)

        manager = HandoffManager(project_root)
        saved = manager.save_checkpoint(
            project_goal=_opt_str("project_goal"),
            current_phase=_opt_str("current_phase"),
            current_task=_opt_str("current_task"),
            completed_tasks=_opt_str_list("completed_tasks"),
            add_completed_tasks=_opt_str_list("add_completed_tasks"),
            pending_tasks=_opt_str_list("pending_tasks"),
            design_decisions=_opt_str_list("design_decisions"),
            add_design_decisions=_opt_str_list("add_design_decisions"),
            known_issues=_opt_str_list("known_issues"),
            blockers=_opt_str_list("blockers"),
            failed_attempts=_opt_str_list("failed_attempts"),
            next_priorities=_opt_str_list("next_priorities"),
            test_record=test_record,
            quota_snapshot=snapshot,
            guard_state=state,
            completeness=completeness,
            completeness_note=_opt_str("completeness_note"),
            now=float(self._clock()),
        )
        return {
            "saved": True,
            "handoff_dir": str(manager.handoff_dir),
            "handoff_completeness": saved["handoff_completeness"],
            "updated_at_iso": saved["updated_at_iso"],
            "quota_state": saved["quota"]["state"],
            "git_head": saved["git"].get("head_commit_short"),
            "git_dirty": saved["git"].get("is_dirty"),
        }

    def _tool_get_handoff_status(self, args: dict[str, Any]) -> dict[str, Any]:
        raw_root = args.get("project_root")
        if raw_root is not None and not isinstance(raw_root, str):
            raise ValueError("project_root must be a string")
        project_root = (
            Path(raw_root).resolve() if raw_root else self.default_project_root
        )
        manager = HandoffManager(project_root)
        return manager.get_status()

    def handle_message(self, message: dict[str, Any]) -> dict[str, Any] | None:
        """Handle a single JSON-RPC 2.0 MCP message; returns None for notifications."""
        msg_id = message.get("id")
        method = message.get("method")
        params = message.get("params") if isinstance(message.get("params"), dict) else {}

        # Notifications have no id and require no response.
        if msg_id is None:
            return None

        if method == "initialize":
            client_version = params.get("protocolVersion")
            negotiated = (
                str(client_version) if isinstance(client_version, str) else MCP_PROTOCOL_VERSION
            )
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "protocolVersion": negotiated,
                    "capabilities": {
                        "tools": {"listChanged": False},
                    },
                    "serverInfo": {
                        "name": "codex-quota-guard",
                        "version": __version__,
                    },
                },
            }

        if method == "ping":
            return {"jsonrpc": "2.0", "id": msg_id, "result": {}}

        if method == "tools/list":
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {"tools": _tool_definitions()},
            }

        if method == "tools/call":
            tool_name = str(params.get("name", ""))
            tool_args = params.get("arguments")
            result = self.call_tool(tool_name, tool_args)
            return {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": result,
            }

        if method in ("resources/list", "prompts/list"):
            key = "resources" if method.startswith("resources") else "prompts"
            return {"jsonrpc": "2.0", "id": msg_id, "result": {key: []}}

        return {
            "jsonrpc": "2.0",
            "id": msg_id,
            "error": {
                "code": -32601,
                "message": f"Method not found: {method}",
            },
        }

    def serve_stdio(
        self,
        stdin: TextIO | None = None,
        stdout: TextIO | None = None,
    ) -> int:
        """Run the newline-delimited UTF-8 JSON-RPC 2.0 MCP server loop over stdio."""
        in_stream = _ensure_utf8_stream(sys.stdin, is_input=True) if stdin is None else stdin
        out_stream = _ensure_utf8_stream(sys.stdout, is_input=False) if stdout is None else stdout

        for raw_line in in_stream:
            line = raw_line.strip()
            if not line:
                continue
            try:
                message = json.loads(line)
            except json.JSONDecodeError as exc:
                err = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
                out_stream.write(json.dumps(err, ensure_ascii=False) + "\n")
                out_stream.flush()
                continue

            if not isinstance(message, dict):
                continue

            try:
                response = self.handle_message(message)
            except Exception as exc:  # noqa: BLE001
                print(f"[codex-quota-guard mcp] unhandled error: {exc}", file=sys.stderr, flush=True)
                if message.get("id") is not None:
                    response = {
                        "jsonrpc": "2.0",
                        "id": message.get("id"),
                        "error": {"code": -32603, "message": f"Internal error: {exc}"},
                    }
                else:
                    response = None

            if response is not None:
                out_stream.write(json.dumps(response, ensure_ascii=False) + "\n")
                out_stream.flush()
        return 0
