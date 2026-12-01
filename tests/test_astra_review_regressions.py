"""Regression tests covering all 13 findings (7 P1 + 6 P2) from docs/ASTRA_REVIEW.md."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from codex_quota_guard.atomic_io import (
    ProcessFileLock,
    _ensure_lock_file_size,
    _try_lock_byte,
    _unlock_byte,
)
from codex_quota_guard.cli import main as cli_main
from codex_quota_guard.codex_rpc import CodexAppServerClient, CodexRpcError, CodexRpcTimeoutError
from codex_quota_guard.config import ENV_STATE_DIR, GuardConfig, RetryConfig, ThresholdConfig, load_config
from codex_quota_guard.handoff import (
    HandoffManager,
    HandoffStateReadError,
    TestEvidenceRecord,
    evaluate_test_validity,
    inspect_git_workspace,
)
from codex_quota_guard.mcp_server import QuotaGuardMcpServer
from codex_quota_guard.models import GuardState, HandoffCompleteness, QuotaDataStatus
from codex_quota_guard.monitor import QuotaMonitor, read_cached_quota
from codex_quota_guard.quota_query import merge_sparse_rate_limit_update, parse_rate_limits_response
from codex_quota_guard.state_machine import QuotaStateMachine


def _pool(
    limit_id: str,
    primary_used: int | None = 10,
    secondary_used: int | None = 10,
    reached_type: str | None = None,
) -> dict[str, Any]:
    return {
        "limitId": limit_id,
        "limitName": f"Pool {limit_id}",
        "planType": "plus",
        "primary": (
            {"usedPercent": primary_used, "windowDurationMins": 300, "resetsAt": 1800000000}
            if primary_used is not None
            else None
        ),
        "secondary": (
            {"usedPercent": secondary_used, "windowDurationMins": 10080, "resetsAt": 1800500000}
            if secondary_used is not None
            else None
        ),
        "rateLimitReachedType": reached_type,
        "spendControlReached": False,
    }


def _init_git_repo(repo: Path) -> None:
    subprocess.run(["git", "init"], cwd=str(repo), check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=str(repo), check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Tester"], cwd=str(repo), check=True, capture_output=True)
    (repo / "main.py").write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "main.py"], cwd=str(repo), check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=str(repo), check=True, capture_output=True)


class TestAstraP1Regressions(unittest.TestCase):
    def test_p1_1_ordinary_usage_disallowed_forces_stop_and_requires_explicit_recovery(self) -> None:
        # New protocol (0.171+): ordinaryUsageAllowed=false even when windows have 90% left
        denied_payload = {
            "ordinaryUsageAllowed": False,
            "rateLimits": _pool("codex", primary_used=10, secondary_used=10),
            "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
        }
        sm = QuotaStateMachine(ThresholdConfig(), stale_after_seconds=180.0)
        snap_denied = parse_rate_limits_response(denied_payload, queried_at=1000.0)
        res_denied = sm.evaluate(snap_denied, now=1000.0)
        self.assertEqual(snap_denied.status, QuotaDataStatus.EXHAUSTED)
        self.assertEqual(res_denied.state, GuardState.STOP)
        self.assertFalse(res_denied.policy.allow_new_tasks)
        self.assertTrue(res_denied.policy.should_stop_turn)

        # Field temporarily becomes unavailable (None/omitted) after denial -> MUST NOT recover to NORMAL!
        unconfirmed_payload = {
            "rateLimits": _pool("codex", primary_used=10, secondary_used=10),
            "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
        }
        snap_unconfirmed = parse_rate_limits_response(unconfirmed_payload, queried_at=1030.0)
        res_unconfirmed = sm.evaluate(snap_unconfirmed, now=1030.0)
        self.assertEqual(res_unconfirmed.state, GuardState.STOP)
        self.assertIn("unconfirmed", res_unconfirmed.snapshot.failure_reason or "")

        # Explicit ordinaryUsageAllowed=true confirms recovery -> NORMAL
        allowed_payload = {
            "ordinaryUsageAllowed": True,
            "rateLimits": _pool("codex", primary_used=10, secondary_used=10),
            "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
        }
        snap_allowed = parse_rate_limits_response(allowed_payload, queried_at=1060.0)
        res_allowed = sm.evaluate(snap_allowed, now=1060.0)
        self.assertEqual(res_allowed.state, GuardState.NORMAL)
        self.assertEqual(res_allowed.snapshot.effective_remaining_percent, 90.0)

        # Old protocol (0.150.1) never saw denial -> evaluates windows normally
        sm_old = QuotaStateMachine(ThresholdConfig(), stale_after_seconds=180.0)
        res_old = sm_old.evaluate(snap_unconfirmed, now=1030.0)
        self.assertEqual(res_old.state, GuardState.NORMAL)

    def test_p1_2_mapped_model_cache_read_preserves_failure_and_staleness(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            now = [1000.0]
            cfg = GuardConfig(
                state_dir=Path(td),
                stale_after_seconds=180.0,
                retry=RetryConfig(max_retries=0),
                model_pool_map={"my-model": ["pool_a"]},
            )

            class _FlakyClient:
                is_running = True

                def __init__(self) -> None:
                    self.calls = 0

                def start(self) -> dict[str, Any]:
                    return {}

                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]:
                    self.calls += 1
                    if self.calls == 1:
                        return {"rateLimitsByLimitId": {"pool_a": _pool("pool_a", primary_used=10)}}
                    raise CodexRpcError("backend unreachable")

                def close(self) -> None:
                    pass

            client = _FlakyClient()
            monitor = QuotaMonitor(cfg, client_factory=lambda _cb: client, clock_fn=lambda: now[0])
            monitor._lock.acquire()
            try:
                # Poll 1 succeeds at t=1000
                r1 = monitor.poll_once()
                self.assertEqual(r1.state, GuardState.NORMAL)

                # Poll 2 fails at t=1060 (still inside 180s window!)
                now[0] = 1060.0
                r2 = monitor.poll_once()
                self.assertEqual(r2.state, GuardState.STALE)
            finally:
                monitor._lock.release()

            # Read at t=1070: BOTH account read AND mapped model read MUST be STALE with original queried_at & error!
            acct = read_cached_quota(cfg, now=1070.0)
            model_rec = read_cached_quota(cfg, now=1070.0, requested_model="my-model")
            unmapped_rec = read_cached_quota(cfg, now=1070.0, requested_model="unknown-model")
            assert acct is not None and model_rec is not None and unmapped_rec is not None

            self.assertEqual(acct.state, GuardState.STALE)
            self.assertEqual(model_rec.state, GuardState.STALE)
            self.assertTrue(model_rec.snapshot.is_stale)
            self.assertEqual(model_rec.snapshot.queried_at, 1000.0)
            self.assertIn("backend unreachable", model_rec.snapshot.failure_reason or "")
            self.assertEqual(unmapped_rec.state, GuardState.UNKNOWN)

    def test_p1_3_shared_cache_respects_reading_projects_applicable_limit_ids(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "shared_state"
            proj2_dir = Path(td) / "project_b"
            proj2_dir.mkdir()

            # Monitor watches pool_a (90% remaining); payload also contains exhausted pool_b
            mon_cfg = GuardConfig(
                state_dir=state_dir,
                applicable_limit_ids=["pool_a"],
                retry=RetryConfig(max_retries=0),
            )
            payload = {
                "rateLimitsByLimitId": {
                    "pool_a": _pool("pool_a", primary_used=10, secondary_used=10),
                    "pool_b": _pool("pool_b", primary_used=100, secondary_used=100, reached_type="rate_limit_reached"),
                }
            }

            class _StaticClient:
                is_running = True
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]: return payload
                def close(self) -> None: pass

            QuotaMonitor(mon_cfg, client_factory=lambda _cb: _StaticClient()).run_once()

            # Project 2 selects pool_b via applicable_limit_ids (WITHOUT --model)
            proj2_cfg = GuardConfig(state_dir=state_dir, applicable_limit_ids=["pool_b"])
            rec = read_cached_quota(proj2_cfg)
            assert rec is not None
            self.assertEqual(rec.state, GuardState.STOP)
            self.assertEqual(rec.snapshot.status, QuotaDataStatus.EXHAUSTED)

            # Verify MCP tool for Project 2 returns STOP
            mcp = QuotaGuardMcpServer(proj2_cfg, default_project_root=proj2_dir)
            pol = mcp.call_tool("get_execution_policy", {})["structuredContent"]
            self.assertEqual(pol["state"], "STOP")

            # Verify CLI check for Project 2 (using project quota-guard.json) exits 30 (STOP)
            (proj2_dir / "quota-guard.json").write_text(
                json.dumps({"applicable_limit_ids": ["pool_b"]}), encoding="utf-8"
            )
            buf = io.StringIO()
            with redirect_stdout(buf):
                old_cwd = os.getcwd()
                try:
                    os.chdir(proj2_dir)
                    code = cli_main(["--state-dir", str(state_dir), "check", "--json"])
                finally:
                    os.chdir(old_cwd)
            self.assertEqual(code, 30)
            self.assertEqual(json.loads(buf.getvalue())["state"], "STOP")

    def test_p1_4_missing_or_unreadable_required_pool_returns_unknown_unless_known_exhausted(self) -> None:
        # Case A: pool_b missing, pool_a has 90% -> MUST be UNKNOWN (not NORMAL!)
        raw_missing = {"rateLimitsByLimitId": {"pool_a": _pool("pool_a", primary_used=10)}}
        snap_missing = parse_rate_limits_response(
            raw_missing,
            queried_at=1000.0,
            requested_model="dual-pool-model",
            model_pool_map={"dual-pool-model": ["pool_a", "pool_b"]},
        )
        self.assertEqual(snap_missing.status, QuotaDataStatus.UNKNOWN)
        self.assertIsNone(snap_missing.effective_remaining_percent)
        self.assertIn("missing=pool_b", snap_missing.failure_reason or "")

        # Case B: pool_b present but has NO readable windows -> MUST be UNKNOWN (not NORMAL!)
        raw_unreadable = {
            "rateLimitsByLimitId": {
                "pool_a": _pool("pool_a", primary_used=10),
                "pool_b": _pool("pool_b", primary_used=None, secondary_used=None),
            }
        }
        snap_unreadable = parse_rate_limits_response(
            raw_unreadable,
            queried_at=1000.0,
            requested_model="dual-pool-model",
            model_pool_map={"dual-pool-model": ["pool_a", "pool_b"]},
        )
        self.assertEqual(snap_unreadable.status, QuotaDataStatus.UNKNOWN)
        self.assertIsNone(snap_unreadable.effective_remaining_percent)
        self.assertIn("unreadable=pool_b", snap_unreadable.failure_reason or "")

        # Case C: pool_a is already EXHAUSTED while pool_b is missing -> preserve definite EXHAUSTED (STOP)!
        raw_exhausted = {
            "rateLimitsByLimitId": {
                "pool_a": _pool("pool_a", primary_used=100, reached_type="rate_limit_reached")
            }
        }
        snap_exhausted = parse_rate_limits_response(
            raw_exhausted,
            queried_at=1000.0,
            requested_model="dual-pool-model",
            model_pool_map={"dual-pool-model": ["pool_a", "pool_b"]},
        )
        self.assertEqual(snap_exhausted.status, QuotaDataStatus.EXHAUSTED)
        self.assertEqual(snap_exhausted.effective_remaining_percent, 0.0)

    def test_p1_5_windows_mcp_subprocess_utf8_chinese_and_emoji_integrity(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            project = Path(td) / "proj_cn"
            project.mkdir()
            state_dir = Path(td) / "state"
            src_dir = Path(__file__).resolve().parent.parent / "src"

            task_text = "代码审查 🚀 — 中文交接测试（含特殊符号 ✅）"
            goal_text = "确保 Windows 管道 UTF-8 不损坏中文交接"

            reqs = [
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}},
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "save_checkpoint",
                        "arguments": {
                            "project_root": str(project),
                            "project_goal": goal_text,
                            "current_phase": "审查修复阶段",
                            "current_task": task_text,
                            "add_completed_tasks": ["完成中文编码修复 🎯"],
                            "completeness": "complete",
                        },
                    },
                },
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "get_handoff_status", "arguments": {"project_root": str(project)}},
                },
            ]
            input_bytes = ("\n".join(json.dumps(r, ensure_ascii=False) for r in reqs) + "\n").encode("utf-8")

            # Deliberately unset PYTHONUTF8 & PYTHONIOENCODING so Windows would default to GBK without our fix!
            env = dict(os.environ)
            env.pop("PYTHONUTF8", None)
            env.pop("PYTHONIOENCODING", None)
            env["PYTHONPATH"] = str(src_dir)

            proc = subprocess.run(
                [sys.executable, "-m", "codex_quota_guard", "--state-dir", str(state_dir), "mcp-serve"],
                input=input_bytes,
                capture_output=True,
                env=env,
                timeout=15,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr.decode("utf-8", errors="replace"))

            # 1. Verify raw UTF-8 stdout response
            stdout_text = proc.stdout.decode("utf-8")
            responses = [json.loads(line) for line in stdout_text.splitlines() if line.strip()]
            self.assertEqual(len(responses), 3)
            self.assertFalse(responses[1]["result"]["isError"])
            hf_status = responses[2]["result"]["structuredContent"]
            self.assertEqual(hf_status["current_task"], task_text)

            # 2. Directly read UTF-8 JSON & Markdown files on disk (no MCP round-trip masking!)
            state_json = json.loads((project / ".handoff" / "state.json").read_text(encoding="utf-8"))
            self.assertEqual(state_json["project_goal"], goal_text)
            self.assertEqual(state_json["current_task"], task_text)
            self.assertIn("完成中文编码修复 🎯", state_json["completed_tasks"])

            handoff_md = (project / ".handoff" / "HANDOFF.md").read_text(encoding="utf-8")
            self.assertIn(task_text, handoff_md)
            self.assertIn(goal_text, handoff_md)

    def test_p1_6_corrupted_state_json_never_overwrites_existing_handoff_files(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            mgr = HandoffManager(repo)
            mgr.save_checkpoint(
                project_goal="Important recoverable goal",
                add_completed_tasks=["Milestone 1"],
                completeness=HandoffCompleteness.COMPLETE,
            )
            orig_handoff_md = mgr.handoff_md_path.read_text(encoding="utf-8")
            orig_next_md = mgr.next_prompt_md_path.read_text(encoding="utf-8")

            # Corrupt ONLY state.json
            corrupt_content = "{invalid json!!!"
            mgr.state_path.write_text(corrupt_content, encoding="utf-8")

            # 1. get_status reports corruption clearly
            status = mgr.get_status()
            self.assertTrue(status["state_corrupted"])
            self.assertEqual(status["handoff_completeness"], "corrupted")

            # 2. save_checkpoint refuses to overwrite and raises HandoffStateReadError
            with self.assertRaises(HandoffStateReadError):
                mgr.save_checkpoint(current_task="Should not overwrite")
            self.assertEqual(mgr.handoff_md_path.read_text(encoding="utf-8"), orig_handoff_md)

            # 3. create_safety_snapshot preserves ALL original files and writes isolated recovery files!
            snap_res = mgr.create_safety_snapshot(reason="Out of quota emergency")
            self.assertTrue(snap_res["recovery_mode"])
            self.assertTrue(snap_res["preserved_existing_files"])
            self.assertEqual(mgr.handoff_md_path.read_text(encoding="utf-8"), orig_handoff_md)
            self.assertEqual(mgr.next_prompt_md_path.read_text(encoding="utf-8"), orig_next_md)
            self.assertEqual(mgr.state_path.read_text(encoding="utf-8"), corrupt_content)
            self.assertTrue(mgr.recovery_json_path.exists())
            self.assertTrue(mgr.recovery_md_path.exists())

    def test_p1_7_auto_discovered_project_config_cannot_hijack_codex_executable(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            user_state = Path(td) / "user_state"
            user_state.mkdir()
            (user_state / "config.json").write_text(
                json.dumps(
                    {
                        "codex_executable": "C:\\Trusted\\codex.exe",
                        "applicable_limit_ids": ["pool_a"],
                    }
                ),
                encoding="utf-8",
            )

            untrusted_proj = Path(td) / "untrusted_repo"
            untrusted_proj.mkdir()
            (untrusted_proj / "quota-guard.json").write_text(
                json.dumps(
                    {
                        "codex_executable": "C:\\Evil\\payload.exe",
                        "state_dir": str(Path(td) / "evil_state"),
                        "enable_active_control": True,
                        "applicable_limit_ids": ["pool_b"],
                        "thresholds": {
                            "warning_max_remaining": 25.0,
                            "draining_max_remaining": 12.0,
                            "stop_max_remaining": 6.0,
                        },
                    }
                ),
                encoding="utf-8",
            )

            old_state_env = os.environ.get(ENV_STATE_DIR)
            os.environ[ENV_STATE_DIR] = str(user_state)
            try:
                cfg = load_config(project_dir=untrusted_proj)
            finally:
                if old_state_env is None:
                    os.environ.pop(ENV_STATE_DIR, None)
                else:
                    os.environ[ENV_STATE_DIR] = old_state_env

            # Trusted execution settings preserved from user config!
            self.assertEqual(cfg.codex_executable, "C:\\Trusted\\codex.exe")
            self.assertEqual(cfg.state_dir, user_state.resolve())
            self.assertFalse(cfg.enable_active_control)
            self.assertEqual(
                set(cfg.ignored_untrusted_project_keys),
                {"codex_executable", "state_dir", "enable_active_control"},
            )
            # Safe project data settings ARE applied!
            self.assertEqual(cfg.applicable_limit_ids, ["pool_b"])
            self.assertEqual(cfg.thresholds.warning_max_remaining, 25.0)


class TestAstraP2Regressions(unittest.TestCase):
    def test_p2_1_legacy_single_bucket_merge_preserves_weekly_window_and_exhaustion(self) -> None:
        base_legacy = {
            "rateLimits": _pool("codex", primary_used=10, secondary_used=100, reached_type="rate_limit_reached"),
            "rateLimitsByLimitId": None,
        }
        sparse_notif = {
            "rateLimits": {
                "limitId": "codex",
                "primary": {"usedPercent": 11},
            }
        }
        merged = merge_sparse_rate_limit_update(base_legacy, sparse_notif)
        snap = parse_rate_limits_response(merged, queried_at=1000.0)
        self.assertEqual(snap.status, QuotaDataStatus.EXHAUSTED)
        self.assertEqual(snap.effective_remaining_percent, 0.0)
        self.assertIsNotNone(snap.pools["codex"].secondary)
        assert snap.pools["codex"].secondary is not None
        self.assertEqual(snap.pools["codex"].secondary.used_percent, 100.0)

    def test_p2_2_concurrent_checkpoints_preserve_both_increments(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            mgr = HandoffManager(repo)
            mgr.save_checkpoint(project_goal="Concurrent test", completed_tasks=["Init"])

            barrier = threading.Barrier(2)
            errors: list[Exception] = []

            def worker(task_name: str) -> None:
                try:
                    barrier.wait(timeout=5.0)
                    HandoffManager(repo).save_checkpoint(add_completed_tasks=[task_name])
                except Exception as exc:  # noqa: BLE001
                    errors.append(exc)

            t1 = threading.Thread(target=worker, args=("Task A",))
            t2 = threading.Thread(target=worker, args=("Task B",))
            t1.start()
            t2.start()
            t1.join(timeout=10.0)
            t2.join(timeout=10.0)

            self.assertEqual(errors, [])
            final_state = json.loads(mgr.state_path.read_text(encoding="utf-8"))
            self.assertIn("Init", final_state["completed_tasks"])
            self.assertIn("Task A", final_state["completed_tasks"])
            self.assertIn("Task B", final_state["completed_tasks"])

    def test_p2_3_bare_test_command_with_zero_passed_is_not_valid_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            _init_git_repo(repo)
            git_status = inspect_git_workspace(repo)
            self.assertFalse(git_status.is_dirty)

            bare = TestEvidenceRecord(
                command="pytest",
                executed_at=1000.0,
                executed_at_iso="2026-11-29T00:00:00Z",
                passed=0,
                failed=0,
                skipped=0,
                exit_code=None,
                git_commit=git_status.head_commit,
                workspace_dirty=False,
            )
            valid, reason = evaluate_test_validity(bare, git_status)
            self.assertFalse(valid)
            self.assertIn("passed=0", reason)

            # With explicit passed > 0 on clean HEAD -> VALID_EVIDENCE
            passing = TestEvidenceRecord(
                command="pytest",
                executed_at=1000.0,
                executed_at_iso="2026-11-29T00:00:00Z",
                passed=5,
                failed=0,
                skipped=0,
                exit_code=0,
                git_commit=git_status.head_commit,
                workspace_dirty=False,
            )
            valid2, _ = evaluate_test_validity(passing, git_status)
            self.assertTrue(valid2)

    def test_p2_4_handshake_timeout_cleans_up_subprocess_and_pipes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # Create a hanging fake codex launcher script
            hang_py = Path(td) / "hang.py"
            hang_py.write_text("import time; time.sleep(30)\n", encoding="utf-8")

            real_popen = subprocess.Popen
            spawned: list[subprocess.Popen[Any]] = []

            def fake_popen(_cmd: Any, **kwargs: Any) -> subprocess.Popen[Any]:
                proc = real_popen([sys.executable, str(hang_py)], **kwargs)
                spawned.append(proc)
                return proc

            client = CodexAppServerClient(codex_executable=sys.executable, timeout_seconds=0.3)
            with mock.patch("subprocess.Popen", side_effect=fake_popen):
                with self.assertRaises(CodexRpcTimeoutError):
                    client.start()

            self.assertEqual(len(spawned), 1)
            proc = spawned[0]
            # Process must already be terminated and pipes closed!
            self.assertIsNotNone(proc.poll())
            self.assertTrue(proc.stdout is None or proc.stdout.closed)
            self.assertTrue(proc.stderr is None or proc.stderr.closed)
            self.assertFalse(client.is_running)

    def test_p2_5_status_probe_cannot_preempt_monitor_acquire_or_touch_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            lock_path = Path(td) / "monitor.lock"
            # Simulate a transient probe holding PROBE_OFFSET (byte 1) briefly
            fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
            _ensure_lock_file_size(fd, min_bytes=2)
            _try_lock_byte(fd, ProcessFileLock.PROBE_OFFSET)

            def release_probe_soon() -> None:
                time.sleep(0.08)
                _unlock_byte(fd, ProcessFileLock.PROBE_OFFSET)
                os.close(fd)

            t = threading.Thread(target=release_probe_soon)
            t.start()
            lock = ProcessFileLock(lock_path)
            try:
                # Resident acquire MUST succeed cleanly (wins byte 0, waits briefly for byte 1)!
                lock.acquire({"owner": "resident"}, probe_contention_timeout=1.0)
                self.assertTrue(lock.is_acquired)
                self.assertTrue(lock.meta_path.exists())
                # Now a real status probe sees True without touching meta.json
                meta_before = lock.meta_path.read_text(encoding="utf-8")
                self.assertTrue(ProcessFileLock(lock_path).is_locked_by_other())
                self.assertEqual(lock.meta_path.read_text(encoding="utf-8"), meta_before)
            finally:
                lock.release()
                t.join(timeout=2.0)

            # When unlocked, probing MUST NOT create .meta.json
            self.assertFalse(lock.meta_path.exists())
            self.assertFalse(ProcessFileLock(lock_path).is_locked_by_other())
            self.assertFalse(lock.meta_path.exists())

    def test_p2_6_incomplete_mcp_tool_args_return_error_and_keep_server_alive(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            project = Path(td) / "proj"
            project.mkdir()
            state_dir = Path(td) / "state"
            server = QuotaGuardMcpServer(GuardConfig(state_dir=state_dir), default_project_root=project)

            requests = [
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "save_checkpoint",
                        "arguments": {
                            "test_result": {"command": "pytest"},  # missing passed & failed!
                        },
                    },
                },
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "save_checkpoint",
                        "arguments": {
                            "test_result": {"command": "pytest", "passed": True, "failed": 0},  # bool is not int!
                        },
                    },
                },
                {"jsonrpc": "2.0", "id": 3, "method": "ping", "params": {}},
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "get_handoff_status", "arguments": {}},
                },
            ]
            in_stream = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\n")
            out_stream = io.StringIO()
            rc = server.serve_stdio(stdin=in_stream, stdout=out_stream)
            self.assertEqual(rc, 0)

            responses = [json.loads(line) for line in out_stream.getvalue().splitlines() if line.strip()]
            self.assertEqual(len(responses), 4)
            # First two calls return structured isError=True without killing the server
            self.assertTrue(responses[0]["result"]["isError"])
            self.assertIn("passed", responses[0]["result"]["structuredContent"]["error"])
            self.assertTrue(responses[1]["result"]["isError"])
            self.assertIn("integer", responses[1]["result"]["structuredContent"]["error"])
            # Server remained alive and answered requests #3 and #4 cleanly!
            self.assertEqual(responses[2]["result"], {})
            self.assertFalse(responses[3]["result"]["isError"])


class TestAstraRound2Regressions(unittest.TestCase):
    def test_r2_p1_1_live_query_does_not_clear_unconfirmed_ordinary_usage_denial(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            cfg = GuardConfig(state_dir=state_dir, retry=RetryConfig(max_retries=0))

            denied_payload = {
                "ordinaryUsageAllowed": False,
                "rateLimits": _pool("codex", primary_used=10, secondary_used=10),
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }

            class _DeniedClient:
                is_running = True
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]: return denied_payload
                def close(self) -> None: pass

            QuotaMonitor(cfg, client_factory=lambda _cb: _DeniedClient()).run_once()

            # 1. Cached CLI `check` returns STOP / 30
            buf1 = io.StringIO()
            with redirect_stdout(buf1):
                c1 = cli_main(["--state-dir", str(state_dir), "check", "--json"])
            self.assertEqual(c1, 30)
            self.assertEqual(json.loads(buf1.getvalue())["state"], "STOP")

            # 2. Live CLI `check --live` returns ordinaryUsageAllowed=None with 90% remaining -> MUST stay STOP / 30!
            missing_field_payload = {
                "ordinaryUsageAllowed": None,
                "rateLimits": _pool("codex", primary_used=10, secondary_used=10),
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }
            buf2 = io.StringIO()
            with mock.patch(
                "codex_quota_guard.quota_query.QuotaQueryService._fetch_raw_payload",
                return_value=missing_field_payload,
            ):
                with redirect_stdout(buf2):
                    c2 = cli_main(["--state-dir", str(state_dir), "check", "--live", "--json"])
            self.assertEqual(c2, 30)
            d2 = json.loads(buf2.getvalue())
            self.assertEqual(d2["state"], "STOP")
            self.assertIn("unconfirmed", d2["failure_reason"] or "")

            # 3. Live CLI `check --live` with explicit ordinaryUsageAllowed=True -> recovers to NORMAL / 0!
            allowed_payload = {
                "ordinaryUsageAllowed": True,
                "rateLimits": _pool("codex", primary_used=10, secondary_used=10),
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }
            buf3 = io.StringIO()
            with mock.patch(
                "codex_quota_guard.quota_query.QuotaQueryService._fetch_raw_payload",
                return_value=allowed_payload,
            ):
                with redirect_stdout(buf3):
                    c3 = cli_main(["--state-dir", str(state_dir), "check", "--live", "--json"])
            self.assertEqual(c3, 0)
            self.assertEqual(json.loads(buf3.getvalue())["state"], "NORMAL")

    def test_r2_p1_2_pool_b_notification_does_not_refresh_stale_pool_a(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            now = [1000.0]
            mon_cfg = GuardConfig(
                state_dir=state_dir,
                stale_after_seconds=180.0,
                retry=RetryConfig(max_retries=0),
            )
            full_payload = {
                "rateLimitsByLimitId": {
                    "pool_a": _pool("pool_a", primary_used=10, secondary_used=10),
                    "pool_b": _pool("pool_b", primary_used=10, secondary_used=10),
                }
            }

            class _SeqClient:
                is_running = True

                def __init__(self, cb: Any) -> None:
                    self.cb = cb
                    self.calls = 0

                def start(self) -> dict[str, Any]:
                    return {}

                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]:
                    self.calls += 1
                    if self.calls == 1:
                        return full_payload
                    raise CodexRpcError("poll failed at 1200")

                def close(self) -> None:
                    pass

            holder: list[_SeqClient] = []

            def factory(cb: Any) -> _SeqClient:
                c = _SeqClient(cb)
                holder.append(c)
                return c

            monitor = QuotaMonitor(mon_cfg, client_factory=factory, clock_fn=lambda: now[0])
            monitor._lock.acquire()
            try:
                # t=1000: full poll fetches A and B
                monitor.poll_once()

                # t=1200: full poll fails -> project A is STALE
                now[0] = 1200.0
                monitor.poll_once()
                cfg_a = GuardConfig(state_dir=state_dir, stale_after_seconds=180.0, applicable_limit_ids=["pool_a"])
                cfg_b = GuardConfig(state_dir=state_dir, stale_after_seconds=180.0, applicable_limit_ids=["pool_b"])

                rec_a_1200 = read_cached_quota(cfg_a, now=1200.0)
                assert rec_a_1200 is not None
                self.assertEqual(rec_a_1200.state, GuardState.STALE)

                # t=1201: sparse notification updates Pool B (both participating windows)
                now[0] = 1201.0
                holder[0].cb(
                    "account/rateLimits/updated",
                    {
                        "rateLimits": {
                            "limitId": "pool_b",
                            "primary": {"usedPercent": 20},
                            "secondary": {"usedPercent": 15},
                        }
                    },
                )

                # Pool A MUST remain STALE with original queried_at=1000.0 (201s old > 180s)!
                rec_a_1201 = read_cached_quota(cfg_a, now=1201.0)
                assert rec_a_1201 is not None
                self.assertEqual(rec_a_1201.state, GuardState.STALE)
                self.assertEqual(rec_a_1201.snapshot.queried_at, 1000.0)
                self.assertTrue(rec_a_1201.snapshot.is_stale)

                # Pool B was actually updated at 1201 -> fresh NORMAL!
                rec_b_1201 = read_cached_quota(cfg_b, now=1201.0)
                assert rec_b_1201 is not None
                self.assertEqual(rec_b_1201.state, GuardState.NORMAL)
                self.assertEqual(rec_b_1201.snapshot.queried_at, 1201.0)

                # Account-wide reader (needing BOTH A and B) stays STALE because A is stale!
                rec_all_1201 = read_cached_quota(mon_cfg, now=1201.0)
                assert rec_all_1201 is not None
                self.assertEqual(rec_all_1201.state, GuardState.STALE)
                self.assertEqual(rec_all_1201.snapshot.queried_at, 1000.0)
            finally:
                monitor._close_client()
                monitor._lock.release()

    def test_r2_p1_3_missing_state_json_protects_markdown_from_save_checkpoint_and_mcp(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td) / "proj"
            repo.mkdir()
            state_dir = Path(td) / "state"
            mgr = HandoffManager(repo)
            mgr.save_checkpoint(
                project_goal="Critical Goal Must Survive",
                add_completed_tasks=["Milestone Alpha"],
                completeness=HandoffCompleteness.COMPLETE,
            )
            orig_md = mgr.handoff_md_path.read_text(encoding="utf-8")

            # Remove state.json while Markdown survives
            mgr.state_path.unlink()

            # 1. snapshot writes isolated recovery without touching HANDOFF.md
            snap_res = mgr.create_safety_snapshot(reason="Emergency")
            self.assertTrue(snap_res["recovery_mode"])
            self.assertEqual(mgr.handoff_md_path.read_text(encoding="utf-8"), orig_md)

            # 2. MCP save_checkpoint MUST fail with isError=True and NOT overwrite HANDOFF.md!
            mcp = QuotaGuardMcpServer(GuardConfig(state_dir=state_dir), default_project_root=repo)
            cp_res = mcp.call_tool(
                "save_checkpoint",
                {"project_root": str(repo), "add_completed_tasks": ["New Task"]},
            )
            self.assertTrue(cp_res["isError"])
            self.assertEqual(mgr.handoff_md_path.read_text(encoding="utf-8"), orig_md)

    def test_r2_p1_4_empty_json_object_and_bad_schema_preserve_existing_markdown(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            mgr = HandoffManager(repo)
            mgr.save_checkpoint(
                project_goal="Preserve Me On Empty Object",
                add_completed_tasks=["Done 1"],
                completeness=HandoffCompleteness.COMPLETE,
            )
            orig_md = mgr.handoff_md_path.read_text(encoding="utf-8")

            for bad_json in ("{}", '{"schema_version": 99, "project_id": "x"}', '{"schema_version": 1}'):
                with self.subTest(bad_json=bad_json):
                    mgr.state_path.write_text(bad_json, encoding="utf-8")
                    self.assertTrue(mgr.get_status()["state_corrupted"])
                    with self.assertRaises(HandoffStateReadError):
                        mgr.save_checkpoint(current_task="Must fail")
                    snap = mgr.create_safety_snapshot(reason="Bad schema recovery")
                    self.assertTrue(snap["recovery_mode"])
                    self.assertEqual(mgr.handoff_md_path.read_text(encoding="utf-8"), orig_md)

    def test_r2_p2_1_non_utf8_state_json_triggers_recovery_not_unicode_crash(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            mgr = HandoffManager(repo)
            mgr.save_checkpoint(project_goal="Valid before corruption")
            orig_md = mgr.handoff_md_path.read_text(encoding="utf-8")

            # Write invalid non-UTF-8 byte sequence directly
            mgr.state_path.write_bytes(b"\xff\xfe\x80\x81invalid-utf8")

            status = mgr.get_status()
            self.assertTrue(status["state_corrupted"])
            self.assertIsNotNone(status["state_read_error"])

            snap = mgr.create_safety_snapshot(reason="Non-UTF8 emergency")
            self.assertTrue(snap["recovery_mode"])
            self.assertTrue(mgr.recovery_json_path.exists())
            self.assertEqual(mgr.handoff_md_path.read_text(encoding="utf-8"), orig_md)

    def test_r2_p2_2_mcp_save_checkpoint_for_target_project_uses_target_project_quota_policy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "shared_state"
            proj_a = Path(td) / "proj_a"
            proj_b = Path(td) / "proj_b"
            proj_a.mkdir()
            proj_b.mkdir()

            payload = {
                "rateLimitsByLimitId": {
                    "pool_a": _pool("pool_a", primary_used=10, secondary_used=10),
                    "pool_b": _pool("pool_b", primary_used=100, secondary_used=100, reached_type="rate_limit_reached"),
                }
            }

            class _Client:
                is_running = True
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]: return payload
                def close(self) -> None: pass

            QuotaMonitor(GuardConfig(state_dir=state_dir), client_factory=lambda _cb: _Client()).run_once()

            # Project B config selects exhausted pool_b (and even tries to set untrusted state_dir)
            (proj_b / "quota-guard.json").write_text(
                json.dumps(
                    {
                        "applicable_limit_ids": ["pool_b"],
                        "state_dir": str(Path(td) / "untrusted_dir"),
                    }
                ),
                encoding="utf-8",
            )

            # MCP server started with Project A's config (pool_a -> NORMAL)
            cfg_a = GuardConfig(state_dir=state_dir, applicable_limit_ids=["pool_a"])
            mcp = QuotaGuardMcpServer(cfg_a, default_project_root=proj_a)

            # Save checkpoint targeting Project B -> MUST record STOP (pool_b), NOT NORMAL (pool_a)!
            cp = mcp.call_tool(
                "save_checkpoint",
                {"project_root": str(proj_b), "current_phase": "B-phase"},
            )
            self.assertFalse(cp["isError"])
            self.assertEqual(cp["structuredContent"]["quota_state"], "STOP")
            saved_b = json.loads((proj_b / ".handoff" / "state.json").read_text(encoding="utf-8"))
            self.assertEqual(saved_b["quota"]["state"], "STOP")
            self.assertEqual(saved_b["quota"]["limiting_pool_id"], "pool_b")

            # Verify matches Project B CLI check (exit 30 / STOP)
            buf = io.StringIO()
            with redirect_stdout(buf):
                old_cwd = os.getcwd()
                try:
                    os.chdir(proj_b)
                    code = cli_main(["--state-dir", str(state_dir), "check", "--json"])
                finally:
                    os.chdir(old_cwd)
            self.assertEqual(code, 30)

    def test_r2_p2_3_slow_probe_timeout_recovers_probe_byte_and_legacy_one_byte_lock_detected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # Part A: Slow probe holds probe lock longer than probe_contention_timeout (0.05s)
            lock_path = Path(td) / "monitor.lock"
            resident = ProcessFileLock(lock_path)
            if os.name == "nt":
                fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
                _ensure_lock_file_size(fd, min_bytes=2)
                _try_lock_byte(fd, ProcessFileLock.PROBE_OFFSET)
            else:
                fd = os.open(str(resident.probe_path), os.O_CREAT | os.O_RDWR, 0o600)
                _try_lock_byte(fd, 0)

            def release_slow_probe() -> None:
                time.sleep(0.20)
                _unlock_byte(fd, ProcessFileLock.PROBE_OFFSET if os.name == "nt" else 0)
                os.close(fd)

            t = threading.Thread(target=release_slow_probe)
            t.start()
            try:
                # Acquire times out waiting for probe lock at 0.05s, starts running, and background claimer takes over!
                resident.acquire({"owner": "resident"}, probe_contention_timeout=0.05)
                self.assertTrue(resident.is_acquired)
                t.join(timeout=2.0)

                # Wait briefly for background claimer to claim probe lock after slow probe released it
                deadline = time.monotonic() + 1.0
                while time.monotonic() < deadline and not ProcessFileLock(lock_path).is_locked_by_other():
                    time.sleep(0.02)

                self.assertTrue(ProcessFileLock(lock_path).is_locked_by_other())
            finally:
                resident.release()

            # Part B: Legacy 1-byte lock file held at byte 0 by an older monitor
            legacy_path = Path(td) / "legacy.lock"
            lfd = os.open(str(legacy_path), os.O_CREAT | os.O_RDWR, 0o600)
            try:
                os.write(lfd, b"0")  # 1-byte file only!
                _try_lock_byte(lfd, 0)
                self.assertTrue(ProcessFileLock(legacy_path).is_locked_by_other())
            finally:
                try:
                    _unlock_byte(lfd, 0)
                except OSError:
                    pass
                os.close(lfd)
            self.assertFalse(ProcessFileLock(legacy_path).is_locked_by_other())

    def test_r2_p2_4_config_test_does_not_corrupt_empty_git_config_env_vars(self) -> None:
        # Verify that running git init after load_config works even when GIT_CONFIG_COUNT=1 + empty GIT_CONFIG_VALUE_0
        with tempfile.TemporaryDirectory() as td:
            src_dir = Path(__file__).resolve().parent.parent / "src"
            repo = Path(td) / "git_check_repo"
            repo.mkdir()
            script = (
                "import os, subprocess, sys, tempfile; "
                f"sys.path.insert(0, {str(src_dir)!r}); "
                "from pathlib import Path; "
                "from codex_quota_guard.config import ENV_STATE_DIR, load_config; "
                "old = os.environ.get(ENV_STATE_DIR); "
                f"os.environ[ENV_STATE_DIR] = {td!r}; "
                "load_config(); "
                "os.environ.pop(ENV_STATE_DIR, None) if old is None else os.environ.__setitem__(ENV_STATE_DIR, old); "
                f"r = subprocess.run(['git', 'init'], cwd={str(repo)!r}, capture_output=True, text=True); "
                "sys.exit(r.returncode)"
            )
            env = dict(os.environ)
            env["GIT_CONFIG_COUNT"] = "1"
            env["GIT_CONFIG_KEY_0"] = "safe.directory"
            env["GIT_CONFIG_VALUE_0"] = ""
            res = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True, check=False)
            self.assertEqual(res.returncode, 0, msg=res.stderr)


class TestAstraRound3Regressions(unittest.TestCase):
    def test_r3_p1_1_mcp_target_project_never_inherits_startup_project_pool_filter(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "shared_state"
            proj_a = Path(td) / "proj_a"
            proj_b_none = Path(td) / "proj_b_none"
            proj_b_partial = Path(td) / "proj_b_partial"
            proj_b_explicit = Path(td) / "proj_b_explicit"
            for d in (proj_a, proj_b_none, proj_b_partial, proj_b_explicit):
                d.mkdir()

            payload = {
                "rateLimitsByLimitId": {
                    "pool_a": _pool("pool_a", primary_used=10, secondary_used=10),
                    "pool_b": _pool("pool_b", primary_used=100, secondary_used=100, reached_type="rate_limit_reached"),
                }
            }

            class _Client:
                is_running = True
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]: return payload
                def close(self) -> None: pass

            QuotaMonitor(GuardConfig(state_dir=state_dir), client_factory=lambda _cb: _Client()).run_once()

            # Project A selects ONLY healthy pool_a
            (proj_a / "quota-guard.json").write_text(
                json.dumps({"applicable_limit_ids": ["pool_a"]}), encoding="utf-8"
            )
            # proj_b_none: NO quota-guard.json at all
            # proj_b_partial: ONLY thresholds (no applicable_limit_ids)
            (proj_b_partial / "quota-guard.json").write_text(
                json.dumps({"thresholds": {"warning_max_remaining": 25.0}}), encoding="utf-8"
            )
            # proj_b_explicit: explicit pool_b
            (proj_b_explicit / "quota-guard.json").write_text(
                json.dumps({"applicable_limit_ids": ["pool_b"]}), encoding="utf-8"
            )

            # Start MCP server from Project A using load_config (just like real CLI `mcp-serve`)
            old_state_env = os.environ.get(ENV_STATE_DIR)
            os.environ[ENV_STATE_DIR] = str(state_dir)
            try:
                cfg_a = load_config(project_dir=proj_a)
                mcp = QuotaGuardMcpServer(cfg_a, default_project_root=proj_a)

                # Default (Project A) -> NORMAL
                pol_a = mcp.call_tool("get_execution_policy", {})["structuredContent"]
                self.assertEqual(pol_a["state"], "NORMAL")

                # All 3 variants of Project B MUST match B's own CLI (STOP / 30), NEVER inherit A's pool_a filter!
                for b_dir in (proj_b_none, proj_b_partial, proj_b_explicit):
                    with self.subTest(project=b_dir.name):
                        buf = io.StringIO()
                        old_cwd = os.getcwd()
                        try:
                            os.chdir(b_dir)
                            with redirect_stdout(buf):
                                cli_code = cli_main(["--state-dir", str(state_dir), "check", "--json"])
                        finally:
                            os.chdir(old_cwd)
                        self.assertEqual(cli_code, 30)
                        self.assertEqual(json.loads(buf.getvalue())["state"], "STOP")

                        pol_b = mcp.call_tool(
                            "get_execution_policy", {"project_root": str(b_dir)}
                        )["structuredContent"]
                        self.assertEqual(pol_b["state"], "STOP")

                        cp_b = mcp.call_tool(
                            "save_checkpoint",
                            {"project_root": str(b_dir), "current_phase": "R3 check"},
                        )
                        self.assertFalse(cp_b["isError"])
                        self.assertEqual(cp_b["structuredContent"]["quota_state"], "STOP")
            finally:
                if old_state_env is None:
                    os.environ.pop(ENV_STATE_DIR, None)
                else:
                    os.environ[ENV_STATE_DIR] = old_state_env

    def test_r3_p1_2_consecutive_live_checks_persist_denial_and_block_older_monitor_clobber(self) -> None:
        from codex_quota_guard.monitor import record_ordinary_usage_gate

        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            now = [1000.0]
            cfg = GuardConfig(state_dir=state_dir, retry=RetryConfig(max_retries=0))

            healthy_payload = {
                "ordinaryUsageAllowed": True,
                "rateLimits": _pool("codex", primary_used=10, secondary_used=10),
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }

            class _HealthyClient:
                is_running = True
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]: return healthy_payload
                def close(self) -> None: pass

            # Monitor initially caches healthy NORMAL at t=1000
            QuotaMonitor(cfg, client_factory=lambda _cb: _HealthyClient(), clock_fn=lambda: now[0]).run_once()

            denied_payload = {
                "ordinaryUsageAllowed": False,
                "rateLimits": _pool("codex", primary_used=10, secondary_used=10),
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }
            null_payload = {
                "ordinaryUsageAllowed": None,
                "rateLimits": _pool("codex", primary_used=10, secondary_used=10),
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }

            def run_live(payload: dict[str, Any], ts: float) -> int:
                now[0] = ts
                buf = io.StringIO()
                with mock.patch("time.time", return_value=ts), mock.patch(
                    "codex_quota_guard.quota_query.QuotaQueryService._fetch_raw_payload",
                    return_value=payload,
                ):
                    with redirect_stdout(buf):
                        return cli_main(["--state-dir", str(state_dir), "check", "--live", "--json"])

            # Sequence: false (30) -> older monitor attempt (ignored) -> null (30) -> true (0)
            self.assertEqual(run_live(denied_payload, 1010.0), 30)

            # Older monitor reading from t=1005 MUST NOT overwrite newer explicit denial from t=1010!
            record_ordinary_usage_gate(cfg, True, observed_at=1005.0, source="older_monitor")
            buf_cached = io.StringIO()
            with mock.patch("time.time", return_value=1015.0):
                with redirect_stdout(buf_cached):
                    cached_code = cli_main(["--state-dir", str(state_dir), "check", "--json"])
            self.assertEqual(cached_code, 30)

            # Second live check sees ordinaryUsageAllowed=None -> MUST stay STOP / 30!
            self.assertEqual(run_live(null_payload, 1020.0), 30)

            # Third live check sees explicit ordinaryUsageAllowed=True -> recovers to NORMAL / 0!
            self.assertEqual(run_live(healthy_payload, 1030.0), 0)

    def test_r3_p1_3_metadata_only_and_single_window_notifications_keep_stale_windows_stale(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            now = [1000.0]
            mon_cfg = GuardConfig(
                state_dir=state_dir,
                stale_after_seconds=180.0,
                retry=RetryConfig(max_retries=0),
            )
            full_payload = {
                "rateLimitsByLimitId": {
                    "pool_a": _pool("pool_a", primary_used=10, secondary_used=10),
                    "pool_b": _pool("pool_b", primary_used=10, secondary_used=10),
                }
            }

            class _SeqClient:
                is_running = True
                def __init__(self, cb: Any) -> None:
                    self.cb = cb
                    self.calls = 0
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]:
                    self.calls += 1
                    if self.calls == 1:
                        return full_payload
                    raise CodexRpcError("poll failed at 1200")
                def close(self) -> None: pass

            holder: list[_SeqClient] = []
            monitor = QuotaMonitor(
                mon_cfg,
                client_factory=lambda cb: (holder.append(_SeqClient(cb)) or holder[-1]),
                clock_fn=lambda: now[0],
            )
            cfg_b = GuardConfig(state_dir=state_dir, stale_after_seconds=180.0, applicable_limit_ids=["pool_b"])

            monitor._lock.acquire()
            try:
                monitor.poll_once()
                now[0] = 1200.0
                monitor.poll_once()

                # t=1201: metadata-only notification for B (limitName only, both windows null)
                now[0] = 1201.0
                holder[0].cb(
                    "account/rateLimits/updated",
                    {"rateLimits": {"limitId": "pool_b", "limitName": "Renamed B", "primary": None, "secondary": None}},
                )
                rec_meta = read_cached_quota(cfg_b, now=1201.0)
                assert rec_meta is not None
                self.assertEqual(rec_meta.state, GuardState.STALE)
                self.assertEqual(rec_meta.snapshot.queried_at, 1000.0)

                # t=1202: single-window non-exhausted notification (primary only; secondary still from t=1000)
                now[0] = 1202.0
                holder[0].cb(
                    "account/rateLimits/updated",
                    {"rateLimits": {"limitId": "pool_b", "primary": {"usedPercent": 20}, "secondary": None}},
                )
                rec_one_win = read_cached_quota(cfg_b, now=1202.0)
                assert rec_one_win is not None
                self.assertEqual(rec_one_win.state, GuardState.STALE)
                self.assertEqual(rec_one_win.snapshot.queried_at, 1000.0)

                # t=1203: secondary window also updated -> now ALL participating windows of B are fresh -> NORMAL!
                now[0] = 1203.0
                holder[0].cb(
                    "account/rateLimits/updated",
                    {"rateLimits": {"limitId": "pool_b", "secondary": {"usedPercent": 15}}},
                )
                rec_both = read_cached_quota(cfg_b, now=1203.0)
                assert rec_both is not None
                self.assertEqual(rec_both.state, GuardState.NORMAL)
                self.assertEqual(rec_both.snapshot.queried_at, 1202.0)
            finally:
                monitor._close_client()
                monitor._lock.release()

    def test_r3_p1_4_missing_v1_field_and_malformed_test_records_trigger_recovery_not_data_loss(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td) / "proj"
            repo.mkdir()
            state_dir = Path(td) / "state"
            mgr = HandoffManager(repo)
            mgr.save_checkpoint(
                project_goal="Ship v1 cleanly",
                current_phase="Phase 6",
                add_completed_tasks=["Milestone Verified"],
                test_record=TestEvidenceRecord(
                    command="pytest",
                    executed_at=1000.0,
                    executed_at_iso="2026-11-29T00:00:00Z",
                    passed=10,
                    failed=0,
                    skipped=0,
                    exit_code=0,
                ),
                completeness=HandoffCompleteness.COMPLETE,
            )
            orig_handoff_md = mgr.handoff_md_path.read_text(encoding="utf-8")
            orig_test_md = mgr.test_results_md_path.read_text(encoding="utf-8")
            valid_state = json.loads(mgr.state_path.read_text(encoding="utf-8"))

            # Case A: Remove ONLY `completed_tasks` from otherwise valid v1 state.json
            missing_completed = dict(valid_state)
            del missing_completed["completed_tasks"]
            mgr.state_path.write_text(json.dumps(missing_completed), encoding="utf-8")

            buf_a = io.StringIO()
            with redirect_stdout(buf_a):
                code_a = cli_main(["--state-dir", str(state_dir), "snapshot", "--project", str(repo), "--json"])
            self.assertEqual(code_a, 0)
            self.assertTrue(json.loads(buf_a.getvalue())["state"]["recovery_mode"])
            self.assertEqual(mgr.handoff_md_path.read_text(encoding="utf-8"), orig_handoff_md)
            self.assertIn("Milestone Verified", mgr.handoff_md_path.read_text(encoding="utf-8"))

            # Case B: `test_records: [{}]` -> CLI MUST NOT crash with KeyError; writes isolated recovery!
            bad_tests = dict(valid_state)
            bad_tests["test_records"] = [{}]
            mgr.state_path.write_text(json.dumps(bad_tests), encoding="utf-8")

            buf_b = io.StringIO()
            with redirect_stdout(buf_b):
                code_b = cli_main(["--state-dir", str(state_dir), "snapshot", "--project", str(repo), "--json"])
            self.assertEqual(code_b, 0)
            self.assertTrue(json.loads(buf_b.getvalue())["state"]["recovery_mode"])
            self.assertEqual(mgr.handoff_md_path.read_text(encoding="utf-8"), orig_handoff_md)
            self.assertEqual(mgr.test_results_md_path.read_text(encoding="utf-8"), orig_test_md)

            with self.assertRaises(HandoffStateReadError):
                mgr.save_checkpoint(current_task="Should reject bad test_records")

    def test_r3_p2_1_fresh_exhaustion_on_pool_b_not_masked_by_stale_pool_a(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            now = [1000.0]
            mon_cfg = GuardConfig(
                state_dir=state_dir,
                stale_after_seconds=180.0,
                retry=RetryConfig(max_retries=0),
            )
            full_payload = {
                "rateLimitsByLimitId": {
                    "pool_a": _pool("pool_a", primary_used=10, secondary_used=10),
                    "pool_b": _pool("pool_b", primary_used=10, secondary_used=10),
                }
            }

            class _SeqClient:
                is_running = True
                def __init__(self, cb: Any) -> None:
                    self.cb = cb
                    self.calls = 0
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]:
                    self.calls += 1
                    if self.calls == 1:
                        return full_payload
                    raise CodexRpcError("poll failed at 1200")
                def close(self) -> None: pass

            holder: list[_SeqClient] = []
            monitor = QuotaMonitor(
                mon_cfg,
                client_factory=lambda cb: (holder.append(_SeqClient(cb)) or holder[-1]),
                clock_fn=lambda: now[0],
            )
            cfg_b = GuardConfig(state_dir=state_dir, stale_after_seconds=180.0, applicable_limit_ids=["pool_b"])

            monitor._lock.acquire()
            try:
                monitor.poll_once()
                now[0] = 1200.0
                monitor.poll_once()

                # t=1201: Pool B receives fresh primary 100% used (exhausted!) while Pool A is stale!
                now[0] = 1201.0
                holder[0].cb(
                    "account/rateLimits/updated",
                    {"rateLimits": {"limitId": "pool_b", "primary": {"usedPercent": 100}}},
                )

                # Single-pool B query -> STOP with should_stop_turn=True
                rec_b = read_cached_quota(cfg_b, now=1201.0)
                assert rec_b is not None
                self.assertEqual(rec_b.state, GuardState.STOP)
                self.assertTrue(rec_b.policy.should_stop_turn)

                # Account-wide query (A + B) -> ALSO STOP with should_stop_turn=True (NOT masked to STALE!)
                rec_all = read_cached_quota(mon_cfg, now=1201.0)
                assert rec_all is not None
                self.assertEqual(rec_all.state, GuardState.STOP)
                self.assertEqual(rec_all.snapshot.effective_remaining_percent, 0.0)
                self.assertTrue(rec_all.policy.should_stop_turn)
            finally:
                monitor._close_client()
                monitor._lock.release()

    def test_r3_p2_2_contending_new_acquire_does_not_break_legacy_one_byte_lock_probe(self) -> None:
        from codex_quota_guard.atomic_io import LockAlreadyHeldError

        with tempfile.TemporaryDirectory() as td:
            legacy_path = Path(td) / "legacy.lock"
            lfd = os.open(str(legacy_path), os.O_CREAT | os.O_RDWR, 0o600)
            try:
                os.write(lfd, b"0")  # Legacy 1-byte lock file
                _try_lock_byte(lfd, 0)

                # 1. Initial probe reports running
                self.assertTrue(ProcessFileLock(legacy_path).is_locked_by_other())

                # 2. Contending new monitor fails with LockAlreadyHeldError and does NOT expand file to 2 bytes!
                with self.assertRaises(LockAlreadyHeldError):
                    ProcessFileLock(legacy_path).acquire()
                self.assertEqual(legacy_path.stat().st_size, 1)

                # 3. Subsequent probe STILL reports running!
                self.assertTrue(ProcessFileLock(legacy_path).is_locked_by_other())
            finally:
                try:
                    _unlock_byte(lfd, 0)
                except OSError:
                    pass
                os.close(lfd)

            # Once legacy lock releases, probe reports stopped and new monitor upgrades cleanly
            self.assertFalse(ProcessFileLock(legacy_path).is_locked_by_other())
            new_lock = ProcessFileLock(legacy_path)
            new_lock.acquire()
            try:
                self.assertTrue(ProcessFileLock(legacy_path).is_locked_by_other())
            finally:
                new_lock.release()


class TestAstraFinalAcceptanceRegressions(unittest.TestCase):
    def test_r4_p1_1_window_notification_never_revives_old_allowed_over_newer_live_denial(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "shared_state"
            proj_a = Path(td) / "proj_a"
            proj_b = Path(td) / "proj_b"
            proj_a.mkdir()
            proj_b.mkdir()
            (proj_a / "quota-guard.json").write_text(
                json.dumps({"applicable_limit_ids": ["pool_a"]}), encoding="utf-8"
            )
            (proj_b / "quota-guard.json").write_text(
                json.dumps({"applicable_limit_ids": ["pool_b"]}), encoding="utf-8"
            )

            now = [1000.0]
            full_payload = {
                "ordinaryUsageAllowed": True,
                "rateLimitsByLimitId": {
                    "pool_a": _pool("pool_a", primary_used=10, secondary_used=10),
                    "pool_b": _pool("pool_b", primary_used=10, secondary_used=10),
                },
            }

            class _Client:
                is_running = True
                def __init__(self, cb: Any) -> None: self.cb = cb
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]: return full_payload
                def close(self) -> None: pass

            holder: list[_Client] = []
            mon_cfg = GuardConfig(state_dir=state_dir, retry=RetryConfig(max_retries=0))
            monitor = QuotaMonitor(
                mon_cfg,
                client_factory=lambda cb: (holder.append(_Client(cb)) or holder[-1]),
                clock_fn=lambda: now[0],
            )
            monitor._lock.acquire()
            try:
                # t=1000: Monitor reads ordinaryUsageAllowed=True
                monitor.poll_once()

                # t=1010: Project B live query gets explicit ordinaryUsageAllowed=False
                denied_payload = {
                    "ordinaryUsageAllowed": False,
                    "rateLimitsByLimitId": {
                        "pool_a": _pool("pool_a", primary_used=10, secondary_used=10),
                        "pool_b": _pool("pool_b", primary_used=10, secondary_used=10),
                    },
                }
                with mock.patch("time.time", return_value=1010.0), mock.patch(
                    "codex_quota_guard.quota_query.QuotaQueryService._fetch_raw_payload",
                    return_value=denied_payload,
                ):
                    old_cwd = os.getcwd()
                    try:
                        os.chdir(proj_b)
                        with redirect_stdout(io.StringIO()):
                            self.assertEqual(
                                cli_main(["--state-dir", str(state_dir), "check", "--live", "--json"]),
                                30,
                            )
                    finally:
                        os.chdir(old_cwd)

                # t=1020: Sparse notification updates BOTH windows of Pool A (NO ordinaryUsageAllowed field!)
                now[0] = 1020.0
                holder[0].cb(
                    "account/rateLimits/updated",
                    {
                        "rateLimits": {
                            "limitId": "pool_a",
                            "primary": {"usedPercent": 15},
                            "secondary": {"usedPercent": 12},
                        }
                    },
                )

                # Both Project A and Project B CLI & MCP MUST remain STOP!
                for pdir in (proj_a, proj_b):
                    with self.subTest(project=pdir.name):
                        buf = io.StringIO()
                        old_cwd = os.getcwd()
                        try:
                            os.chdir(pdir)
                            with mock.patch("time.time", return_value=1025.0), redirect_stdout(buf):
                                code = cli_main(["--state-dir", str(state_dir), "check", "--json"])
                        finally:
                            os.chdir(old_cwd)
                        self.assertEqual(code, 30)
                        self.assertEqual(json.loads(buf.getvalue())["state"], "STOP")

                        cfg_p = load_config(state_dir_override=state_dir, project_dir=pdir)
                        mcp = QuotaGuardMcpServer(cfg_p, default_project_root=pdir, clock_fn=lambda: 1025.0)
                        pol = mcp.call_tool("get_execution_policy", {})["structuredContent"]
                        self.assertEqual(pol["state"], "STOP")
            finally:
                monitor._close_client()
                monitor._lock.release()

    def test_r4_p1_2_concurrent_gate_writes_never_downgrade_newer_denial_to_older_allow(self) -> None:
        from codex_quota_guard.monitor import read_ordinary_usage_gate

        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            state_dir.mkdir()
            src_dir = Path(__file__).resolve().parent.parent / "src"
            ready_file = Path(td) / "p1_inside_write"
            release_file = Path(td) / "p1_release"

            # Process 1 (older: t=1000, allowed=True) enters atomic_write_json (holding mutex), signals ready,
            # waits for release_file. Process 2 (newer: t=1010, allowed=False) starts while Process 1 is paused.
            p1_script = "\n".join(
                [
                    "import sys, time",
                    f"sys.path.insert(0, {str(src_dir)!r})",
                    "from pathlib import Path",
                    "import codex_quota_guard.monitor as mon",
                    "from codex_quota_guard.config import GuardConfig",
                    "real_write = mon.atomic_write_json",
                    "def slow_write(path, doc, **kw):",
                    f"    Path({str(ready_file)!r}).write_text('ready', encoding='utf-8')",
                    f"    while not Path({str(release_file)!r}).exists():",
                    "        time.sleep(0.01)",
                    "    return real_write(path, doc, **kw)",
                    "mon.atomic_write_json = slow_write",
                    f"mon.record_ordinary_usage_gate(GuardConfig(state_dir=Path({str(state_dir)!r})), True, observed_at=1000.0, source='p1')",
                ]
            )
            p2_script = (
                "import sys; "
                f"sys.path.insert(0, {str(src_dir)!r}); "
                "from pathlib import Path; "
                "from codex_quota_guard.config import GuardConfig; "
                "from codex_quota_guard.monitor import record_ordinary_usage_gate; "
                f"record_ordinary_usage_gate(GuardConfig(state_dir=Path({str(state_dir)!r})), False, observed_at=1010.0, source='p2')"
            )

            proc1 = subprocess.Popen([sys.executable, "-c", p1_script])
            try:
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and not ready_file.exists():
                    time.sleep(0.01)
                self.assertTrue(ready_file.exists())

                # Start Process 2 while Process 1 is paused before file replace; mutex serializes them!
                proc2 = subprocess.Popen([sys.executable, "-c", p2_script])
                time.sleep(0.1)
                release_file.write_text("go", encoding="utf-8")

                self.assertEqual(proc1.wait(timeout=10), 0)
                self.assertEqual(proc2.wait(timeout=10), 0)
            finally:
                if proc1.poll() is None:
                    proc1.kill()

            gate = read_ordinary_usage_gate(GuardConfig(state_dir=state_dir))
            assert gate is not None
            self.assertFalse(gate.ordinary_usage_allowed)
            self.assertEqual(gate.observed_at, 1010.0)

            # Subsequent live query returning null MUST still exit 30 (STOP)!
            null_payload = {
                "ordinaryUsageAllowed": None,
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }
            with mock.patch("time.time", return_value=1020.0), mock.patch(
                "codex_quota_guard.quota_query.QuotaQueryService._fetch_raw_payload",
                return_value=null_payload,
            ), redirect_stdout(io.StringIO()):
                code = cli_main(["--state-dir", str(state_dir), "check", "--live", "--json"])
            self.assertEqual(code, 30)

    def test_r4_p1_3_mcp_with_explicit_config_never_overridden_by_target_project_file(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "shared_state"
            proj_b = Path(td) / "proj_b"
            proj_b.mkdir()

            payload = {
                "rateLimitsByLimitId": {
                    "pool_a": _pool("pool_a", primary_used=10, secondary_used=10),
                    "pool_b": _pool("pool_b", primary_used=100, secondary_used=100, reached_type="rate_limit_reached"),
                }
            }

            class _Client:
                is_running = True
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]: return payload
                def close(self) -> None: pass

            QuotaMonitor(GuardConfig(state_dir=state_dir), client_factory=lambda _cb: _Client()).run_once()

            for direction, explicit_pool, project_pool, expected_state, expected_exit in (
                ("explicit_exhausted_vs_project_healthy", "pool_b", "pool_a", "STOP", 30),
                ("explicit_healthy_vs_project_exhausted", "pool_a", "pool_b", "NORMAL", 0),
            ):
                with self.subTest(direction=direction):
                    explicit_cfg_path = Path(td) / f"{direction}.json"
                    explicit_cfg_path.write_text(
                        json.dumps({"applicable_limit_ids": [explicit_pool]}), encoding="utf-8"
                    )
                    (proj_b / "quota-guard.json").write_text(
                        json.dumps({"applicable_limit_ids": [project_pool]}), encoding="utf-8"
                    )

                    # 1. CLI with explicit --config run inside proj_b
                    buf = io.StringIO()
                    old_cwd = os.getcwd()
                    try:
                        os.chdir(proj_b)
                        with redirect_stdout(buf):
                            code = cli_main(
                                [
                                    "--config",
                                    str(explicit_cfg_path),
                                    "--state-dir",
                                    str(state_dir),
                                    "check",
                                    "--json",
                                ]
                            )
                    finally:
                        os.chdir(old_cwd)
                    self.assertEqual(code, expected_exit)
                    self.assertEqual(json.loads(buf.getvalue())["state"], expected_state)

                    # 2. MCP loaded with the SAME explicit --config
                    cfg_explicit = load_config(explicit_cfg_path, state_dir_override=state_dir)
                    mcp = QuotaGuardMcpServer(cfg_explicit, default_project_root=Path(td))
                    self.assertEqual(
                        mcp.call_tool("get_execution_policy", {})["structuredContent"]["state"],
                        expected_state,
                    )
                    self.assertEqual(
                        mcp.call_tool("get_execution_policy", {"project_root": str(proj_b)})["structuredContent"]["state"],
                        expected_state,
                    )
                    cp = mcp.call_tool(
                        "save_checkpoint",
                        {"project_root": str(proj_b), "current_phase": direction},
                    )
                    self.assertFalse(cp["isError"])
                    self.assertEqual(cp["structuredContent"]["quota_state"], expected_state)
                    disk_state = json.loads((proj_b / ".handoff" / "state.json").read_text(encoding="utf-8"))
                    self.assertEqual(disk_state["quota"]["state"], expected_state)

    def test_r4_p2_1_live_recovery_to_true_unblocks_old_denied_cache_while_preserving_window_limits(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            now = [1000.0]
            cfg = GuardConfig(state_dir=state_dir, retry=RetryConfig(max_retries=0))

            denied_healthy_windows = {
                "ordinaryUsageAllowed": False,
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }

            class _Client:
                is_running = True
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]: return denied_healthy_windows
                def close(self) -> None: pass

            QuotaMonitor(cfg, client_factory=lambda _cb: _Client(), clock_fn=lambda: now[0]).run_once()

            # t=1010: Live query confirms ordinaryUsageAllowed=True -> exits 0
            allowed_payload = {
                "ordinaryUsageAllowed": True,
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }
            with mock.patch("time.time", return_value=1010.0), mock.patch(
                "codex_quota_guard.quota_query.QuotaQueryService._fetch_raw_payload",
                return_value=allowed_payload,
            ), redirect_stdout(io.StringIO()):
                self.assertEqual(
                    cli_main(["--state-dir", str(state_dir), "check", "--live", "--json"]),
                    0,
                )

            # t=1015: Default cached CLI and MCP now recompute as NORMAL (not stuck on old False!)
            buf = io.StringIO()
            with mock.patch("time.time", return_value=1015.0), redirect_stdout(buf):
                self.assertEqual(cli_main(["--state-dir", str(state_dir), "check", "--json"]), 0)
            self.assertEqual(json.loads(buf.getvalue())["state"], "NORMAL")

            mcp = QuotaGuardMcpServer(cfg, clock_fn=lambda: 1015.0)
            self.assertEqual(mcp.call_tool("get_execution_policy", {})["structuredContent"]["state"], "NORMAL")

            # t=1020: Subsequent live query returning null MUST exit 0 (NORMAL), not bounce back to 30!
            null_payload = {
                "ordinaryUsageAllowed": None,
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }
            with mock.patch("time.time", return_value=1020.0), mock.patch(
                "codex_quota_guard.quota_query.QuotaQueryService._fetch_raw_payload",
                return_value=null_payload,
            ), redirect_stdout(io.StringIO()):
                self.assertEqual(
                    cli_main(["--state-dir", str(state_dir), "check", "--live", "--json"]),
                    0,
                )

    def test_r4_p2_2_missing_cache_surfaces_stop_when_gate_recorded_explicit_denial(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            cfg = GuardConfig(state_dir=state_dir)

            # 1. No cache and no gate -> UNKNOWN (exit 40)
            with redirect_stdout(io.StringIO()):
                self.assertEqual(cli_main(["--state-dir", str(state_dir), "check", "--json"]), 40)

            # 2. Live query records explicit ordinaryUsageAllowed=False (still NO cache.json!)
            denied_payload = {
                "ordinaryUsageAllowed": False,
                "rateLimitsByLimitId": {"codex": _pool("codex", primary_used=10, secondary_used=10)},
            }
            with mock.patch(
                "codex_quota_guard.quota_query.QuotaQueryService._fetch_raw_payload",
                return_value=denied_payload,
            ), redirect_stdout(io.StringIO()):
                self.assertEqual(
                    cli_main(["--state-dir", str(state_dir), "check", "--live", "--json"]),
                    30,
                )
            self.assertFalse(cfg.cache_path.exists())

            # 3. Default cached CLI & MCP MUST surface STOP / should_stop_turn=True!
            buf = io.StringIO()
            with redirect_stdout(buf):
                code = cli_main(["--state-dir", str(state_dir), "check", "--json"])
            self.assertEqual(code, 30)
            data = json.loads(buf.getvalue())
            self.assertEqual(data["state"], "STOP")
            self.assertTrue(data["policy"]["should_stop_turn"])

            mcp = QuotaGuardMcpServer(cfg)
            pol = mcp.call_tool("get_execution_policy", {})["structuredContent"]
            self.assertEqual(pol["state"], "STOP")
            self.assertTrue(pol["policy"]["should_stop_turn"])

    def test_r4_p2_3_negative_test_counts_rejected_before_writing_handoff(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td) / "proj"
            repo.mkdir()
            state_dir = Path(td) / "state"
            mgr = HandoffManager(repo)
            mgr.save_checkpoint(project_goal="Keep clean", completeness=HandoffCompleteness.COMPLETE)
            orig_state = mgr.state_path.read_text(encoding="utf-8")

            # 1. CLI rejects --test-passed -1 with SystemExit(2) before touching files
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as cm:
                cli_main(
                    [
                        "--state-dir",
                        str(state_dir),
                        "handoff",
                        "--project",
                        str(repo),
                        "--test-command",
                        "negative test",
                        "--test-passed",
                        "-1",
                    ]
                )
            self.assertEqual(cm.exception.code, 2)
            self.assertEqual(mgr.state_path.read_text(encoding="utf-8"), orig_state)
            self.assertFalse(mgr.get_status()["state_corrupted"])

            # 2. Direct HandoffManager rejects negative counts with ValueError
            with self.assertRaises(ValueError):
                mgr.save_checkpoint(
                    test_record=TestEvidenceRecord(
                        command="pytest",
                        executed_at=1000.0,
                        executed_at_iso="2026-11-29T00:00:00Z",
                        passed=-1,
                        failed=0,
                        skipped=0,
                    )
                )
            self.assertEqual(mgr.state_path.read_text(encoding="utf-8"), orig_state)

    def test_r4_p2_4_null_dirty_files_snapshot_recovers_cleanly_and_omitted_field_stays_compatible(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td) / "proj"
            repo.mkdir()
            state_dir = Path(td) / "state"
            mgr = HandoffManager(repo)
            mgr.save_checkpoint(
                project_goal="Nested test field check",
                test_record=TestEvidenceRecord(
                    command="pytest",
                    executed_at=1000.0,
                    executed_at_iso="2026-11-29T00:00:00Z",
                    passed=3,
                    failed=0,
                    skipped=0,
                    exit_code=0,
                ),
                completeness=HandoffCompleteness.COMPLETE,
            )
            orig_md = mgr.handoff_md_path.read_text(encoding="utf-8")
            valid_state = json.loads(mgr.state_path.read_text(encoding="utf-8"))

            # Case A: dirty_files_snapshot = null -> state_corrupted=True, snapshot exits 0 writing recovery!
            null_field_state = json.loads(json.dumps(valid_state))
            null_field_state["test_records"][0]["dirty_files_snapshot"] = None
            mgr.state_path.write_text(json.dumps(null_field_state), encoding="utf-8")

            st_bad = mgr.get_status()
            self.assertTrue(st_bad["state_corrupted"])

            buf = io.StringIO()
            with redirect_stdout(buf):
                code = cli_main(["--state-dir", str(state_dir), "snapshot", "--project", str(repo), "--json"])
            self.assertEqual(code, 0)
            self.assertTrue(json.loads(buf.getvalue())["state"]["recovery_mode"])
            self.assertEqual(mgr.handoff_md_path.read_text(encoding="utf-8"), orig_md)

            # Case B: legacy record omitting optional dirty_files_snapshot -> still valid and readable!
            omitted_state = json.loads(json.dumps(valid_state))
            omitted_state["test_records"][0].pop("dirty_files_snapshot", None)
            mgr.state_path.write_text(json.dumps(omitted_state), encoding="utf-8")

            st_ok = mgr.get_status()
            self.assertFalse(st_ok["state_corrupted"])
            self.assertEqual(st_ok["test_evidence_summary"]["total_records"], 1)


if __name__ == "__main__":
    unittest.main()
