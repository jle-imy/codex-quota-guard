"""Unit and integration tests for independent short-window (5h) and long-window (weekly) thresholds."""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any
from unittest import mock

from codex_quota_guard.cli import main as cli_main
from codex_quota_guard.config import (
    ConfigError,
    GuardConfig,
    RetryConfig,
    ThresholdConfig,
    default_weekly_thresholds,
    load_config,
)
from codex_quota_guard.mcp_server import QuotaGuardMcpServer
from codex_quota_guard.models import GuardState
from codex_quota_guard.monitor import QuotaMonitor, read_cached_quota
from codex_quota_guard.quota_query import parse_rate_limits_response
from codex_quota_guard.state_machine import QuotaStateMachine, classify_snapshot


def make_dual_payload(
    *,
    primary_remaining: float,
    secondary_remaining: float,
    primary_mins: int | None = 300,
    secondary_mins: int | None = 10080,
    primary_resets_at: int = 1800000000,
    secondary_resets_at: int = 1800500000,
    limit_id: str = "codex",
) -> dict[str, Any]:
    p_used = round(max(0.0, min(100.0, 100.0 - primary_remaining)), 2)
    s_used = round(max(0.0, min(100.0, 100.0 - secondary_remaining)), 2)
    reached = "rate_limit_reached" if (p_used >= 100.0 or s_used >= 100.0) else None
    bucket = {
        "limitId": limit_id,
        "limitName": f"Pool {limit_id}",
        "planType": "plus",
        "primary": {
            "usedPercent": p_used,
            "windowDurationMins": primary_mins,
            "resetsAt": primary_resets_at,
        },
        "secondary": {
            "usedPercent": s_used,
            "windowDurationMins": secondary_mins,
            "resetsAt": secondary_resets_at,
        },
        "rateLimitReachedType": reached,
        "spendControlReached": False,
    }
    return {"rateLimits": bucket, "rateLimitsByLimitId": {limit_id: bucket}}


class TestDualWindowThresholds(unittest.TestCase):
    def test_weekly_exact_boundaries_10_5_3_with_healthy_5h(self) -> None:
        short_th = ThresholdConfig(20.0, 10.0, 5.0)
        weekly_th = default_weekly_thresholds()  # 10 / 5 / 3
        cases = [
            (50.0, GuardState.NORMAL),
            (13.0, GuardState.NORMAL),
            (10.1, GuardState.NORMAL),
            (10.0, GuardState.WARNING),
            (5.1, GuardState.WARNING),
            (5.0, GuardState.DRAINING),
            (3.1, GuardState.DRAINING),
            (3.0, GuardState.STOP),
            (0.1, GuardState.STOP),
            (0.0, GuardState.STOP),
        ]
        for weekly_rem, expected in cases:
            with self.subTest(weekly_remaining=weekly_rem):
                snap = parse_rate_limits_response(
                    make_dual_payload(primary_remaining=90.0, secondary_remaining=weekly_rem),
                    queried_at=1000.0,
                )
                state, checked = classify_snapshot(
                    snap,
                    short_th,
                    weekly_thresholds=weekly_th,
                    now=1005.0,
                )
                self.assertEqual(state, expected)
                self.assertEqual(checked.limiting_window, "secondary")
                self.assertEqual(checked.effective_remaining_percent, weekly_rem)

    def test_cross_window_severity_beats_raw_lower_percentage(self) -> None:
        short_th = ThresholdConfig(20.0, 10.0, 5.0)
        weekly_th = default_weekly_thresholds()  # 10 / 5 / 3

        # 5h = 8% (DRAINING) vs weekly = 7% (WARNING): DRAINING MUST win, pointing to primary @ 8%!
        snap1 = parse_rate_limits_response(
            make_dual_payload(primary_remaining=8.0, secondary_remaining=7.0),
            queried_at=1000.0,
        )
        state1, checked1 = classify_snapshot(snap1, short_th, weekly_thresholds=weekly_th, now=1005.0)
        self.assertEqual(state1, GuardState.DRAINING)
        self.assertEqual(checked1.limiting_window, "primary")
        self.assertEqual(checked1.effective_remaining_percent, 8.0)

        # 5h = 15% (WARNING) vs weekly = 3% (STOP): STOP MUST win, pointing to secondary @ 3%!
        snap2 = parse_rate_limits_response(
            make_dual_payload(primary_remaining=15.0, secondary_remaining=3.0),
            queried_at=1000.0,
        )
        state2, checked2 = classify_snapshot(snap2, short_th, weekly_thresholds=weekly_th, now=1005.0)
        self.assertEqual(state2, GuardState.STOP)
        self.assertEqual(checked2.limiting_window, "secondary")
        self.assertEqual(checked2.effective_remaining_percent, 3.0)

        # 5h = 5% (STOP) vs weekly = 4% (DRAINING): STOP MUST win, pointing to primary @ 5%!
        snap3 = parse_rate_limits_response(
            make_dual_payload(primary_remaining=5.0, secondary_remaining=4.0),
            queried_at=1000.0,
        )
        state3, checked3 = classify_snapshot(snap3, short_th, weekly_thresholds=weekly_th, now=1005.0)
        self.assertEqual(state3, GuardState.STOP)
        self.assertEqual(checked3.limiting_window, "primary")
        self.assertEqual(checked3.effective_remaining_percent, 5.0)

    def test_missing_duration_conservatively_uses_short_thresholds(self) -> None:
        short_th = ThresholdConfig(20.0, 10.0, 5.0)
        weekly_th = ThresholdConfig(10.0, 5.0, 3.0)
        # If secondary omits windowDurationMins, do NOT assume it is weekly -> apply stricter 20/10/5!
        snap = parse_rate_limits_response(
            make_dual_payload(primary_remaining=90.0, secondary_remaining=12.0, secondary_mins=None),
            queried_at=1000.0,
        )
        state, _ = classify_snapshot(snap, short_th, weekly_thresholds=weekly_th, now=1005.0)
        self.assertEqual(state, GuardState.WARNING)

    def test_applicable_pool_ids_isolated_during_dual_window_classification(self) -> None:
        raw = {
            "rateLimitsByLimitId": {
                "pool_a": make_dual_payload(
                    primary_remaining=4.0, secondary_remaining=50.0, limit_id="pool_a"
                )["rateLimits"],
                "pool_b": make_dual_payload(
                    primary_remaining=80.0, secondary_remaining=13.0, limit_id="pool_b"
                )["rateLimits"],
            }
        }
        snap_b = parse_rate_limits_response(raw, queried_at=1000.0, applicable_limit_ids=["pool_b"])
        state_b, checked_b = classify_snapshot(
            snap_b,
            ThresholdConfig(20.0, 10.0, 5.0),
            weekly_thresholds=default_weekly_thresholds(),
            now=1005.0,
        )
        self.assertEqual(state_b, GuardState.NORMAL)
        self.assertEqual(checked_b.limiting_pool_id, "pool_b")

    def test_custom_weekly_thresholds_config_and_validation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "cfg.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "thresholds": {
                            "warning_max_remaining": 25.0,
                            "draining_max_remaining": 12.0,
                            "stop_max_remaining": 6.0,
                        },
                        "weekly_thresholds": {
                            "warning_max_remaining": 15.0,
                            "draining_max_remaining": 8.0,
                            "stop_max_remaining": 4.0,
                        },
                    }
                ),
                encoding="utf-8",
            )
            cfg = load_config(cfg_path)
            self.assertEqual(cfg.weekly_thresholds, ThresholdConfig(15.0, 8.0, 4.0))

            bad_cfg = Path(td) / "bad.json"
            bad_cfg.write_text(
                json.dumps(
                    {
                        "weekly_thresholds": {
                            "warning_max_remaining": 5.0,
                            "draining_max_remaining": 10.0,
                            "stop_max_remaining": 3.0,
                        }
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(ConfigError):
                load_config(bad_cfg)

    def test_end_to_end_cli_mcp_monitor_weekly_lifecycle_and_5h_reset_at_13_percent_weekly(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "state"
            cfg = GuardConfig(state_dir=state_dir, retry=RetryConfig(max_retries=0))
            now = [1000.0]

            sequence = [
                # 1. 5h exhausted (0%) while weekly is 13% -> STOP
                make_dual_payload(primary_remaining=0.0, secondary_remaining=13.0, primary_resets_at=1800000000),
                # 2. 5h resets to 100% while weekly is 13% -> QUOTA_RESET + NORMAL!
                make_dual_payload(primary_remaining=100.0, secondary_remaining=13.0, primary_resets_at=1800018000),
                # 3. Weekly drops to 10% -> WARNING (exit 10)
                make_dual_payload(primary_remaining=80.0, secondary_remaining=10.0, primary_resets_at=1800018000),
                # 4. Weekly drops to 5% -> DRAINING (exit 20)
                make_dual_payload(primary_remaining=70.0, secondary_remaining=5.0, primary_resets_at=1800018000),
                # 5. Weekly drops to 3% -> STOP (exit 30, should_stop_turn=True) BEFORE 0%!
                make_dual_payload(primary_remaining=60.0, secondary_remaining=3.0, primary_resets_at=1800018000),
            ]
            idx = [0]

            class _SeqClient:
                is_running = True
                def start(self) -> dict[str, Any]: return {}
                def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]:
                    out = sequence[idx[0]]
                    idx[0] += 1
                    return out
                def close(self) -> None: pass

            monitor = QuotaMonitor(cfg, client_factory=lambda _cb: _SeqClient(), clock_fn=lambda: now[0])
            monitor._lock.acquire()
            try:
                r1 = monitor.poll_once()
                self.assertEqual(r1.state, GuardState.STOP)

                now[0] = 1060.0
                r2 = monitor.poll_once()
                self.assertTrue(r2.quota_reset_detected)
                self.assertEqual(r2.state, GuardState.NORMAL)

                expected_steps = [
                    (1120.0, GuardState.WARNING, 10, False),
                    (1180.0, GuardState.DRAINING, 20, False),
                    (1240.0, GuardState.STOP, 30, True),
                ]
                for ts, exp_state, exp_code, exp_stop_turn in expected_steps:
                    now[0] = ts
                    res = monitor.poll_once()
                    self.assertEqual(res.state, exp_state)

                    cached = read_cached_quota(cfg, now=ts + 5.0)
                    assert cached is not None
                    self.assertEqual(cached.state, exp_state)

                    mcp = QuotaGuardMcpServer(cfg, clock_fn=lambda t=ts + 5.0: t)
                    pol = mcp.call_tool("get_execution_policy", {})["structuredContent"]
                    self.assertEqual(pol["state"], exp_state.value)
                    self.assertEqual(pol["policy"]["should_stop_turn"], exp_stop_turn)

                    # Verify CLI exit code matches
                    buf = io.StringIO()
                    with mock.patch("time.time", return_value=ts + 5.0), redirect_stdout(buf):
                        code = cli_main(["--state-dir", str(state_dir), "check", "--json"])
                    self.assertEqual(code, exp_code)
            finally:
                monitor._close_client()
                monitor._lock.release()


if __name__ == "__main__":
    unittest.main()
