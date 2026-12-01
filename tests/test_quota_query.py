"""Phase 1 synthetic tests: quota normalization, multi-pool min, strict model mapping, failures."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Any

from codex_quota_guard.codex_rpc import CodexRpcError, CodexRpcTimeoutError
from codex_quota_guard.config import ConfigError, GuardConfig, RetryConfig, load_config
from codex_quota_guard.models import QuotaDataStatus
from codex_quota_guard.quota_query import (
    QuotaQueryService,
    apply_staleness,
    merge_sparse_rate_limit_update,
    parse_rate_limits_response,
)


def make_pool_payload(
    *,
    limit_id: str = "codex",
    limit_name: str | None = None,
    primary_used: int | None = 25,
    primary_mins: int = 300,
    primary_resets_at: int = 1800000000,
    secondary_used: int | None = 10,
    secondary_mins: int = 10080,
    secondary_resets_at: int = 1800500000,
    reached_type: str | None = None,
    spend_control_reached: bool | None = False,
) -> dict[str, Any]:
    return {
        "limitId": limit_id,
        "limitName": limit_name,
        "planType": "plus",
        "primary": (
            {
                "usedPercent": primary_used,
                "windowDurationMins": primary_mins,
                "resetsAt": primary_resets_at,
            }
            if primary_used is not None
            else None
        ),
        "secondary": (
            {
                "usedPercent": secondary_used,
                "windowDurationMins": secondary_mins,
                "resetsAt": secondary_resets_at,
            }
            if secondary_used is not None
            else None
        ),
        "credits": {"hasCredits": False, "unlimited": False, "balance": "0"},
        "individualLimit": None,
        "spendControlReached": spend_control_reached,
        "rateLimitReachedType": reached_type,
    }


class TestQuotaQuery(unittest.TestCase):
    def test_normal_single_pool_picks_lower_remaining_window(self) -> None:
        raw = {
            "rateLimits": make_pool_payload(primary_used=25, secondary_used=40),
            "rateLimitsByLimitId": {
                "codex": make_pool_payload(primary_used=25, secondary_used=40),
            },
            "rateLimitResetCredits": {"availableCount": 3, "credits": []},
        }
        snap = parse_rate_limits_response(raw, queried_at=1795000000.0, source="synthetic")
        self.assertEqual(snap.status, QuotaDataStatus.KNOWN)
        self.assertEqual(snap.effective_remaining_percent, 60.0)
        self.assertEqual(snap.effective_used_percent, 40.0)
        self.assertEqual(snap.limiting_pool_id, "codex")
        self.assertEqual(snap.limiting_window, "secondary")
        self.assertEqual(snap.limiting_window_duration_mins, 10080)
        self.assertEqual(snap.reset_credits_available, 3)
        self.assertFalse(snap.is_stale)

    def test_multi_pool_takes_minimum_remaining(self) -> None:
        raw = {
            "rateLimits": make_pool_payload(limit_id="codex", primary_used=20, secondary_used=30),
            "rateLimitsByLimitId": {
                "codex": make_pool_payload(limit_id="codex", primary_used=20, secondary_used=30),
                "codex_spark": make_pool_payload(
                    limit_id="codex_spark",
                    limit_name="Spark Pool",
                    primary_used=92,
                    secondary_used=50,
                ),
            },
        }
        snap = parse_rate_limits_response(raw, queried_at=1795000000.0, source="synthetic")
        self.assertEqual(snap.status, QuotaDataStatus.KNOWN)
        self.assertEqual(snap.effective_remaining_percent, 8.0)
        self.assertEqual(snap.limiting_pool_id, "codex_spark")
        self.assertEqual(snap.limiting_pool_name, "Spark Pool")
        self.assertEqual(snap.limiting_window, "primary")

    def test_unknown_model_never_guesses_by_string(self) -> None:
        raw = {
            "rateLimitsByLimitId": {
                "codex": make_pool_payload(limit_id="codex", primary_used=10),
                "codex_astra_fake": make_pool_payload(
                    limit_id="codex_astra_fake",
                    limit_name="GPT-6.2 Astra",
                    primary_used=5,
                ),
            }
        }
        # Even though "astra" appears in limitId/limitName, we MUST NOT guess by substring!
        snap = parse_rate_limits_response(
            raw,
            queried_at=1795000000.0,
            source="synthetic",
            requested_model="gpt-6.2-astra",
        )
        self.assertEqual(snap.status, QuotaDataStatus.UNKNOWN)
        self.assertIsNone(snap.effective_remaining_percent)
        self.assertEqual(snap.failure_reason, "model_pool_unmapped")
        self.assertEqual(snap.model_mapping.status, "unmapped")
        self.assertIn("codex", snap.pools)

    def test_explicit_config_model_mapping_uses_minimum_of_mapped_pools(self) -> None:
        raw = {
            "rateLimitsByLimitId": {
                "codex": make_pool_payload(limit_id="codex", primary_used=30, secondary_used=10),
                "pool_b": make_pool_payload(limit_id="pool_b", primary_used=86, secondary_used=20),
                "unrelated_exhausted": make_pool_payload(
                    limit_id="unrelated_exhausted", primary_used=100
                ),
            }
        }
        snap = parse_rate_limits_response(
            raw,
            queried_at=1795000000.0,
            source="synthetic",
            requested_model="gpt-6.2-astra",
            model_pool_map={"gpt-6.2-astra": ["codex", "pool_b"]},
        )
        self.assertEqual(snap.status, QuotaDataStatus.KNOWN)
        self.assertEqual(snap.effective_remaining_percent, 14.0)
        self.assertEqual(snap.limiting_pool_id, "pool_b")
        self.assertEqual(snap.model_mapping.status, "explicit_config")

    def test_missing_fields_never_interpreted_as_100_percent(self) -> None:
        raw_empty = {"rateLimits": {"limitId": "codex", "primary": None, "secondary": None}}
        snap = parse_rate_limits_response(raw_empty, queried_at=1795000000.0, source="synthetic")
        self.assertEqual(snap.status, QuotaDataStatus.UNKNOWN)
        self.assertIsNone(snap.effective_remaining_percent)
        self.assertEqual(snap.failure_reason, "missing_quota_window_fields")

    def test_exhausted_by_used_percent_or_reached_flag(self) -> None:
        raw = {
            "rateLimitsByLimitId": {
                "codex": make_pool_payload(
                    primary_used=100, secondary_used=30, reached_type="rate_limit_reached"
                )
            }
        }
        snap = parse_rate_limits_response(raw, queried_at=1795000000.0, source="synthetic")
        self.assertEqual(snap.status, QuotaDataStatus.EXHAUSTED)
        self.assertEqual(snap.effective_remaining_percent, 0.0)

    def test_sparse_notification_merge_preserves_metadata(self) -> None:
        base = {
            "rateLimits": make_pool_payload(limit_id="codex", limit_name="Codex Main", primary_used=20),
            "rateLimitsByLimitId": {
                "codex": make_pool_payload(limit_id="codex", limit_name="Codex Main", primary_used=20),
            },
        }
        sparse = {
            "rateLimits": {
                "limitId": "codex",
                "limitName": None,
                "planType": None,
                "primary": {"usedPercent": 85, "windowDurationMins": None, "resetsAt": None},
                "secondary": None,
            }
        }
        merged = merge_sparse_rate_limit_update(base, sparse)
        snap = parse_rate_limits_response(merged, queried_at=1795000010.0, source="notification")
        self.assertEqual(snap.effective_remaining_percent, 15.0)
        self.assertEqual(snap.limiting_pool_name, "Codex Main")
        self.assertEqual(snap.limiting_window_duration_mins, 300)
        self.assertEqual(snap.pools["codex"].secondary.remaining_percent, 90.0)  # type: ignore[union-attr]

    def test_staleness_detection(self) -> None:
        raw = {"rateLimitsByLimitId": {"codex": make_pool_payload(primary_used=40)}}
        snap = parse_rate_limits_response(raw, queried_at=1000.0, source="synthetic")
        fresh = apply_staleness(snap, now=1100.0, stale_after_seconds=180.0)
        self.assertEqual(fresh.status, QuotaDataStatus.KNOWN)
        self.assertFalse(fresh.is_stale)

        stale = apply_staleness(snap, now=1250.0, stale_after_seconds=180.0)
        self.assertEqual(stale.status, QuotaDataStatus.STALE)
        self.assertTrue(stale.is_stale)
        self.assertEqual(stale.effective_remaining_percent, 60.0)
        self.assertEqual(stale.stale_age_seconds, 250.0)

    def test_query_timeout_and_failure_with_bounded_backoff(self) -> None:
        delays: list[float] = []

        class FailingTransport:
            def __init__(self, exc: Exception) -> None:
                self.exc = exc
                self.calls = 0

            def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]:
                self.calls += 1
                raise self.exc

        cfg = GuardConfig(
            retry=RetryConfig(
                max_retries=2,
                initial_backoff_seconds=1.0,
                max_backoff_seconds=5.0,
                backoff_multiplier=2.0,
            )
        )

        # Case 1: Timeout with no previous snapshot -> UNKNOWN (never 100%)
        timeout_transport = FailingTransport(CodexRpcTimeoutError("timed out"))
        svc = QuotaQueryService(
            cfg,
            transport=timeout_transport,
            sleep_fn=delays.append,
            clock_fn=lambda: 2000.0,
        )
        snap = svc.query_once()
        self.assertEqual(timeout_transport.calls, 3)
        self.assertEqual(delays, [1.0, 2.0])
        self.assertEqual(snap.status, QuotaDataStatus.UNKNOWN)
        self.assertIsNone(snap.effective_remaining_percent)
        self.assertIn("query_timeout", snap.failure_reason or "")

        # Case 2: RPC failure with previous valid snapshot -> STALE preserving last valid value
        prev = parse_rate_limits_response(
            {"rateLimitsByLimitId": {"codex": make_pool_payload(primary_used=75)}},
            queried_at=1900.0,
        )
        err_transport = FailingTransport(CodexRpcError("connection refused"))
        svc2 = QuotaQueryService(
            cfg,
            transport=err_transport,
            sleep_fn=lambda _: None,
            clock_fn=lambda: 2100.0,
        )
        degraded = svc2.query_once(previous_snapshot=prev)
        self.assertEqual(degraded.status, QuotaDataStatus.STALE)
        self.assertTrue(degraded.is_stale)
        self.assertEqual(degraded.effective_remaining_percent, 25.0)
        self.assertIn("rpc_error", degraded.failure_reason or "")

    def test_config_rejects_secrets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            bad_cfg = Path(td) / "bad.json"
            bad_cfg.write_text('{"api_key": "sk-never-allow"}', encoding="utf-8")
            with self.assertRaises(ConfigError):
                load_config(bad_cfg)


if __name__ == "__main__":
    unittest.main()
