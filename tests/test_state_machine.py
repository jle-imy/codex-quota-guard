"""Phase 2 synthetic tests: boundaries, sudden drop, reset, duplicate notifications, stale/unknown."""

from __future__ import annotations

import unittest

from codex_quota_guard.config import ThresholdConfig
from codex_quota_guard.models import GuardState, QuotaDataStatus, QuotaSnapshot
from codex_quota_guard.quota_query import build_failure_snapshot, parse_rate_limits_response
from codex_quota_guard.state_machine import QuotaStateMachine, classify_snapshot, policy_for_state


def snap_with_remaining(
    remaining: float,
    *,
    queried_at: float = 1000.0,
    resets_at: int = 1800000000,
    limit_id: str = "codex",
) -> QuotaSnapshot:
    used = max(0.0, min(100.0, 100.0 - remaining))
    payload = {
        "rateLimitsByLimitId": {
            limit_id: {
                "limitId": limit_id,
                "primary": {
                    "usedPercent": used,
                    "windowDurationMins": 300,
                    "resetsAt": resets_at,
                },
                "secondary": {
                    "usedPercent": 10,
                    "windowDurationMins": 10080,
                    "resetsAt": resets_at + 500000,
                },
                "rateLimitReachedType": "rate_limit_reached" if remaining <= 0 else None,
            }
        }
    }
    return parse_rate_limits_response(payload, queried_at=queried_at, source="synthetic")


class TestQuotaStateMachine(unittest.TestCase):
    def test_exact_boundary_values_20_10_5(self) -> None:
        thresholds = ThresholdConfig(20.0, 10.0, 5.0)
        cases = [
            (100.0, GuardState.NORMAL),
            (20.1, GuardState.NORMAL),
            (20.0, GuardState.WARNING),
            (15.0, GuardState.WARNING),
            (10.1, GuardState.WARNING),
            (10.0, GuardState.DRAINING),
            (5.1, GuardState.DRAINING),
            (5.0, GuardState.STOP),
            (0.1, GuardState.STOP),
            (0.0, GuardState.STOP),
        ]
        for rem, expected in cases:
            with self.subTest(remaining=rem):
                state, _ = classify_snapshot(
                    snap_with_remaining(rem, queried_at=1000.0),
                    thresholds,
                    now=1005.0,
                    stale_after_seconds=180.0,
                )
                self.assertEqual(state, expected)

    def test_custom_configurable_thresholds(self) -> None:
        thresholds = ThresholdConfig(
            warning_max_remaining=30.0,
            draining_max_remaining=15.0,
            stop_max_remaining=8.0,
        )
        state_w, _ = classify_snapshot(snap_with_remaining(25.0), thresholds, now=1001.0)
        state_d, _ = classify_snapshot(snap_with_remaining(15.0), thresholds, now=1001.0)
        state_s, _ = classify_snapshot(snap_with_remaining(8.0), thresholds, now=1001.0)
        self.assertEqual(state_w, GuardState.WARNING)
        self.assertEqual(state_d, GuardState.DRAINING)
        self.assertEqual(state_s, GuardState.STOP)

    def test_sudden_drop_from_15_to_0_jumps_straight_to_stop(self) -> None:
        sm = QuotaStateMachine(ThresholdConfig(), stale_after_seconds=180.0)
        r1 = sm.evaluate(snap_with_remaining(15.0, queried_at=1000.0), now=1000.0)
        self.assertEqual(r1.state, GuardState.WARNING)
        self.assertEqual([e.event_type for e in r1.events], ["ENTER_WARNING"])

        r2 = sm.evaluate(snap_with_remaining(0.0, queried_at=1030.0), now=1030.0)
        self.assertEqual(r2.state, GuardState.STOP)
        self.assertEqual(r2.snapshot.status, QuotaDataStatus.EXHAUSTED)
        self.assertEqual([e.event_type for e in r2.events], ["ENTER_STOP"])
        self.assertTrue(r2.policy.should_stop_turn)
        self.assertFalse(r2.policy.allow_new_tasks)

    def test_duplicate_notifications_deduplicated_within_same_cycle(self) -> None:
        sm = QuotaStateMachine(ThresholdConfig(), stale_after_seconds=180.0)
        r1 = sm.evaluate(snap_with_remaining(18.0, queried_at=1000.0), now=1000.0)
        self.assertEqual([e.event_type for e in r1.events], ["ENTER_WARNING"])

        # Repeated identical / near-identical notification should NOT re-emit ENTER_WARNING
        r2 = sm.evaluate(snap_with_remaining(17.0, queried_at=1010.0), now=1010.0)
        self.assertEqual(r2.events, [])

        # Even if a delayed notification briefly reports 21% and then 18% again in same reset cycle,
        # ENTER_WARNING for the same cycle is deduplicated!
        r3 = sm.evaluate(snap_with_remaining(21.0, queried_at=1015.0), now=1015.0)
        self.assertEqual([e.event_type for e in r3.events], ["RECOVER_NORMAL"])
        r4 = sm.evaluate(snap_with_remaining(18.0, queried_at=1020.0), now=1020.0)
        self.assertEqual(r4.state, GuardState.WARNING)
        self.assertEqual(r4.events, [])

    def test_quota_reset_emits_event_and_rearms_cycle_dedup(self) -> None:
        sm = QuotaStateMachine(ThresholdConfig(), stale_after_seconds=180.0)
        sm.evaluate(snap_with_remaining(4.0, queried_at=1000.0, resets_at=1800000000), now=1000.0)
        self.assertEqual(sm.current_state, GuardState.STOP)

        # Window resets: resets_at advances and remaining jumps back to 100%
        reset_res = sm.evaluate(
            snap_with_remaining(100.0, queried_at=1100.0, resets_at=1800018000),
            now=1100.0,
        )
        self.assertTrue(reset_res.quota_reset_detected)
        self.assertEqual(reset_res.state, GuardState.NORMAL)
        event_types = [e.event_type for e in reset_res.events]
        self.assertIn("QUOTA_RESET", event_types)
        self.assertIn("RECOVER_NORMAL", event_types)

        # In the new cycle, dropping to STOP again MUST emit a fresh ENTER_STOP event!
        new_drop = sm.evaluate(
            snap_with_remaining(3.0, queried_at=1200.0, resets_at=1800018000),
            now=1200.0,
        )
        self.assertEqual([e.event_type for e in new_drop.events], ["ENTER_STOP"])

    def test_unknown_and_stale_policies_are_conservative(self) -> None:
        sm = QuotaStateMachine(ThresholdConfig(), stale_after_seconds=60.0)
        unk = build_failure_snapshot("network_down", queried_at=1000.0)
        res_unk = sm.evaluate(unk, now=1000.0)
        self.assertEqual(res_unk.state, GuardState.UNKNOWN)
        self.assertFalse(res_unk.policy.allow_new_tasks)
        self.assertFalse(res_unk.policy.allow_high_cost_reasoning)

        # Known reading becomes STALE after stale_after_seconds
        known = snap_with_remaining(50.0, queried_at=1000.0)
        sm.evaluate(known, now=1010.0)
        res_stale = sm.evaluate(known, now=1100.0)
        self.assertEqual(res_stale.state, GuardState.STALE)
        self.assertTrue(res_stale.snapshot.is_stale)
        self.assertFalse(res_stale.policy.allow_high_cost_reasoning)

        # Policy invariants for all states
        self.assertTrue(policy_for_state(GuardState.NORMAL).allow_subagents)
        self.assertFalse(policy_for_state(GuardState.WARNING).allow_large_tasks)
        self.assertTrue(policy_for_state(GuardState.DRAINING).should_wrap_up)
        self.assertTrue(policy_for_state(GuardState.STOP).should_stop_turn)

    def test_state_machine_serialization_round_trip(self) -> None:
        sm = QuotaStateMachine(ThresholdConfig(), stale_after_seconds=180.0)
        sm.evaluate(snap_with_remaining(14.0, queried_at=1000.0), now=1000.0)
        restored = QuotaStateMachine.from_dict(
            sm.to_dict(), ThresholdConfig(), stale_after_seconds=180.0
        )
        self.assertEqual(restored.current_state, GuardState.WARNING)
        self.assertEqual(restored.emitted_dedup_keys, sm.emitted_dedup_keys)
        # Re-evaluating same state after restore does not duplicate alert
        r_after = restored.evaluate(snap_with_remaining(13.0, queried_at=1060.0), now=1060.0)
        self.assertEqual(r_after.events, [])


if __name__ == "__main__":
    unittest.main()
