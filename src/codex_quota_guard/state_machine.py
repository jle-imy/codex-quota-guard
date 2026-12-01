"""Phase 2: Configurable per-window quota state machine, execution policy, and event deduplication.

Supports independent threshold tiers for:
- Short rolling windows (`<= 24h`, e.g. 5-hour 300m `primary`): default `20% / 10% / 5%`
- Long rolling windows (`> 24h`, e.g. 7-day 10080m `secondary`): default `10% / 5% / 3%`

Every applicable pool and window is classified against its own threshold tier, and the
overall `GuardState` is the MOST SEVERE state (`STOP > DRAINING > WARNING > NORMAL`) across
them, with the snapshot's limiting pool/window pointing to the actual triggering window.
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass, field, replace
from typing import Any

from .config import ThresholdConfig
from .models import (
    LONG_WINDOW_THRESHOLD_MINS,
    ExecutionPolicy,
    GuardState,
    QuotaDataStatus,
    QuotaPool,
    QuotaSnapshot,
    QuotaWindow,
    StateTransitionEvent,
    unix_to_iso,
)
from .quota_query import apply_staleness

_EVENT_TYPES_BY_STATE: dict[GuardState, str] = {
    GuardState.NORMAL: "RECOVER_NORMAL",
    GuardState.WARNING: "ENTER_WARNING",
    GuardState.DRAINING: "ENTER_DRAINING",
    GuardState.STOP: "ENTER_STOP",
    GuardState.UNKNOWN: "ENTER_UNKNOWN",
    GuardState.STALE: "ENTER_STALE",
}

_CYCLE_DEDUP_EVENTS = {"ENTER_WARNING", "ENTER_DRAINING", "ENTER_STOP"}

_STATE_SEVERITY: dict[GuardState, int] = {
    GuardState.NORMAL: 0,
    GuardState.WARNING: 1,
    GuardState.DRAINING: 2,
    GuardState.STOP: 3,
}


def thresholds_for_window_duration(
    duration_mins: int | None,
    short_thresholds: ThresholdConfig,
    weekly_thresholds: ThresholdConfig | None = None,
) -> ThresholdConfig:
    """Select short-window or weekly-window thresholds based on verified window duration.

    When `duration_mins` is unknown/omitted, conservatively applies `short_thresholds`.
    """
    if (
        weekly_thresholds is not None
        and duration_mins is not None
        and duration_mins > LONG_WINDOW_THRESHOLD_MINS
    ):
        return weekly_thresholds
    return short_thresholds


def _classify_remaining(remaining: float, thresholds: ThresholdConfig) -> GuardState:
    if remaining <= thresholds.stop_max_remaining:
        return GuardState.STOP
    if remaining <= thresholds.draining_max_remaining:
        return GuardState.DRAINING
    if remaining <= thresholds.warning_max_remaining:
        return GuardState.WARNING
    return GuardState.NORMAL


def classify_snapshot(
    snapshot: QuotaSnapshot,
    thresholds: ThresholdConfig,
    *,
    weekly_thresholds: ThresholdConfig | None = None,
    now: float | None = None,
    stale_after_seconds: float = 180.0,
) -> tuple[GuardState, QuotaSnapshot]:
    """Classify a QuotaSnapshot into a GuardState after applying staleness and per-window tiers."""
    checked = apply_staleness(snapshot, now=now, stale_after_seconds=stale_after_seconds)

    if checked.status == QuotaDataStatus.UNKNOWN:
        return GuardState.UNKNOWN, checked
    if checked.status == QuotaDataStatus.STALE or checked.is_stale:
        return GuardState.STALE, checked
    if checked.status == QuotaDataStatus.EXHAUSTED:
        return GuardState.STOP, checked

    eval_pool_ids = (
        list(checked.applicable_pool_ids)
        if checked.applicable_pool_ids
        else list(checked.pools.keys())
    )
    candidates: list[tuple[GuardState, QuotaPool, QuotaWindow]] = []
    for pid in eval_pool_ids:
        pool = checked.pools.get(pid)
        if pool is None:
            continue
        for win in pool.windows():
            win_th = thresholds_for_window_duration(
                win.window_duration_mins,
                thresholds,
                weekly_thresholds,
            )
            win_state = _classify_remaining(win.remaining_percent, win_th)
            candidates.append((win_state, pool, win))

    if candidates:
        # Pick the most severe GuardState; break ties by lowest remaining percent,
        # shortest window duration (most immediate constraint), then pool/window name.
        worst_state, worst_pool, worst_win = min(
            candidates,
            key=lambda item: (
                -_STATE_SEVERITY[item[0]],
                item[2].remaining_percent,
                item[2].window_duration_mins if item[2].window_duration_mins is not None else 10**9,
                item[1].limit_id,
                item[2].name,
            ),
        )
        eff_rem = round(worst_win.remaining_percent, 2)
        eff_used = round(max(0.0, min(100.0, 100.0 - eff_rem)), 2)
        updated = replace(
            checked,
            effective_remaining_percent=eff_rem,
            effective_used_percent=eff_used,
            limiting_pool_id=worst_pool.limit_id,
            limiting_pool_name=worst_pool.limit_name,
            limiting_window=worst_win.name,
            limiting_window_duration_mins=worst_win.window_duration_mins,
            limiting_resets_at=worst_win.resets_at,
            limiting_resets_at_iso=worst_win.resets_at_iso,
        )
        return worst_state, updated

    remaining = checked.effective_remaining_percent
    if remaining is None:
        return GuardState.UNKNOWN, checked

    fallback_th = thresholds_for_window_duration(
        checked.limiting_window_duration_mins,
        thresholds,
        weekly_thresholds,
    )
    return _classify_remaining(remaining, fallback_th), checked


def _format_threshold_range(
    state: GuardState,
    thresholds: ThresholdConfig | None,
    weekly_thresholds: ThresholdConfig | None,
) -> str:
    short_th = thresholds or ThresholdConfig()
    if weekly_thresholds is None or weekly_thresholds == short_th:
        if state == GuardState.NORMAL:
            return f"> {short_th.warning_max_remaining:g}%"
        if state == GuardState.WARNING:
            return f"{short_th.draining_max_remaining:g}% < remaining <= {short_th.warning_max_remaining:g}%"
        if state == GuardState.DRAINING:
            return f"{short_th.stop_max_remaining:g}% < remaining <= {short_th.draining_max_remaining:g}%"
        return f"<= {short_th.stop_max_remaining:g}% or exhausted"

    if state == GuardState.NORMAL:
        return (
            f"5h > {short_th.warning_max_remaining:g}% and "
            f"weekly > {weekly_thresholds.warning_max_remaining:g}%"
        )
    if state == GuardState.WARNING:
        return (
            f"5h <= {short_th.warning_max_remaining:g}% or "
            f"weekly <= {weekly_thresholds.warning_max_remaining:g}%"
        )
    if state == GuardState.DRAINING:
        return (
            f"5h <= {short_th.draining_max_remaining:g}% or "
            f"weekly <= {weekly_thresholds.draining_max_remaining:g}%"
        )
    return (
        f"5h <= {short_th.stop_max_remaining:g}%, "
        f"weekly <= {weekly_thresholds.stop_max_remaining:g}%, or exhausted"
    )


def policy_for_state(
    state: GuardState,
    *,
    thresholds: ThresholdConfig | None = None,
    weekly_thresholds: ThresholdConfig | None = None,
) -> ExecutionPolicy:
    """Return the behavioral ExecutionPolicy for a given GuardState."""
    if state == GuardState.NORMAL:
        band = _format_threshold_range(state, thresholds, weekly_thresholds)
        return ExecutionPolicy(
            state=state,
            allow_new_tasks=True,
            allow_large_tasks=True,
            allow_subagents=True,
            allow_high_cost_reasoning=True,
            should_update_handoff=False,
            should_wrap_up=False,
            should_stop_turn=False,
            avoid_rerunning_valid_tests=True,
            summary=f"Quota is healthy ({band}). Proceed normally and checkpoint at major milestones.",
            recommended_actions=[
                "Proceed with planned implementation and testing.",
                "Starting new modules and subagents is allowed.",
                "Update .handoff/ at major engineering milestones.",
            ],
        )

    if state == GuardState.WARNING:
        band = _format_threshold_range(state, thresholds, weekly_thresholds)
        return ExecutionPolicy(
            state=state,
            allow_new_tasks=True,
            allow_large_tasks=False,
            allow_subagents=False,
            allow_high_cost_reasoning=True,
            should_update_handoff=True,
            should_wrap_up=False,
            should_stop_turn=False,
            avoid_rerunning_valid_tests=True,
            summary=f"Quota is in WARNING range ({band}). Narrow scope and checkpoint frequently.",
            recommended_actions=[
                "Shrink task granularity and focus on finishing the current module.",
                "Avoid launching large independent tasks or unnecessary subagents.",
                "Increase .handoff/ checkpoint frequency via save_checkpoint.",
            ],
        )

    if state == GuardState.DRAINING:
        band = _format_threshold_range(state, thresholds, weekly_thresholds)
        return ExecutionPolicy(
            state=state,
            allow_new_tasks=False,
            allow_large_tasks=False,
            allow_subagents=False,
            allow_high_cost_reasoning=False,
            should_update_handoff=True,
            should_wrap_up=True,
            should_stop_turn=False,
            avoid_rerunning_valid_tests=True,
            summary=f"Quota is DRAINING ({band}). Wrap up current module and prepare handoff.",
            recommended_actions=[
                "Do NOT start new large tasks or non-essential subagents.",
                "Finish only necessary cleanup for the current module.",
                "Persist verified test evidence to .handoff/TEST_RESULTS.md.",
                "Generate complete .handoff/HANDOFF.md, state.json, and NEXT_PROMPT.md.",
                "Prepare to end the current turn cleanly.",
            ],
        )

    if state == GuardState.STOP:
        band = _format_threshold_range(state, thresholds, weekly_thresholds)
        return ExecutionPolicy(
            state=state,
            allow_new_tasks=False,
            allow_large_tasks=False,
            allow_subagents=False,
            allow_high_cost_reasoning=False,
            should_update_handoff=True,
            should_wrap_up=True,
            should_stop_turn=True,
            avoid_rerunning_valid_tests=True,
            summary=f"Quota is at STOP threshold ({band}). Save handoff and stop at a safe boundary.",
            recommended_actions=[
                "Do NOT start any new development or high-cost reasoning tasks.",
                "Do NOT re-run tests that already have valid evidence for the current code state.",
                "Save essential handoff state (or run `quota-guard snapshot` if unable to complete full handoff).",
                "End the current turn cleanly at a safe boundary.",
            ],
        )

    if state == GuardState.STALE:
        return ExecutionPolicy(
            state=state,
            allow_new_tasks=False,
            allow_large_tasks=False,
            allow_subagents=False,
            allow_high_cost_reasoning=False,
            should_update_handoff=True,
            should_wrap_up=False,
            should_stop_turn=False,
            avoid_rerunning_valid_tests=True,
            summary="Quota data is STALE. Do not start high-cost tasks until fresh data is confirmed.",
            recommended_actions=[
                "Treat remaining quota conservatively; do not fabricate quota or assume 100%.",
                "Do NOT start new high-cost tasks or subagents while data is stale.",
                "Preserve the last valid snapshot and verify monitor health (`quota-guard doctor`).",
            ],
        )

    return ExecutionPolicy(
        state=GuardState.UNKNOWN,
        allow_new_tasks=False,
        allow_large_tasks=False,
        allow_subagents=False,
        allow_high_cost_reasoning=False,
        should_update_handoff=True,
        should_wrap_up=False,
        should_stop_turn=False,
        avoid_rerunning_valid_tests=True,
        summary="Quota is UNKNOWN. Do not assume available quota or start high-cost tasks.",
        recommended_actions=[
            "Do NOT interpret query failure or unmapped model pool as 100% remaining.",
            "Do NOT start new high-cost tasks or subagents until quota status is confirmed.",
            "Run `quota-guard doctor` or check local monitor logs to diagnose the failure reason.",
        ],
    )


@dataclass
class EvaluationResult:
    """Output of feeding a QuotaSnapshot into QuotaStateMachine."""

    state: GuardState
    previous_state: GuardState | None
    snapshot: QuotaSnapshot
    policy: ExecutionPolicy
    events: list[StateTransitionEvent] = field(default_factory=list)
    quota_reset_detected: bool = False


class QuotaStateMachine:
    """Stateful evaluator that tracks transitions, quota resets, and event deduplication."""

    def __init__(
        self,
        thresholds: ThresholdConfig,
        *,
        weekly_thresholds: ThresholdConfig | None = None,
        stale_after_seconds: float = 180.0,
        current_state: GuardState | None = None,
        state_since: float | None = None,
        last_valid_snapshot: QuotaSnapshot | None = None,
        reset_epoch: int = 0,
        emitted_dedup_keys: set[str] | None = None,
        ordinary_usage_denied: bool = False,
    ) -> None:
        thresholds.validate()
        if weekly_thresholds is not None:
            weekly_thresholds.validate()
        self.thresholds = thresholds
        self.weekly_thresholds = weekly_thresholds
        self.stale_after_seconds = stale_after_seconds
        self.current_state: GuardState | None = current_state
        self.state_since: float | None = state_since
        self.last_valid_snapshot: QuotaSnapshot | None = last_valid_snapshot
        self.reset_epoch: int = reset_epoch
        self.emitted_dedup_keys: set[str] = set(emitted_dedup_keys or set())
        self.ordinary_usage_denied: bool = ordinary_usage_denied

    def _is_quota_reset(
        self,
        prev_valid: QuotaSnapshot | None,
        current: QuotaSnapshot,
    ) -> tuple[bool, str]:
        """Detect whether a rolling window reset or credit reset has restored quota."""
        if prev_valid is None:
            return False, ""
        if current.status not in (QuotaDataStatus.KNOWN, QuotaDataStatus.EXHAUSTED):
            return False, ""
        if (
            prev_valid.effective_remaining_percent is None
            or current.effective_remaining_percent is None
        ):
            return False, ""

        prev_rem = prev_valid.effective_remaining_percent
        curr_rem = current.effective_remaining_percent

        # Case 1: Same limiting pool/window has a strictly later reset timestamp AND higher remaining.
        if (
            prev_valid.limiting_pool_id == current.limiting_pool_id
            and prev_valid.limiting_window == current.limiting_window
            and prev_valid.limiting_resets_at is not None
            and current.limiting_resets_at is not None
            and current.limiting_resets_at > prev_valid.limiting_resets_at + 60
            and curr_rem > prev_rem + 5.0
        ):
            return (
                True,
                f"resets_at advanced ({prev_valid.limiting_resets_at} -> {current.limiting_resets_at}) "
                f"and remaining increased ({prev_rem:.1f}% -> {curr_rem:.1f}%)",
            )

        # Case 2: Previously limiting pool window itself rolled over (even if another window is now limiting).
        if prev_valid.limiting_pool_id and prev_valid.limiting_window:
            prev_pool = prev_valid.pools.get(prev_valid.limiting_pool_id)
            curr_pool = current.pools.get(prev_valid.limiting_pool_id)
            if prev_pool is not None and curr_pool is not None:
                prev_win = next(
                    (w for w in prev_pool.windows() if w.name == prev_valid.limiting_window),
                    None,
                )
                curr_win = next(
                    (w for w in curr_pool.windows() if w.name == prev_valid.limiting_window),
                    None,
                )
                if prev_win is not None and curr_win is not None:
                    if (
                        prev_win.resets_at is not None
                        and curr_win.resets_at is not None
                        and curr_win.resets_at > prev_win.resets_at + 60
                        and curr_win.remaining_percent > prev_win.remaining_percent + 10.0
                    ):
                        return (
                            True,
                            f"pool {prev_valid.limiting_pool_id}.{prev_valid.limiting_window} "
                            f"reset ({prev_win.remaining_percent:.1f}% -> {curr_win.remaining_percent:.1f}%)",
                        )

        # Case 3: Large recovery jump from constrained/exhausted state back into healthy territory.
        prev_th = thresholds_for_window_duration(
            prev_valid.limiting_window_duration_mins,
            self.thresholds,
            self.weekly_thresholds,
        )
        curr_th = thresholds_for_window_duration(
            current.limiting_window_duration_mins,
            self.thresholds,
            self.weekly_thresholds,
        )
        if (
            prev_rem <= prev_th.draining_max_remaining
            and curr_rem > curr_th.warning_max_remaining
        ):
            return (
                True,
                f"remaining recovered sharply from {prev_rem:.1f}% to {curr_rem:.1f}%",
            )

        # Case 4: Significant upward jump (>= 30 percentage points) even without reset timestamp.
        if curr_rem - prev_rem >= 30.0:
            return (
                True,
                f"remaining jumped upward by {curr_rem - prev_rem:.1f}% "
                f"({prev_rem:.1f}% -> {curr_rem:.1f}%)",
            )

        return False, ""

    def _make_event(
        self,
        *,
        event_type: str,
        from_state: GuardState | None,
        to_state: GuardState,
        snapshot: QuotaSnapshot,
        occurred_at: float,
        dedup_key: str,
        reason: str,
    ) -> StateTransitionEvent:
        digest = hashlib.sha256(f"{dedup_key}:{occurred_at:.6f}".encode("utf-8")).hexdigest()[:16]
        return StateTransitionEvent(
            event_id=f"evt_{digest}",
            event_type=event_type,
            from_state=from_state.value if from_state is not None else "INIT",
            to_state=to_state.value,
            occurred_at=occurred_at,
            occurred_at_iso=unix_to_iso(occurred_at) or "",
            effective_remaining_percent=snapshot.effective_remaining_percent,
            limiting_pool_id=snapshot.limiting_pool_id,
            limiting_window=snapshot.limiting_window,
            resets_at=snapshot.limiting_resets_at,
            dedup_key=dedup_key,
            reason=reason,
        )

    def evaluate(
        self,
        snapshot: QuotaSnapshot,
        *,
        now: float | None = None,
    ) -> EvaluationResult:
        """Process a snapshot, update state, detect resets, and emit deduplicated events."""
        ts = time.time() if now is None else float(now)
        new_state, checked = classify_snapshot(
            snapshot,
            self.thresholds,
            weekly_thresholds=self.weekly_thresholds,
            now=ts,
            stale_after_seconds=self.stale_after_seconds,
        )
        previous_state = self.current_state
        events: list[StateTransitionEvent] = []

        # Track explicit backend ordinary-usage denial (`ordinaryUsageAllowed: false`).
        # Recovery from denial requires an explicit `ordinaryUsageAllowed: true`; if the
        # field temporarily becomes unavailable (`None`), refuse to recover to NORMAL!
        if checked.ordinary_usage_allowed is False:
            self.ordinary_usage_denied = True
        elif checked.ordinary_usage_allowed is True:
            self.ordinary_usage_denied = False
        elif (
            self.ordinary_usage_denied
            and checked.ordinary_usage_allowed is None
            and checked.status == QuotaDataStatus.KNOWN
        ):
            checked = replace(
                checked,
                status=QuotaDataStatus.EXHAUSTED,
                effective_remaining_percent=0.0,
                effective_used_percent=100.0,
                limiting_window="ordinary_usage_disallowed",
                failure_reason="ordinary_usage_recovery_unconfirmed_field_unavailable",
            )
            new_state = GuardState.STOP

        reset_detected, reset_reason = self._is_quota_reset(self.last_valid_snapshot, checked)
        if reset_detected:
            self.reset_epoch += 1
            self.emitted_dedup_keys = {
                key
                for key in self.emitted_dedup_keys
                if not any(key.startswith(f"{prefix}:") for prefix in _CYCLE_DEDUP_EVENTS)
            }
            reset_dedup = (
                f"QUOTA_RESET:{self.reset_epoch}:{checked.limiting_pool_id}:"
                f"{checked.limiting_window}:{checked.limiting_resets_at}"
            )
            if reset_dedup not in self.emitted_dedup_keys:
                self.emitted_dedup_keys.add(reset_dedup)
                events.append(
                    self._make_event(
                        event_type="QUOTA_RESET",
                        from_state=previous_state,
                        to_state=new_state,
                        snapshot=checked,
                        occurred_at=ts,
                        dedup_key=reset_dedup,
                        reason=reset_reason,
                    )
                )

        if checked.status in (QuotaDataStatus.KNOWN, QuotaDataStatus.EXHAUSTED):
            self.last_valid_snapshot = checked

        state_changed = previous_state != new_state
        if state_changed or self.state_since is None:
            self.current_state = new_state
            self.state_since = ts

        if state_changed:
            event_type = _EVENT_TYPES_BY_STATE[new_state]
            if event_type in _CYCLE_DEDUP_EVENTS:
                dedup_key = (
                    f"{event_type}:{self.reset_epoch}:{checked.limiting_pool_id}:"
                    f"{checked.limiting_window}:{checked.limiting_resets_at}"
                )
            else:
                dedup_key = (
                    f"{event_type}:{self.reset_epoch}:"
                    f"{previous_state.value if previous_state else 'INIT'}->{new_state.value}"
                )

            should_emit = True
            if event_type == "RECOVER_NORMAL" and previous_state is None:
                should_emit = False
            elif event_type in _CYCLE_DEDUP_EVENTS and dedup_key in self.emitted_dedup_keys:
                should_emit = False

            if should_emit:
                if event_type in _CYCLE_DEDUP_EVENTS:
                    self.emitted_dedup_keys.add(dedup_key)
                reason = self._describe_transition(previous_state, new_state, checked)
                events.append(
                    self._make_event(
                        event_type=event_type,
                        from_state=previous_state,
                        to_state=new_state,
                        snapshot=checked,
                        occurred_at=ts,
                        dedup_key=dedup_key,
                        reason=reason,
                    )
                )

        if len(self.emitted_dedup_keys) > 256:
            current_epoch_marker = f":{self.reset_epoch}:"
            self.emitted_dedup_keys = {
                key for key in self.emitted_dedup_keys if current_epoch_marker in key
            }

        policy = policy_for_state(
            new_state,
            thresholds=self.thresholds,
            weekly_thresholds=self.weekly_thresholds,
        )
        return EvaluationResult(
            state=new_state,
            previous_state=previous_state,
            snapshot=checked,
            policy=policy,
            events=events,
            quota_reset_detected=reset_detected,
        )

    @staticmethod
    def _describe_transition(
        prev_state: GuardState | None,
        new_state: GuardState,
        snapshot: QuotaSnapshot,
    ) -> str:
        prev_label = prev_state.value if prev_state is not None else "INIT"
        if snapshot.effective_remaining_percent is not None:
            pool_desc = (
                f"{snapshot.limiting_pool_id}.{snapshot.limiting_window}"
                if snapshot.limiting_pool_id
                else "unknown_pool"
            )
            return (
                f"Transition {prev_label} -> {new_state.value} "
                f"(remaining={snapshot.effective_remaining_percent:.1f}%, limiting={pool_desc})"
            )
        reason = snapshot.failure_reason or "unavailable"
        return f"Transition {prev_label} -> {new_state.value} (reason={reason})"

    def to_dict(self) -> dict[str, Any]:
        return {
            "current_state": self.current_state.value if self.current_state else None,
            "state_since": self.state_since,
            "state_since_iso": unix_to_iso(self.state_since),
            "last_valid_snapshot": (
                self.last_valid_snapshot.to_dict() if self.last_valid_snapshot else None
            ),
            "reset_epoch": self.reset_epoch,
            "emitted_dedup_keys": sorted(self.emitted_dedup_keys),
            "ordinary_usage_denied": self.ordinary_usage_denied,
        }

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        thresholds: ThresholdConfig,
        *,
        weekly_thresholds: ThresholdConfig | None = None,
        stale_after_seconds: float = 180.0,
    ) -> QuotaStateMachine:
        raw_state = data.get("current_state")
        current_state = GuardState(str(raw_state)) if raw_state else None
        raw_last = data.get("last_valid_snapshot")
        last_valid = QuotaSnapshot.from_dict(raw_last) if isinstance(raw_last, dict) else None
        raw_keys = data.get("emitted_dedup_keys") or []
        return cls(
            thresholds=thresholds,
            weekly_thresholds=weekly_thresholds,
            stale_after_seconds=stale_after_seconds,
            current_state=current_state,
            state_since=float(data["state_since"]) if data.get("state_since") is not None else None,
            last_valid_snapshot=last_valid,
            reset_epoch=int(data.get("reset_epoch", 0)),
            emitted_dedup_keys={str(k) for k in raw_keys},
            ordinary_usage_denied=bool(data.get("ordinary_usage_denied", False)),
        )
