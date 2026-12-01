"""Typed data models for Codex Quota Guard."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any

# Windows strictly longer than 24 hours (1440 mins), such as 7-day weekly windows (10080 mins),
# are classified against `weekly_thresholds` rather than short-window `thresholds`.
LONG_WINDOW_THRESHOLD_MINS = 1440


def unix_to_iso(ts: float | int | None) -> str | None:
    """Convert a Unix timestamp (seconds) to an ISO-8601 UTC string."""
    if ts is None:
        return None
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).isoformat().replace("+00:00", "Z")


class QuotaDataStatus(str, Enum):
    """Confidence and freshness classification for quota readings."""

    KNOWN = "KNOWN"
    UNKNOWN = "UNKNOWN"
    STALE = "STALE"
    EXHAUSTED = "EXHAUSTED"


class GuardState(str, Enum):
    """Operational state derived by the quota state machine."""

    NORMAL = "NORMAL"
    WARNING = "WARNING"
    DRAINING = "DRAINING"
    STOP = "STOP"
    UNKNOWN = "UNKNOWN"
    STALE = "STALE"


class HandoffCompleteness(str, Enum):
    """Semantic completeness of a project's .handoff/ directory."""

    COMPLETE = "complete"
    PARTIAL = "partial"
    SNAPSHOT_ONLY = "snapshot_only"


@dataclass(frozen=True)
class QuotaWindow:
    """A single rate-limit window (e.g. primary 5h, secondary 7d, or individual limit)."""

    name: str
    used_percent: float
    remaining_percent: float
    window_duration_mins: int | None = None
    resets_at: int | None = None
    resets_at_iso: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> QuotaWindow:
        resets_at = data.get("resets_at")
        return cls(
            name=str(data["name"]),
            used_percent=float(data["used_percent"]),
            remaining_percent=float(data["remaining_percent"]),
            window_duration_mins=(
                int(data["window_duration_mins"])
                if data.get("window_duration_mins") is not None
                else None
            ),
            resets_at=int(resets_at) if resets_at is not None else None,
            resets_at_iso=data.get("resets_at_iso") or unix_to_iso(resets_at),
        )


@dataclass(frozen=True)
class QuotaPool:
    """A metered rate-limit pool keyed by official limitId."""

    limit_id: str
    limit_name: str | None = None
    plan_type: str | None = None
    primary: QuotaWindow | None = None
    secondary: QuotaWindow | None = None
    individual_limit: QuotaWindow | None = None
    effective_remaining_percent: float | None = None
    limiting_window: str | None = None
    rate_limit_reached_type: str | None = None
    spend_control_reached: bool | None = None
    ordinary_usage_allowed: bool | None = None
    has_credits: bool | None = None
    unlimited_credits: bool | None = None

    def windows(self) -> list[QuotaWindow]:
        result: list[QuotaWindow] = []
        if self.primary is not None:
            result.append(self.primary)
        if self.secondary is not None:
            result.append(self.secondary)
        if self.individual_limit is not None:
            result.append(self.individual_limit)
        return result

    def to_dict(self) -> dict[str, Any]:
        return {
            "limit_id": self.limit_id,
            "limit_name": self.limit_name,
            "plan_type": self.plan_type,
            "primary": self.primary.to_dict() if self.primary else None,
            "secondary": self.secondary.to_dict() if self.secondary else None,
            "individual_limit": (
                self.individual_limit.to_dict() if self.individual_limit else None
            ),
            "effective_remaining_percent": self.effective_remaining_percent,
            "limiting_window": self.limiting_window,
            "rate_limit_reached_type": self.rate_limit_reached_type,
            "spend_control_reached": self.spend_control_reached,
            "ordinary_usage_allowed": self.ordinary_usage_allowed,
            "has_credits": self.has_credits,
            "unlimited_credits": self.unlimited_credits,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> QuotaPool:
        return cls(
            limit_id=str(data["limit_id"]),
            limit_name=data.get("limit_name"),
            plan_type=data.get("plan_type"),
            primary=QuotaWindow.from_dict(data["primary"]) if data.get("primary") else None,
            secondary=QuotaWindow.from_dict(data["secondary"]) if data.get("secondary") else None,
            individual_limit=(
                QuotaWindow.from_dict(data["individual_limit"])
                if data.get("individual_limit")
                else None
            ),
            effective_remaining_percent=(
                float(data["effective_remaining_percent"])
                if data.get("effective_remaining_percent") is not None
                else None
            ),
            limiting_window=data.get("limiting_window"),
            rate_limit_reached_type=data.get("rate_limit_reached_type"),
            spend_control_reached=data.get("spend_control_reached"),
            ordinary_usage_allowed=data.get("ordinary_usage_allowed"),
            has_credits=data.get("has_credits"),
            unlimited_credits=data.get("unlimited_credits"),
        )


@dataclass(frozen=True)
class ModelPoolMapping:
    """Explicit relationship between a requested model and quota pools."""

    requested_model: str | None = None
    status: str = "not_requested"
    mapped_limit_ids: list[str] = field(default_factory=list)
    note: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "requested_model": self.requested_model,
            "status": self.status,
            "mapped_limit_ids": list(self.mapped_limit_ids),
            "note": self.note,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ModelPoolMapping:
        return cls(
            requested_model=data.get("requested_model"),
            status=str(data.get("status", "not_requested")),
            mapped_limit_ids=[str(x) for x in data.get("mapped_limit_ids", [])],
            note=data.get("note"),
        )


@dataclass(frozen=True)
class QuotaSnapshot:
    """Normalized quota reading returned by the query module and monitor cache."""

    status: QuotaDataStatus
    effective_remaining_percent: float | None
    effective_used_percent: float | None
    limiting_pool_id: str | None
    limiting_pool_name: str | None
    limiting_window: str | None
    limiting_window_duration_mins: int | None
    limiting_resets_at: int | None
    limiting_resets_at_iso: str | None
    pools: dict[str, QuotaPool]
    queried_at: float
    queried_at_iso: str
    source: str
    is_stale: bool = False
    stale_age_seconds: float | None = None
    model_mapping: ModelPoolMapping = field(default_factory=ModelPoolMapping)
    failure_reason: str | None = None
    reset_credits_available: int | None = None
    ordinary_usage_allowed: bool | None = None
    applicable_pool_ids: list[str] = field(default_factory=list)
    schema_version: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "status": self.status.value,
            "effective_remaining_percent": self.effective_remaining_percent,
            "effective_used_percent": self.effective_used_percent,
            "limiting_pool_id": self.limiting_pool_id,
            "limiting_pool_name": self.limiting_pool_name,
            "limiting_window": self.limiting_window,
            "limiting_window_duration_mins": self.limiting_window_duration_mins,
            "limiting_resets_at": self.limiting_resets_at,
            "limiting_resets_at_iso": self.limiting_resets_at_iso,
            "pools": {k: v.to_dict() for k, v in self.pools.items()},
            "applicable_pool_ids": list(self.applicable_pool_ids),
            "queried_at": self.queried_at,
            "queried_at_iso": self.queried_at_iso,
            "source": self.source,
            "is_stale": self.is_stale,
            "stale_age_seconds": self.stale_age_seconds,
            "model_mapping": self.model_mapping.to_dict(),
            "failure_reason": self.failure_reason,
            "reset_credits_available": self.reset_credits_available,
            "ordinary_usage_allowed": self.ordinary_usage_allowed,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> QuotaSnapshot:
        pools_raw = data.get("pools") or {}
        pools = {str(k): QuotaPool.from_dict(v) for k, v in pools_raw.items()}
        applicable_raw = data.get("applicable_pool_ids")
        applicable_pool_ids = (
            [str(x) for x in applicable_raw]
            if isinstance(applicable_raw, list)
            else []
        )
        queried_at = float(data["queried_at"])
        limiting_resets_at = data.get("limiting_resets_at")
        return cls(
            schema_version=int(data.get("schema_version", 1)),
            status=QuotaDataStatus(str(data["status"])),
            effective_remaining_percent=(
                float(data["effective_remaining_percent"])
                if data.get("effective_remaining_percent") is not None
                else None
            ),
            effective_used_percent=(
                float(data["effective_used_percent"])
                if data.get("effective_used_percent") is not None
                else None
            ),
            limiting_pool_id=data.get("limiting_pool_id"),
            limiting_pool_name=data.get("limiting_pool_name"),
            limiting_window=data.get("limiting_window"),
            limiting_window_duration_mins=(
                int(data["limiting_window_duration_mins"])
                if data.get("limiting_window_duration_mins") is not None
                else None
            ),
            limiting_resets_at=(
                int(limiting_resets_at) if limiting_resets_at is not None else None
            ),
            limiting_resets_at_iso=(
                data.get("limiting_resets_at_iso") or unix_to_iso(limiting_resets_at)
            ),
            pools=pools,
            applicable_pool_ids=applicable_pool_ids,
            queried_at=queried_at,
            queried_at_iso=str(data.get("queried_at_iso") or unix_to_iso(queried_at)),
            source=str(data.get("source", "unknown")),
            is_stale=bool(data.get("is_stale", False)),
            stale_age_seconds=(
                float(data["stale_age_seconds"])
                if data.get("stale_age_seconds") is not None
                else None
            ),
            model_mapping=ModelPoolMapping.from_dict(data.get("model_mapping") or {}),
            failure_reason=data.get("failure_reason"),
            reset_credits_available=(
                int(data["reset_credits_available"])
                if data.get("reset_credits_available") is not None
                else None
            ),
            ordinary_usage_allowed=(
                data["ordinary_usage_allowed"]
                if isinstance(data.get("ordinary_usage_allowed"), bool)
                else None
            ),
        )


@dataclass(frozen=True)
class ExecutionPolicy:
    """Actionable strategy derived from a GuardState."""

    state: GuardState
    allow_new_tasks: bool
    allow_large_tasks: bool
    allow_subagents: bool
    allow_high_cost_reasoning: bool
    should_update_handoff: bool
    should_wrap_up: bool
    should_stop_turn: bool
    avoid_rerunning_valid_tests: bool
    summary: str
    recommended_actions: list[str]
    disclaimer: str = (
        "Quota guard policies are collaborative and best-effort; stopping before hitting "
        "the Usage Limit cannot be strictly guaranteed during long-running reasoning steps."
    )

    def to_dict(self) -> dict[str, Any]:
        return {
            "state": self.state.value,
            "allow_new_tasks": self.allow_new_tasks,
            "allow_large_tasks": self.allow_large_tasks,
            "allow_subagents": self.allow_subagents,
            "allow_high_cost_reasoning": self.allow_high_cost_reasoning,
            "should_update_handoff": self.should_update_handoff,
            "should_wrap_up": self.should_wrap_up,
            "should_stop_turn": self.should_stop_turn,
            "avoid_rerunning_valid_tests": self.avoid_rerunning_valid_tests,
            "summary": self.summary,
            "recommended_actions": list(self.recommended_actions),
            "disclaimer": self.disclaimer,
        }


@dataclass(frozen=True)
class StateTransitionEvent:
    """Deduplicated event emitted when quota state crosses a boundary or resets."""

    event_id: str
    event_type: str
    from_state: str
    to_state: str
    occurred_at: float
    occurred_at_iso: str
    effective_remaining_percent: float | None
    limiting_pool_id: str | None
    limiting_window: str | None
    resets_at: int | None
    dedup_key: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> StateTransitionEvent:
        occurred_at = float(data["occurred_at"])
        return cls(
            event_id=str(data["event_id"]),
            event_type=str(data["event_type"]),
            from_state=str(data["from_state"]),
            to_state=str(data["to_state"]),
            occurred_at=occurred_at,
            occurred_at_iso=str(data.get("occurred_at_iso") or unix_to_iso(occurred_at)),
            effective_remaining_percent=(
                float(data["effective_remaining_percent"])
                if data.get("effective_remaining_percent") is not None
                else None
            ),
            limiting_pool_id=data.get("limiting_pool_id"),
            limiting_window=data.get("limiting_window"),
            resets_at=int(data["resets_at"]) if data.get("resets_at") is not None else None,
            dedup_key=str(data["dedup_key"]),
            reason=str(data.get("reason", "")),
        )
