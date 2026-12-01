"""Phase 1: Unified quota query, normalization, multi-pool aggregation, and staleness logic.

Core invariants:
1. Never interpret query failures, missing fields, missing required pools, or unknown
   quota as 100% remaining or NORMAL.
2. Never guess which quota pool a model belongs to via substring or heuristic matching.
3. Explicit backend denial (`ordinaryUsageAllowed: false`, `rateLimitReachedType`, or
   `spendControlReached: true`) forces `EXHAUSTED` (STOP) even when windows show balance.
4. When multiple confirmed applicable pools/windows exist, the effective remaining quota
   is the minimum remaining percentage among them; if any required pool is missing or
   unreadable and no confirmed pool is already exhausted, return `UNKNOWN`.
5. Read-only by default; never consumes reset credits or triggers model inference.
"""

from __future__ import annotations

import copy
import time
from dataclasses import replace
from typing import Any, Protocol

from .codex_rpc import CodexAppServerClient, CodexRpcError, CodexRpcTimeoutError
from .config import GuardConfig
from .models import (
    ModelPoolMapping,
    QuotaDataStatus,
    QuotaPool,
    QuotaSnapshot,
    QuotaWindow,
    unix_to_iso,
)


class RateLimitTransport(Protocol):
    """Abstract read-only transport returning raw `account/rateLimits/read` payloads."""

    def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]: ...


def _to_float_percent(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        val = float(value)
        if val != val:  # NaN check
            return None
        return max(0.0, min(100.0, val))
    return None


def _to_optional_int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value)
    return None


def _to_optional_bool(value: Any) -> bool | None:
    return value if isinstance(value, bool) else None


def _parse_rate_limit_window(name: str, raw: Any) -> QuotaWindow | None:
    if not isinstance(raw, dict):
        return None
    used = _to_float_percent(raw.get("usedPercent"))
    if used is None:
        return None
    remaining = round(max(0.0, min(100.0, 100.0 - used)), 2)
    resets_at = _to_optional_int(raw.get("resetsAt"))
    return QuotaWindow(
        name=name,
        used_percent=round(used, 2),
        remaining_percent=remaining,
        window_duration_mins=_to_optional_int(raw.get("windowDurationMins")),
        resets_at=resets_at,
        resets_at_iso=unix_to_iso(resets_at),
    )


def _parse_individual_limit_window(raw: Any) -> QuotaWindow | None:
    if not isinstance(raw, dict):
        return None
    remaining = _to_float_percent(raw.get("remainingPercent"))
    if remaining is None:
        return None
    used = round(max(0.0, min(100.0, 100.0 - remaining)), 2)
    resets_at = _to_optional_int(raw.get("resetsAt"))
    return QuotaWindow(
        name="individual_limit",
        used_percent=used,
        remaining_percent=round(remaining, 2),
        window_duration_mins=None,
        resets_at=resets_at,
        resets_at_iso=unix_to_iso(resets_at),
    )


def _parse_pool(fallback_id: str, raw: Any) -> QuotaPool | None:
    if not isinstance(raw, dict):
        return None

    limit_id_val = raw.get("limitId")
    limit_id = (
        str(limit_id_val).strip()
        if isinstance(limit_id_val, str) and limit_id_val.strip()
        else fallback_id
    )
    limit_name = str(raw["limitName"]) if isinstance(raw.get("limitName"), str) else None
    plan_type = str(raw["planType"]) if isinstance(raw.get("planType"), str) else None

    primary = _parse_rate_limit_window("primary", raw.get("primary"))
    secondary = _parse_rate_limit_window("secondary", raw.get("secondary"))
    individual = _parse_individual_limit_window(raw.get("individualLimit"))

    reached_type = (
        str(raw["rateLimitReachedType"])
        if isinstance(raw.get("rateLimitReachedType"), str) and raw.get("rateLimitReachedType")
        else None
    )
    spend_control_reached = _to_optional_bool(raw.get("spendControlReached"))
    ordinary_usage_allowed = _to_optional_bool(raw.get("ordinaryUsageAllowed"))

    credits_raw = raw.get("credits")
    has_credits = (
        credits_raw["hasCredits"]
        if isinstance(credits_raw, dict) and isinstance(credits_raw.get("hasCredits"), bool)
        else None
    )
    unlimited_credits = (
        credits_raw["unlimited"]
        if isinstance(credits_raw, dict) and isinstance(credits_raw.get("unlimited"), bool)
        else None
    )

    windows = [w for w in (primary, secondary, individual) if w is not None]
    limiting_window: str | None = None
    effective_remaining: float | None = None
    if windows:
        # Pick lowest remaining percent; break ties by shortest window duration.
        min_win = min(
            windows,
            key=lambda w: (
                w.remaining_percent,
                w.window_duration_mins if w.window_duration_mins is not None else 10**9,
            ),
        )
        effective_remaining = min_win.remaining_percent
        limiting_window = min_win.name

    if (
        reached_type is not None
        or spend_control_reached is True
        or ordinary_usage_allowed is False
    ):
        effective_remaining = 0.0
        if ordinary_usage_allowed is False:
            limiting_window = "ordinary_usage_disallowed"
        elif limiting_window is None:
            limiting_window = "limit_reached_flag"

    return QuotaPool(
        limit_id=limit_id,
        limit_name=limit_name,
        plan_type=plan_type,
        primary=primary,
        secondary=secondary,
        individual_limit=individual,
        effective_remaining_percent=effective_remaining,
        limiting_window=limiting_window,
        rate_limit_reached_type=reached_type,
        spend_control_reached=spend_control_reached,
        ordinary_usage_allowed=ordinary_usage_allowed,
        has_credits=has_credits,
        unlimited_credits=unlimited_credits,
    )


def _is_pool_exhausted(pool: QuotaPool) -> bool:
    return (
        (pool.effective_remaining_percent is not None and pool.effective_remaining_percent <= 0.0)
        or pool.rate_limit_reached_type is not None
        or pool.spend_control_reached is True
        or pool.ordinary_usage_allowed is False
    )


def merge_sparse_rate_limit_update(
    base_payload: dict[str, Any] | None,
    notification_params: dict[str, Any],
) -> dict[str, Any]:
    """Merge a sparse `account/rateLimits/updated` notification into the last read payload.

    Follows the official Codex schema contract:
    - Nullable account metadata unavailable in a rolling update does NOT clear
      previously observed non-null values (including `secondary`, `rateLimitReachedType`,
      `spendControlReached`, and `ordinaryUsageAllowed`).
    - When `base_payload` is a legacy single-bucket response (`rateLimitsByLimitId` is
      null/absent), initializes the multi-bucket map from top-level `rateLimits` first so
      weekly windows and exhaustion flags are never dropped.
    """
    merged: dict[str, Any] = copy.deepcopy(base_payload) if isinstance(base_payload, dict) else {}

    # Preserve or update top-level ordinaryUsageAllowed without clobbering with null.
    top_ordinary = notification_params.get("ordinaryUsageAllowed")
    if isinstance(top_ordinary, bool):
        merged["ordinaryUsageAllowed"] = top_ordinary

    incoming = notification_params.get("rateLimits")
    if not isinstance(incoming, dict):
        return merged

    def _merge_snapshot(existing: dict[str, Any], update: dict[str, Any]) -> dict[str, Any]:
        out = copy.deepcopy(existing)
        for key, value in update.items():
            if value is None:
                # Sparse update: do not clobber previously observed metadata with null.
                continue
            if isinstance(value, dict) and isinstance(out.get(key), dict):
                nested = copy.deepcopy(out[key])
                for nk, nv in value.items():
                    if nv is not None:
                        nested[nk] = nv
                out[key] = nested
            else:
                out[key] = copy.deepcopy(value)
        return out

    existing_top = merged.get("rateLimits")
    existing_top_id = (
        existing_top.get("limitId")
        if isinstance(existing_top, dict) and isinstance(existing_top.get("limitId"), str)
        and existing_top.get("limitId", "").strip()
        else None
    )

    limit_id_raw = incoming.get("limitId")
    limit_id = (
        limit_id_raw.strip()
        if isinstance(limit_id_raw, str) and limit_id_raw.strip()
        else (existing_top_id or "default")
    )

    # Seed `rateLimitsByLimitId` from legacy top-level `rateLimits` when absent/empty
    # so existing weekly windows and exhaustion flags are preserved!
    by_id = merged.get("rateLimitsByLimitId")
    if not isinstance(by_id, dict) or not by_id:
        by_id = {}
        if isinstance(existing_top, dict):
            seed_id = existing_top_id or limit_id
            by_id[seed_id] = copy.deepcopy(existing_top)
        merged["rateLimitsByLimitId"] = by_id

    if isinstance(existing_top, dict):
        if existing_top_id is None or existing_top_id == limit_id:
            merged["rateLimits"] = _merge_snapshot(existing_top, incoming)
    else:
        merged["rateLimits"] = copy.deepcopy(incoming)

    existing_bucket = by_id.get(limit_id) if isinstance(by_id.get(limit_id), dict) else {}
    by_id[limit_id] = _merge_snapshot(existing_bucket, incoming)
    return merged


def _resolve_model_mapping(
    payload: dict[str, Any],
    requested_model: str | None,
    model_pool_map: dict[str, list[str]] | None,
) -> ModelPoolMapping:
    if not requested_model:
        return ModelPoolMapping(
            requested_model=None,
            status="not_requested",
            mapped_limit_ids=[],
            note="Account-level evaluation across confirmed quota pools.",
        )

    # 1. Future-proof support for an explicit protocol-provided mapping if OpenAI adds one.
    protocol_map = payload.get("modelLimitIdMap")
    if isinstance(protocol_map, dict) and requested_model in protocol_map:
        raw_ids = protocol_map[requested_model]
        ids = (
            [raw_ids]
            if isinstance(raw_ids, str)
            else list(raw_ids)
            if isinstance(raw_ids, list)
            else []
        )
        clean_ids = [str(x) for x in ids if isinstance(x, str) and x.strip()]
        if clean_ids:
            return ModelPoolMapping(
                requested_model=requested_model,
                status="explicit_protocol",
                mapped_limit_ids=clean_ids,
                note="Mapped via explicit official protocol metadata.",
            )

    # 2. Explicit user-configured mapping (exact key match only; NEVER substring guessing).
    if model_pool_map and requested_model in model_pool_map:
        clean_ids = [str(x) for x in model_pool_map[requested_model] if str(x).strip()]
        if clean_ids:
            return ModelPoolMapping(
                requested_model=requested_model,
                status="explicit_config",
                mapped_limit_ids=clean_ids,
                note="Mapped via explicit local config model_pool_map.",
            )

    # 3. Refuse to guess model -> pool via string matching.
    return ModelPoolMapping(
        requested_model=requested_model,
        status="unmapped",
        mapped_limit_ids=[],
        note=(
            f"No official protocol metadata or explicit config mapping confirms which quota pool "
            f"applies to model {requested_model!r}. Refusing to guess by model name."
        ),
    )


def parse_rate_limits_response(
    payload: dict[str, Any],
    *,
    queried_at: float | None = None,
    source: str = "codex_app_server_read",
    requested_model: str | None = None,
    model_pool_map: dict[str, list[str]] | None = None,
    applicable_limit_ids: list[str] | None = None,
) -> QuotaSnapshot:
    """Normalize a raw `account/rateLimits/read` payload into a `QuotaSnapshot`."""
    ts = time.time() if queried_at is None else float(queried_at)
    ts_iso = unix_to_iso(ts) or ""

    if not isinstance(payload, dict):
        return build_failure_snapshot(
            "invalid_payload_type",
            queried_at=ts,
            source=source,
            requested_model=requested_model,
        )

    # Extract account-level ordinaryUsageAllowed (0.171+ schema) if present.
    account_ordinary_allowed = _to_optional_bool(payload.get("ordinaryUsageAllowed"))
    if account_ordinary_allowed is None and isinstance(payload.get("rateLimits"), dict):
        account_ordinary_allowed = _to_optional_bool(
            payload["rateLimits"].get("ordinaryUsageAllowed")
        )

    pools: dict[str, QuotaPool] = {}
    by_id = payload.get("rateLimitsByLimitId")
    if isinstance(by_id, dict) and by_id:
        for key, raw_pool in by_id.items():
            parsed = _parse_pool(str(key), raw_pool)
            if parsed is not None:
                pools[parsed.limit_id] = parsed
    elif isinstance(payload.get("rateLimits"), dict):
        raw_single = payload["rateLimits"]
        fallback = str(raw_single.get("limitId") or "default")
        parsed = _parse_pool(fallback, raw_single)
        if parsed is not None:
            pools[parsed.limit_id] = parsed

    reset_credits_available: int | None = None
    reset_credits_raw = payload.get("rateLimitResetCredits")
    if isinstance(reset_credits_raw, dict):
        reset_credits_available = _to_optional_int(reset_credits_raw.get("availableCount"))

    model_mapping = _resolve_model_mapping(payload, requested_model, model_pool_map)

    # Explicit account-level backend denial of ordinary usage ALWAYS forces EXHAUSTED (STOP),
    # even when individual windows show remaining capacity or a model is unmapped.
    if account_ordinary_allowed is False:
        return QuotaSnapshot(
            status=QuotaDataStatus.EXHAUSTED,
            effective_remaining_percent=0.0,
            effective_used_percent=100.0,
            limiting_pool_id="account",
            limiting_pool_name="Account Ordinary Usage Gate",
            limiting_window="ordinary_usage_disallowed",
            limiting_window_duration_mins=None,
            limiting_resets_at=None,
            limiting_resets_at_iso=None,
            pools=pools,
            queried_at=ts,
            queried_at_iso=ts_iso,
            source=source,
            is_stale=False,
            stale_age_seconds=0.0,
            model_mapping=model_mapping,
            failure_reason="ordinary_usage_disallowed",
            reset_credits_available=reset_credits_available,
            ordinary_usage_allowed=False,
        )

    if requested_model and model_mapping.status == "unmapped":
        return QuotaSnapshot(
            status=QuotaDataStatus.UNKNOWN,
            effective_remaining_percent=None,
            effective_used_percent=None,
            limiting_pool_id=None,
            limiting_pool_name=None,
            limiting_window=None,
            limiting_window_duration_mins=None,
            limiting_resets_at=None,
            limiting_resets_at_iso=None,
            pools=pools,
            queried_at=ts,
            queried_at_iso=ts_iso,
            source=source,
            is_stale=False,
            stale_age_seconds=0.0,
            model_mapping=model_mapping,
            failure_reason="model_pool_unmapped",
            reset_credits_available=reset_credits_available,
            ordinary_usage_allowed=account_ordinary_allowed,
        )

    # Determine which pools are required for this query.
    target_pool_ids: list[str]
    if model_mapping.mapped_limit_ids:
        target_pool_ids = list(model_mapping.mapped_limit_ids)
    elif applicable_limit_ids is not None:
        target_pool_ids = list(applicable_limit_ids)
    else:
        target_pool_ids = list(pools.keys())

    missing_required_ids = [pid for pid in target_pool_ids if pid not in pools]
    selected_pools = [pools[pid] for pid in target_pool_ids if pid in pools]
    unreadable_required_ids = [
        pool.limit_id for pool in selected_pools if pool.effective_remaining_percent is None
    ]
    evaluable_pools = [
        pool for pool in selected_pools if pool.effective_remaining_percent is not None
    ]
    exhausted_pools = [pool for pool in evaluable_pools if _is_pool_exhausted(pool)]

    # Conservative rule 1: If ANY confirmed applicable pool is already exhausted,
    # preserve definite EXHAUSTED (STOP) even if another required pool is missing/unreadable.
    if exhausted_pools:
        limiting_pool = min(exhausted_pools, key=lambda p: p.limit_id)
        limiting_win_obj: QuotaWindow | None = None
        for win in limiting_pool.windows():
            if win.name == limiting_pool.limiting_window:
                limiting_win_obj = win
                break
        extra_notes: list[str] = []
        if limiting_pool.ordinary_usage_allowed is False:
            extra_notes.append("ordinary_usage_disallowed")
        if missing_required_ids:
            extra_notes.append(f"missing={','.join(missing_required_ids)}")
        if unreadable_required_ids:
            extra_notes.append(f"unreadable={','.join(unreadable_required_ids)}")
        return QuotaSnapshot(
            status=QuotaDataStatus.EXHAUSTED,
            effective_remaining_percent=0.0,
            effective_used_percent=100.0,
            limiting_pool_id=limiting_pool.limit_id,
            limiting_pool_name=limiting_pool.limit_name,
            limiting_window=limiting_pool.limiting_window,
            limiting_window_duration_mins=(
                limiting_win_obj.window_duration_mins if limiting_win_obj else None
            ),
            limiting_resets_at=limiting_win_obj.resets_at if limiting_win_obj else None,
            limiting_resets_at_iso=limiting_win_obj.resets_at_iso if limiting_win_obj else None,
            pools=pools,
            applicable_pool_ids=list(target_pool_ids),
            queried_at=ts,
            queried_at_iso=ts_iso,
            source=source,
            is_stale=False,
            stale_age_seconds=0.0,
            model_mapping=model_mapping,
            failure_reason=";".join(extra_notes) if extra_notes else None,
            reset_credits_available=reset_credits_available,
            ordinary_usage_allowed=(
                False
                if limiting_pool.ordinary_usage_allowed is False
                else account_ordinary_allowed
            ),
        )

    # Conservative rule 2: If no selected pools exist at all, return UNKNOWN.
    if not selected_pools:
        reason = (
            f"mapped_pool_missing:{','.join(missing_required_ids)}"
            if missing_required_ids
            else "no_quota_pools_returned"
        )
        return QuotaSnapshot(
            status=QuotaDataStatus.UNKNOWN,
            effective_remaining_percent=None,
            effective_used_percent=None,
            limiting_pool_id=None,
            limiting_pool_name=None,
            limiting_window=None,
            limiting_window_duration_mins=None,
            limiting_resets_at=None,
            limiting_resets_at_iso=None,
            pools=pools,
            queried_at=ts,
            queried_at_iso=ts_iso,
            source=source,
            is_stale=False,
            stale_age_seconds=0.0,
            model_mapping=model_mapping,
            failure_reason=reason,
            reset_credits_available=reset_credits_available,
            ordinary_usage_allowed=account_ordinary_allowed,
        )

    # Conservative rule 3: If ANY required pool is missing or has no readable quota window
    # (and no known pool is already exhausted), we CANNOT confirm a safe balance -> UNKNOWN!
    if missing_required_ids or unreadable_required_ids:
        parts: list[str] = []
        if missing_required_ids:
            parts.append(f"missing={','.join(missing_required_ids)}")
        if unreadable_required_ids:
            parts.append(f"unreadable={','.join(unreadable_required_ids)}")
        reason = (
            "missing_quota_window_fields"
            if not evaluable_pools and not missing_required_ids
            else f"incomplete_required_pools:{';'.join(parts)}"
        )
        return QuotaSnapshot(
            status=QuotaDataStatus.UNKNOWN,
            effective_remaining_percent=None,
            effective_used_percent=None,
            limiting_pool_id=None,
            limiting_pool_name=None,
            limiting_window=None,
            limiting_window_duration_mins=None,
            limiting_resets_at=None,
            limiting_resets_at_iso=None,
            pools=pools,
            queried_at=ts,
            queried_at_iso=ts_iso,
            source=source,
            is_stale=False,
            stale_age_seconds=0.0,
            model_mapping=model_mapping,
            failure_reason=reason,
            reset_credits_available=reset_credits_available,
            ordinary_usage_allowed=account_ordinary_allowed,
        )

    # All required pools are present and readable -> take minimum remaining percent.
    limiting_pool = min(
        evaluable_pools,
        key=lambda p: (
            p.effective_remaining_percent if p.effective_remaining_percent is not None else 101.0,
            p.limit_id,
        ),
    )
    assert limiting_pool.effective_remaining_percent is not None
    effective_remaining = round(limiting_pool.effective_remaining_percent, 2)
    effective_used = round(max(0.0, min(100.0, 100.0 - effective_remaining)), 2)

    limiting_win_obj = None
    for win in limiting_pool.windows():
        if win.name == limiting_pool.limiting_window:
            limiting_win_obj = win
            break

    return QuotaSnapshot(
        status=QuotaDataStatus.KNOWN,
        effective_remaining_percent=effective_remaining,
        effective_used_percent=effective_used,
        limiting_pool_id=limiting_pool.limit_id,
        limiting_pool_name=limiting_pool.limit_name,
        limiting_window=limiting_pool.limiting_window,
        limiting_window_duration_mins=(
            limiting_win_obj.window_duration_mins if limiting_win_obj else None
        ),
        limiting_resets_at=limiting_win_obj.resets_at if limiting_win_obj else None,
        limiting_resets_at_iso=limiting_win_obj.resets_at_iso if limiting_win_obj else None,
        pools=pools,
        applicable_pool_ids=list(target_pool_ids),
        queried_at=ts,
        queried_at_iso=ts_iso,
        source=source,
        is_stale=False,
        stale_age_seconds=0.0,
        model_mapping=model_mapping,
        failure_reason=None,
        reset_credits_available=reset_credits_available,
        ordinary_usage_allowed=account_ordinary_allowed,
    )


def build_failure_snapshot(
    reason: str,
    *,
    queried_at: float | None = None,
    source: str = "codex_app_server_read",
    requested_model: str | None = None,
    previous_snapshot: QuotaSnapshot | None = None,
) -> QuotaSnapshot:
    """Build an explicit UNKNOWN or STALE snapshot on query failure.

    Never fabricates 100% remaining quota. If `previous_snapshot` had a confirmed
    reading (`KNOWN`, `EXHAUSTED`, or `STALE` with pools), preserves the last known
    reading as `STALE` with `failure_reason` attached so operators see both the last
    confirmed state and the current failure.
    """
    now = time.time() if queried_at is None else float(queried_at)
    if (
        previous_snapshot is not None
        and previous_snapshot.status
        in (QuotaDataStatus.KNOWN, QuotaDataStatus.EXHAUSTED, QuotaDataStatus.STALE)
        and previous_snapshot.effective_remaining_percent is not None
    ):
        age = max(0.0, round(now - previous_snapshot.queried_at, 2))
        return replace(
            previous_snapshot,
            status=QuotaDataStatus.STALE,
            is_stale=True,
            stale_age_seconds=age,
            failure_reason=reason,
        )

    return QuotaSnapshot(
        status=QuotaDataStatus.UNKNOWN,
        effective_remaining_percent=None,
        effective_used_percent=None,
        limiting_pool_id=None,
        limiting_pool_name=None,
        limiting_window=None,
        limiting_window_duration_mins=None,
        limiting_resets_at=None,
        limiting_resets_at_iso=None,
        pools={},
        queried_at=now,
        queried_at_iso=unix_to_iso(now) or "",
        source=source,
        is_stale=False,
        stale_age_seconds=None,
        model_mapping=ModelPoolMapping(
            requested_model=requested_model,
            status="unmapped" if requested_model else "not_requested",
        ),
        failure_reason=reason,
        reset_credits_available=None,
        ordinary_usage_allowed=None,
    )


UNCONFIRMED_ORDINARY_RECOVERY_REASON = "ordinary_usage_recovery_unconfirmed_field_unavailable"


def is_ordinary_usage_denied_snapshot(snapshot: QuotaSnapshot | None) -> bool:
    """Return True if the snapshot reflects an active/unrecovered ordinary-usage denial."""
    if snapshot is None:
        return False
    if snapshot.ordinary_usage_allowed is False:
        return True
    return snapshot.failure_reason == UNCONFIRMED_ORDINARY_RECOVERY_REASON


def apply_prior_ordinary_usage_denial(
    snapshot: QuotaSnapshot,
    *,
    prior_denied: bool,
) -> QuotaSnapshot:
    """Enforce conservative denial continuity across both cached and live queries.

    If the account previously had `ordinaryUsageAllowed=false` and a subsequent
    response returns `ordinaryUsageAllowed=None` (field unavailable), do NOT infer
    recovery from remaining window percentages; require explicit `True` to recover.
    """
    if not prior_denied:
        return snapshot
    if snapshot.ordinary_usage_allowed is True:
        return snapshot
    if snapshot.ordinary_usage_allowed is False:
        return snapshot
    if snapshot.status == QuotaDataStatus.KNOWN:
        return replace(
            snapshot,
            status=QuotaDataStatus.EXHAUSTED,
            effective_remaining_percent=0.0,
            effective_used_percent=100.0,
            limiting_pool_id=snapshot.limiting_pool_id or "account",
            limiting_window="ordinary_usage_disallowed",
            failure_reason=UNCONFIRMED_ORDINARY_RECOVERY_REASON,
        )
    return snapshot


def extract_notification_limit_id(
    base_payload: dict[str, Any] | None,
    notification_params: dict[str, Any],
) -> str | None:
    """Identify which pool `limitId` a sparse `account/rateLimits/updated` notification updates."""
    incoming = notification_params.get("rateLimits")
    if not isinstance(incoming, dict):
        return None
    raw_id = incoming.get("limitId")
    if isinstance(raw_id, str) and raw_id.strip():
        return raw_id.strip()
    if isinstance(base_payload, dict):
        existing_top = base_payload.get("rateLimits")
        if isinstance(existing_top, dict) and isinstance(existing_top.get("limitId"), str):
            existing_id = existing_top["limitId"].strip()
            if existing_id:
                return existing_id
    return "default"


def extract_notification_updated_windows(notification_params: dict[str, Any]) -> set[str]:
    """Return the set of quota window names that received actual usage values in a notification.

    Metadata-only notifications (e.g. only `limitName` with null `primary`/`secondary`)
    return an empty set so they NEVER refresh stale quota timestamps.
    """
    updated: set[str] = set()
    incoming = notification_params.get("rateLimits")
    if not isinstance(incoming, dict):
        return updated

    if _parse_rate_limit_window("primary", incoming.get("primary")) is not None:
        updated.add("primary")
    if _parse_rate_limit_window("secondary", incoming.get("secondary")) is not None:
        updated.add("secondary")
    if _parse_individual_limit_window(incoming.get("individualLimit")) is not None:
        updated.add("individual_limit")

    reached_type = incoming.get("rateLimitReachedType")
    if (
        (isinstance(reached_type, str) and bool(reached_type.strip()))
        or incoming.get("spendControlReached") is True
        or incoming.get("ordinaryUsageAllowed") is False
    ):
        updated.add("limit_reached_flag")
    return updated


def apply_staleness(
    snapshot: QuotaSnapshot,
    *,
    now: float | None = None,
    stale_after_seconds: float = 180.0,
) -> QuotaSnapshot:
    """Evaluate snapshot freshness against `stale_after_seconds`."""
    current = time.time() if now is None else float(now)
    age = max(0.0, round(current - snapshot.queried_at, 2))

    if snapshot.status == QuotaDataStatus.UNKNOWN:
        return replace(snapshot, stale_age_seconds=age)

    if snapshot.is_stale or age > stale_after_seconds:
        return replace(
            snapshot,
            status=QuotaDataStatus.STALE,
            is_stale=True,
            stale_age_seconds=age,
        )

    return replace(snapshot, is_stale=False, stale_age_seconds=age)


class QuotaQueryService:
    """High-level read-only quota query service with bounded retry and backoff."""

    def __init__(
        self,
        config: GuardConfig,
        *,
        transport: RateLimitTransport | None = None,
        sleep_fn: Any = time.sleep,
        clock_fn: Any = time.time,
    ) -> None:
        self._config = config
        self._transport = transport
        self._sleep = sleep_fn
        self._clock = clock_fn

    def query_once(
        self,
        *,
        requested_model: str | None = None,
        previous_snapshot: QuotaSnapshot | None = None,
        prior_ordinary_usage_denied: bool | None = None,
    ) -> QuotaSnapshot:
        """Query official quota with bounded retry/backoff; never raises on transient failure.

        If `prior_ordinary_usage_denied` is explicitly passed (`True` or `False`), that
        authoritative value is used (so a newer confirmed `True` recovery is never undone
        by an older denied `previous_snapshot`). When omitted (`None`), falls back to
        checking `previous_snapshot`.
        """
        was_denied = (
            prior_ordinary_usage_denied
            if prior_ordinary_usage_denied is not None
            else is_ordinary_usage_denied_snapshot(previous_snapshot)
        )
        last_error = "unknown_error"
        attempts = self._config.retry.max_retries + 1

        for attempt in range(attempts):
            try:
                raw_payload = self._fetch_raw_payload()
                parsed = parse_rate_limits_response(
                    raw_payload,
                    queried_at=self._clock(),
                    source="codex_app_server_read",
                    requested_model=requested_model,
                    model_pool_map=self._config.model_pool_map,
                    applicable_limit_ids=self._config.applicable_limit_ids,
                )
                return apply_prior_ordinary_usage_denial(parsed, prior_denied=was_denied)
            except CodexRpcTimeoutError as exc:
                last_error = f"query_timeout: {exc}"
            except CodexRpcError as exc:
                last_error = f"rpc_error: {exc}"
            except Exception as exc:  # noqa: BLE001
                last_error = f"unexpected_query_error: {exc}"

            if attempt < attempts - 1:
                self._sleep(self._config.retry.delay_for_attempt(attempt))

        return build_failure_snapshot(
            last_error,
            queried_at=self._clock(),
            source="codex_app_server_read",
            requested_model=requested_model,
            previous_snapshot=previous_snapshot,
        )

    def _fetch_raw_payload(self) -> dict[str, Any]:
        if self._transport is not None:
            return self._transport.read_rate_limits(
                timeout_seconds=self._config.rpc_timeout_seconds
            )
        with CodexAppServerClient(
            codex_executable=self._config.codex_executable,
            timeout_seconds=self._config.rpc_timeout_seconds,
        ) as client:
            return client.read_rate_limits(timeout_seconds=self._config.rpc_timeout_seconds)
