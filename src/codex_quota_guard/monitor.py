"""Phase 3: Independent local quota monitoring service with shared atomic cache.

Design properties:
- Runs independently of model inference (zero LLM calls).
- Listens for official `account/rateLimits/updated` notifications on a persistent
  `codex app-server --stdio` connection AND polls `account/rateLimits/read` at a
  configurable adaptive frequency (default 60s, accelerating to 20s during
  `WARNING`/`DRAINING`), since Windows has no cross-process shared daemon.
- Tracks per-(pool, window) freshness timestamps (`window_queried_at`) and
  `last_poll_failed_at` so metadata-only or partial-window notifications NEVER refresh
  stale quota windows, while a fresh definite exhaustion (`usedPercent=100` / reached flag)
  on any required pool takes precedence over another pool's `STALE` status (`STOP`).
- Persists monotonic account-level `ordinaryUsageAllowed` state in
  `<state_dir>/ordinary_usage_state.json` so consecutive `--live` checks and cached
  monitor reads share the newest explicit denial/recovery without older readings
  clobbering newer denials.
- Uses an exclusive OS lockfile (`ProcessFileLock`) in the shared state directory so
  multiple projects reuse one cache and never duplicate upstream quota queries.
"""

from __future__ import annotations

import copy
import json
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from .atomic_io import (
    LockAlreadyHeldError,
    ProcessFileLock,
    append_jsonl_line,
    atomic_write_json,
    read_json_with_retry,
)
from .codex_rpc import CodexAppServerClient, CodexRpcError, CodexRpcTimeoutError
from .config import GuardConfig
from .models import (
    ExecutionPolicy,
    GuardState,
    QuotaDataStatus,
    QuotaPool,
    QuotaSnapshot,
    QuotaWindow,
    StateTransitionEvent,
    unix_to_iso,
)
from .quota_query import (
    apply_prior_ordinary_usage_denial,
    build_failure_snapshot,
    extract_notification_limit_id,
    extract_notification_updated_windows,
    is_ordinary_usage_denied_snapshot,
    merge_sparse_rate_limit_update,
    parse_rate_limits_response,
)
from .state_machine import (
    EvaluationResult,
    QuotaStateMachine,
    classify_snapshot,
    policy_for_state,
)

EventHook = Callable[[StateTransitionEvent], None]
ClientFactory = Callable[[Callable[[str, dict[str, Any]], None]], Any]

LOW_QUOTA_POLL_STATES = frozenset({GuardState.WARNING, GuardState.DRAINING})


def poll_interval_for_state(config: GuardConfig, state: GuardState) -> float:
    """Return the active poll interval in seconds for the given guard state.

    Accelerates polling to `min(poll_interval_seconds, low_quota_poll_interval_seconds)`
    while in active low-quota states (`WARNING` and `DRAINING`) so rapid consumption
    transitions are detected promptly, returning to `poll_interval_seconds` otherwise.
    """
    if state in LOW_QUOTA_POLL_STATES:
        return min(config.poll_interval_seconds, config.low_quota_poll_interval_seconds)
    return config.poll_interval_seconds


@dataclass(frozen=True)
class OrdinaryUsageGateRecord:
    """Monotonically timestamped record of the newest explicit `ordinaryUsageAllowed` value."""

    ordinary_usage_allowed: bool
    observed_at: float
    source: str


def read_ordinary_usage_gate(config: GuardConfig) -> OrdinaryUsageGateRecord | None:
    """Read `<state_dir>/ordinary_usage_state.json` if present and valid."""
    path = config.ordinary_usage_state_path
    if not path.exists():
        return None
    try:
        raw = read_json_with_retry(path)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(raw, dict):
        return None
    allowed = raw.get("ordinary_usage_allowed")
    observed_at = raw.get("observed_at")
    if not isinstance(allowed, bool):
        return None
    if isinstance(observed_at, bool) or not isinstance(observed_at, (int, float)):
        return None
    return OrdinaryUsageGateRecord(
        ordinary_usage_allowed=allowed,
        observed_at=float(observed_at),
        source=str(raw.get("source", "unknown")),
    )


_GATE_LOCKS_GUARD = threading.Lock()
_GATE_THREAD_LOCKS: dict[str, threading.RLock] = {}


def _get_gate_thread_lock(state_dir: Path) -> threading.RLock:
    key = os.path.normcase(str(state_dir.resolve()))
    with _GATE_LOCKS_GUARD:
        lk = _GATE_THREAD_LOCKS.get(key)
        if lk is None:
            lk = threading.RLock()
            _GATE_THREAD_LOCKS[key] = lk
        return lk


def _reconcile_raw_payload_ordinary_usage(
    raw_payload: dict[str, Any],
    gate: OrdinaryUsageGateRecord | None,
    *,
    payload_ordinary_observed_at: float | None,
) -> dict[str, Any]:
    """Align `ordinaryUsageAllowed` inside a cached raw payload with the authoritative gate file.

    - If `gate` is newer than or equal to `payload_ordinary_observed_at` (or no
      `payload_ordinary_observed_at` was recorded), replace stale top-level / pool-level
      `ordinaryUsageAllowed` values with `gate.ordinary_usage_allowed` so:
      1. Window-only notifications NEVER revive an older `True` over a newer live `False`.
      2. A newer live `True` recovery cleanly unblocks an older cached `False` while
         preserving window balance evaluation!
    """
    if gate is None:
        return raw_payload
    if payload_ordinary_observed_at is not None and payload_ordinary_observed_at > gate.observed_at:
        return raw_payload

    patched = copy.deepcopy(raw_payload)
    patched["ordinaryUsageAllowed"] = gate.ordinary_usage_allowed
    if isinstance(patched.get("rateLimits"), dict) and "ordinaryUsageAllowed" in patched["rateLimits"]:
        patched["rateLimits"]["ordinaryUsageAllowed"] = gate.ordinary_usage_allowed
    if isinstance(patched.get("rateLimitsByLimitId"), dict):
        for bucket in patched["rateLimitsByLimitId"].values():
            if isinstance(bucket, dict) and "ordinaryUsageAllowed" in bucket:
                bucket["ordinaryUsageAllowed"] = gate.ordinary_usage_allowed
    return patched


def build_cache_missing_snapshot(
    config: GuardConfig,
    *,
    now: float | None = None,
    requested_model: str | None = None,
    missing_reason: str = "monitor_cache_missing (run `quota-guard watch` or pass `--live`)",
) -> tuple[QuotaSnapshot, GuardState]:
    """Fallback when `cache.json` does not exist yet.

    If `ordinary_usage_state.json` already recorded an explicit `ordinaryUsageAllowed=False`
    (e.g. from an earlier live query), surface `EXHAUSTED / STOP` (`should_stop_turn=True`)
    instead of downgrading to `UNKNOWN`. Otherwise return `UNKNOWN`.
    """
    ts = time.time() if now is None else float(now)
    gate = read_ordinary_usage_gate(config)
    if gate is not None and gate.ordinary_usage_allowed is False:
        snap = QuotaSnapshot(
            status=QuotaDataStatus.EXHAUSTED,
            effective_remaining_percent=0.0,
            effective_used_percent=100.0,
            limiting_pool_id="account",
            limiting_pool_name="Account Ordinary Usage Gate",
            limiting_window="ordinary_usage_disallowed",
            limiting_window_duration_mins=None,
            limiting_resets_at=None,
            limiting_resets_at_iso=None,
            pools={},
            queried_at=gate.observed_at,
            queried_at_iso=unix_to_iso(gate.observed_at) or "",
            source=f"ordinary_usage_gate({gate.source})",
            is_stale=False,
            stale_age_seconds=max(0.0, round(ts - gate.observed_at, 2)),
            failure_reason="ordinary_usage_disallowed",
            ordinary_usage_allowed=False,
        )
        return snap, GuardState.STOP

    missing = build_failure_snapshot(
        missing_reason,
        queried_at=ts,
        source="monitor_cache",
        requested_model=requested_model,
    )
    return missing, GuardState.UNKNOWN


def record_ordinary_usage_gate(
    config: GuardConfig,
    allowed: bool,
    *,
    observed_at: float,
    source: str,
) -> None:
    """Atomically & monotonically persist `ordinaryUsageAllowed` under a cross-process mutex.

    Serializes read -> timestamp comparison -> atomic write across concurrent CLI/monitor
    processes so a slower earlier observation (`t=1000, True`) can NEVER overwrite a newer
    denial (`t=1010, False`) regardless of process scheduling interleaving.
    """
    lock_path = config.state_dir / "ordinary_usage_state.lock"
    thread_lock = _get_gate_thread_lock(config.state_dir)
    if not thread_lock.acquire(timeout=5.0):
        return
    file_lock = ProcessFileLock(lock_path, write_metadata=False)
    try:
        try:
            file_lock.acquire_blocking(timeout_seconds=5.0)
        except (LockAlreadyHeldError, OSError):
            return
        try:
            existing = read_ordinary_usage_gate(config)
            if existing is not None and observed_at < existing.observed_at:
                return
            doc = {
                "schema_version": 1,
                "ordinary_usage_allowed": allowed,
                "observed_at": float(observed_at),
                "observed_at_iso": unix_to_iso(observed_at),
                "source": source,
            }
            try:
                atomic_write_json(config.ordinary_usage_state_path, doc)
            except OSError:
                pass
        finally:
            file_lock.release()
    finally:
        thread_lock.release()


def is_ordinary_usage_denied_for_account(
    config: GuardConfig,
    *,
    cached_record: CachedQuotaRecord | None = None,
) -> bool:
    """Determine whether the account currently has an unrecovered ordinary-usage denial.

    Uses `ordinary_usage_state.json` (which records the exact observation timestamp of
    explicit booleans only) as the primary authoritative source, falling back to
    `cached_record` only when no gate file exists.
    """
    gate = read_ordinary_usage_gate(config)
    if gate is not None:
        return gate.ordinary_usage_allowed is False

    if cached_record is not None:
        return cached_record.ordinary_usage_denied or is_ordinary_usage_denied_snapshot(
            cached_record.snapshot
        )
    return False


@dataclass(frozen=True)
class CachedQuotaRecord:
    """Deserialized view of `<state_dir>/cache.json` after read-time staleness check."""

    snapshot: QuotaSnapshot
    state: GuardState
    policy: ExecutionPolicy
    state_since: float | None
    updated_at: float
    monitor_pid: int | None
    monitor_mode: str
    last_error: str | None
    consecutive_failures: int
    notifications_received: int
    polls_completed: int
    ordinary_usage_denied: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot": self.snapshot.to_dict(),
            "state": self.state.value,
            "policy": self.policy.to_dict(),
            "state_since": self.state_since,
            "state_since_iso": unix_to_iso(self.state_since),
            "updated_at": self.updated_at,
            "updated_at_iso": unix_to_iso(self.updated_at),
            "monitor_pid": self.monitor_pid,
            "monitor_mode": self.monitor_mode,
            "last_error": self.last_error,
            "consecutive_failures": self.consecutive_failures,
            "notifications_received": self.notifications_received,
            "polls_completed": self.polls_completed,
            "ordinary_usage_denied": self.ordinary_usage_denied,
        }


def _target_pool_ids_for_snapshot(
    snapshot: QuotaSnapshot,
    config: GuardConfig,
) -> list[str]:
    if snapshot.model_mapping.requested_model and snapshot.model_mapping.status == "unmapped":
        return []
    if snapshot.model_mapping.mapped_limit_ids:
        return list(snapshot.model_mapping.mapped_limit_ids)
    if config.applicable_limit_ids is not None:
        return list(config.applicable_limit_ids)
    return list(snapshot.pools.keys())


def _parse_window_timestamps(raw: Any) -> dict[str, dict[str, float]]:
    out: dict[str, dict[str, float]] = {}
    if not isinstance(raw, dict):
        return out
    for pid, win_map in raw.items():
        if not isinstance(win_map, dict):
            continue
        clean_map: dict[str, float] = {}
        for wname, ts in win_map.items():
            if isinstance(ts, (int, float)) and not isinstance(ts, bool):
                clean_map[str(wname)] = float(ts)
        if clean_map:
            out[str(pid)] = clean_map
    return out


def _window_timestamp(
    pid: str,
    window_name: str,
    window_queried_at: dict[str, dict[str, float]],
    pool_queried_at: dict[str, float],
    fallback_queried_at: float,
) -> float:
    p_wins = window_queried_at.get(pid)
    if p_wins and window_name in p_wins:
        return p_wins[window_name]
    if pid in pool_queried_at:
        return pool_queried_at[pid]
    return fallback_queried_at


def _find_fresh_exhaustion(
    parsed: QuotaSnapshot,
    target_pool_ids: list[str],
    *,
    window_queried_at: dict[str, dict[str, float]],
    pool_queried_at: dict[str, float],
    fallback_queried_at: float,
    last_poll_failed_at: float | None,
    now: float,
    stale_after_seconds: float,
) -> tuple[float, QuotaPool, QuotaWindow | None, str] | None:
    """Return `(fresh_ts, pool, window, limiting_name)` if any required pool has a FRESH exhaustion.

    Ensures a newly observed definite exhaustion (e.g. Pool B primary=100% used at t=1201)
    is NEVER masked down to STALE (`should_stop_turn=False`) just because Pool A is stale.
    """
    candidates: list[tuple[float, QuotaPool, QuotaWindow | None, str]] = []

    def _is_fresh(ts: float) -> bool:
        if now - ts > stale_after_seconds:
            return False
        if last_poll_failed_at is not None and ts < last_poll_failed_at:
            return False
        return True

    for pid in target_pool_ids:
        pool = parsed.pools.get(pid)
        if pool is None:
            continue
        for win in pool.windows():
            if win.remaining_percent <= 0.0:
                ts = _window_timestamp(
                    pid, win.name, window_queried_at, pool_queried_at, fallback_queried_at
                )
                if _is_fresh(ts):
                    candidates.append((ts, pool, win, win.name))
        if (
            pool.rate_limit_reached_type is not None
            or pool.spend_control_reached is True
            or pool.ordinary_usage_allowed is False
        ):
            flag_ts = _window_timestamp(
                pid, "limit_reached_flag", window_queried_at, pool_queried_at, fallback_queried_at
            )
            if _is_fresh(flag_ts):
                lname = (
                    "ordinary_usage_disallowed"
                    if pool.ordinary_usage_allowed is False
                    else (pool.limiting_window or "limit_reached_flag")
                )
                candidates.append((flag_ts, pool, None, lname))

    if not candidates:
        return None
    # Prefer the freshest exhaustion reading (deterministic tie-break by pool ID).
    candidates.sort(key=lambda item: (-item[0], item[1].limit_id))
    return candidates[0]


def _effective_queried_at_for_snapshot(
    parsed: QuotaSnapshot,
    target_pool_ids: list[str],
    *,
    window_queried_at: dict[str, dict[str, float]],
    pool_queried_at: dict[str, float],
    fallback_queried_at: float,
) -> float:
    """Compute conservative freshness timestamp = min across ALL participating windows of required pools."""
    if not target_pool_ids:
        return fallback_queried_at
    timestamps: list[float] = []
    for pid in target_pool_ids:
        pool = parsed.pools.get(pid)
        if pool is None:
            timestamps.append(pool_queried_at.get(pid, fallback_queried_at))
            continue
        wins = pool.windows()
        if wins:
            for win in wins:
                timestamps.append(
                    _window_timestamp(
                        pid, win.name, window_queried_at, pool_queried_at, fallback_queried_at
                    )
                )
        else:
            timestamps.append(pool_queried_at.get(pid, fallback_queried_at))
    return min(timestamps) if timestamps else fallback_queried_at


def _apply_window_freshness_and_exhaustion(
    parsed: QuotaSnapshot,
    target_pool_ids: list[str],
    *,
    window_queried_at: dict[str, dict[str, float]],
    pool_queried_at: dict[str, float],
    fallback_queried_at: float,
    last_poll_failed_at: float | None,
    poll_failure_reason: str | None,
    legacy_cache_degraded: bool,
    ordinary_denied: bool,
    ordinary_gate_ts: float | None,
    now: float,
    stale_after_seconds: float,
) -> QuotaSnapshot:
    """Apply active ordinary-usage denial, fresh exhaustion precedence, and window-level staleness."""
    # 1. Explicit active ordinary-usage denial always keeps STOP/EXHAUSTED.
    if parsed.ordinary_usage_allowed is False:
        return parsed
    if ordinary_denied and parsed.ordinary_usage_allowed is None:
        denied_snap = apply_prior_ordinary_usage_denial(parsed, prior_denied=True)
        if denied_snap.status == QuotaDataStatus.EXHAUSTED:
            ts = ordinary_gate_ts if ordinary_gate_ts is not None else now
            return replace(
                denied_snap,
                queried_at=ts,
                queried_at_iso=unix_to_iso(ts) or denied_snap.queried_at_iso,
                is_stale=False,
                stale_age_seconds=max(0.0, round(now - ts, 2)),
            )

    # 2. Fresh definite exhaustion on ANY required pool/window takes precedence over
    #    other pools' staleness so `STOP` (`should_stop_turn=True`) is never masked!
    fresh_ex = _find_fresh_exhaustion(
        parsed,
        target_pool_ids,
        window_queried_at=window_queried_at,
        pool_queried_at=pool_queried_at,
        fallback_queried_at=fallback_queried_at,
        last_poll_failed_at=last_poll_failed_at,
        now=now,
        stale_after_seconds=stale_after_seconds,
    )
    if fresh_ex is not None:
        fresh_ts, ex_pool, ex_win, ex_win_name = fresh_ex
        return replace(
            parsed,
            status=QuotaDataStatus.EXHAUSTED,
            effective_remaining_percent=0.0,
            effective_used_percent=100.0,
            limiting_pool_id=ex_pool.limit_id,
            limiting_pool_name=ex_pool.limit_name,
            limiting_window=ex_win_name,
            limiting_window_duration_mins=(
                ex_win.window_duration_mins if ex_win is not None else None
            ),
            limiting_resets_at=ex_win.resets_at if ex_win is not None else None,
            limiting_resets_at_iso=ex_win.resets_at_iso if ex_win is not None else None,
            queried_at=fresh_ts,
            queried_at_iso=unix_to_iso(fresh_ts) or parsed.queried_at_iso,
            is_stale=False,
            stale_age_seconds=max(0.0, round(now - fresh_ts, 2)),
        )

    # 3. Conservative window-level freshness across all participating windows of required pools.
    eff_queried_at = _effective_queried_at_for_snapshot(
        parsed,
        target_pool_ids,
        window_queried_at=window_queried_at,
        pool_queried_at=pool_queried_at,
        fallback_queried_at=fallback_queried_at,
    )
    snapshot = replace(
        parsed,
        queried_at=eff_queried_at,
        queried_at_iso=unix_to_iso(eff_queried_at) or parsed.queried_at_iso,
    )

    poll_failure_unhealed = (
        (last_poll_failed_at is not None and eff_queried_at < last_poll_failed_at)
        or (last_poll_failed_at is None and legacy_cache_degraded)
    )
    if poll_failure_unhealed and snapshot.status != QuotaDataStatus.UNKNOWN:
        age = max(0.0, round(now - eff_queried_at, 2))
        return replace(
            snapshot,
            status=QuotaDataStatus.STALE,
            is_stale=True,
            stale_age_seconds=age,
            failure_reason=poll_failure_reason or snapshot.failure_reason,
        )

    return snapshot


def read_cached_quota(
    config: GuardConfig,
    *,
    now: float | None = None,
    requested_model: str | None = None,
) -> CachedQuotaRecord | None:
    """Read and evaluate the shared monitor cache using the caller's own pool/model config."""
    if not config.cache_path.exists():
        return None
    try:
        raw = read_json_with_retry(config.cache_path)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(raw, dict) or not isinstance(raw.get("snapshot"), dict):
        return None

    try:
        stored_snapshot = QuotaSnapshot.from_dict(raw["snapshot"])
    except (KeyError, TypeError, ValueError):
        return None

    current_time = time.time() if now is None else float(now)
    last_error = raw.get("last_error")
    consecutive_failures = int(raw.get("consecutive_failures", 0))
    last_poll_failed_at = (
        float(raw["last_poll_failed_at"])
        if raw.get("last_poll_failed_at") is not None
        else None
    )
    last_poll_error = raw.get("last_poll_error") or last_error

    sm_raw = raw.get("state_machine") if isinstance(raw.get("state_machine"), dict) else {}
    cache_ordinary_denied = bool(
        sm_raw.get("ordinary_usage_denied", False)
        or is_ordinary_usage_denied_snapshot(stored_snapshot)
    )

    # Reconcile persisted account-level ordinary-usage gate using its OWN explicit
    # observation timestamp (NEVER window notification timestamps!).
    gate = read_ordinary_usage_gate(config)
    cache_ordinary_observed_at = (
        float(raw["ordinary_usage_observed_at"])
        if raw.get("ordinary_usage_observed_at") is not None
        else None
    )
    ordinary_denied = cache_ordinary_denied
    ordinary_gate_ts: float | None = cache_ordinary_observed_at
    if gate is not None:
        ordinary_denied = gate.ordinary_usage_allowed is False
        ordinary_gate_ts = gate.observed_at

    raw_payload = raw.get("last_raw_payload")
    fallback_queried_at = (
        float(raw["last_full_poll_at"])
        if raw.get("last_full_poll_at") is not None
        else (
            float(raw["last_raw_queried_at"])
            if raw.get("last_raw_queried_at") is not None
            else stored_snapshot.queried_at
        )
    )
    pool_queried_at_raw = raw.get("pool_queried_at")
    pool_queried_at: dict[str, float] = {}
    if isinstance(pool_queried_at_raw, dict):
        for k, v in pool_queried_at_raw.items():
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                pool_queried_at[str(k)] = float(v)
    window_queried_at = _parse_window_timestamps(raw.get("window_queried_at"))

    legacy_cache_degraded = (
        stored_snapshot.is_stale
        or stored_snapshot.status == QuotaDataStatus.STALE
        or consecutive_failures > 0
        or bool(last_error)
    )

    if isinstance(raw_payload, dict):
        reconciled_payload = _reconcile_raw_payload_ordinary_usage(
            raw_payload,
            gate,
            payload_ordinary_observed_at=cache_ordinary_observed_at,
        )
        parsed = parse_rate_limits_response(
            reconciled_payload,
            queried_at=fallback_queried_at,
            source=f"monitor_cache({stored_snapshot.source})",
            requested_model=requested_model,
            model_pool_map=config.model_pool_map,
            applicable_limit_ids=config.applicable_limit_ids,
        )
        target_ids = _target_pool_ids_for_snapshot(parsed, config)
        snapshot = _apply_window_freshness_and_exhaustion(
            parsed,
            target_ids,
            window_queried_at=window_queried_at,
            pool_queried_at=pool_queried_at,
            fallback_queried_at=fallback_queried_at,
            last_poll_failed_at=last_poll_failed_at,
            poll_failure_reason=str(last_poll_error) if last_poll_error else stored_snapshot.failure_reason,
            legacy_cache_degraded=legacy_cache_degraded,
            ordinary_denied=ordinary_denied,
            ordinary_gate_ts=ordinary_gate_ts,
            now=current_time,
            stale_after_seconds=config.stale_after_seconds,
        )
    else:
        if requested_model or config.applicable_limit_ids is not None:
            reason = "model_pool_unmapped" if requested_model else "cache_missing_raw_payload"
            snapshot = build_failure_snapshot(
                reason,
                queried_at=stored_snapshot.queried_at,
                source="monitor_cache",
                requested_model=requested_model,
            )
        else:
            snapshot = stored_snapshot

    state, checked_snapshot = classify_snapshot(
        snapshot,
        config.thresholds,
        weekly_thresholds=config.weekly_thresholds,
        now=current_time,
        stale_after_seconds=config.stale_after_seconds,
    )
    policy = policy_for_state(
        state,
        thresholds=config.thresholds,
        weekly_thresholds=config.weekly_thresholds,
    )

    return CachedQuotaRecord(
        snapshot=checked_snapshot,
        state=state,
        policy=policy,
        state_since=float(raw["state_since"]) if raw.get("state_since") is not None else None,
        updated_at=float(raw.get("updated_at", checked_snapshot.queried_at)),
        monitor_pid=int(raw["monitor_pid"]) if raw.get("monitor_pid") is not None else None,
        monitor_mode=str(raw.get("monitor_mode", "unknown")),
        last_error=str(last_error) if last_error is not None else None,
        consecutive_failures=consecutive_failures,
        notifications_received=int(raw.get("notifications_received", 0)),
        polls_completed=int(raw.get("polls_completed", 0)),
        ordinary_usage_denied=ordinary_denied,
    )


def read_recent_events(config: GuardConfig, *, limit: int = 20) -> list[StateTransitionEvent]:
    """Read the most recent deduplicated events from `<state_dir>/events.jsonl`."""
    if not config.events_path.exists():
        return []
    events: list[StateTransitionEvent] = []
    try:
        lines = config.events_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return []
    for line in lines[-max(1, limit) :]:
        line = line.strip()
        if not line:
            continue
        try:
            data = json.loads(line)
            if isinstance(data, dict):
                events.append(StateTransitionEvent.from_dict(data))
        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            continue
    return events


class QuotaMonitor:
    """Single-instance local quota monitor service sharing cache across projects."""

    def __init__(
        self,
        config: GuardConfig,
        *,
        client_factory: ClientFactory | None = None,
        on_event: EventHook | None = None,
        clock_fn: Callable[[], float] = time.time,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.config = config
        self._client_factory = client_factory or self._default_client_factory
        self._on_event = on_event
        self._clock = clock_fn
        self._sleep = sleep_fn
        self._lock = ProcessFileLock(config.lock_path)
        self._state_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._client: Any | None = None
        self._state_machine = QuotaStateMachine(
            config.thresholds,
            weekly_thresholds=config.weekly_thresholds,
            stale_after_seconds=config.stale_after_seconds,
        )
        self._last_raw_payload: dict[str, Any] | None = None
        self._last_raw_queried_at: float | None = None
        self._last_full_poll_at: float | None = None
        self._pool_queried_at: dict[str, float] = {}
        self._window_queried_at: dict[str, dict[str, float]] = {}
        self._ordinary_usage_observed_at: float | None = None
        self._last_poll_failed_at: float | None = None
        self._last_poll_error: str | None = None
        self._last_error: str | None = None
        self._consecutive_failures = 0
        self._notifications_received = 0
        self._polls_completed = 0
        self._monitor_mode = "notification+poll"
        self._started_at: float | None = None
        self._current_poll_interval_seconds: float = self.config.poll_interval_seconds

    @property
    def current_poll_interval_seconds(self) -> float:
        """Return the active adaptive poll interval in seconds."""
        with self._state_lock:
            return self._current_poll_interval_seconds

    def _default_client_factory(
        self,
        on_notification: Callable[[str, dict[str, Any]], None],
    ) -> CodexAppServerClient:
        return CodexAppServerClient(
            codex_executable=self.config.codex_executable,
            timeout_seconds=self.config.rpc_timeout_seconds,
            on_notification=on_notification,
        )

    def _restore_from_cache(self) -> None:
        """Recover previous state machine epoch, dedup keys, and per-window timestamps."""
        if not self.config.cache_path.exists():
            return
        try:
            raw = read_json_with_retry(self.config.cache_path)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return
        if not isinstance(raw, dict):
            return
        sm_raw = raw.get("state_machine")
        if isinstance(sm_raw, dict):
            try:
                self._state_machine = QuotaStateMachine.from_dict(
                    sm_raw,
                    self.config.thresholds,
                    weekly_thresholds=self.config.weekly_thresholds,
                    stale_after_seconds=self.config.stale_after_seconds,
                )
                if self._state_machine.current_state is not None:
                    self._current_poll_interval_seconds = poll_interval_for_state(
                        self.config,
                        self._state_machine.current_state,
                    )
            except (KeyError, TypeError, ValueError):
                pass
        raw_payload = raw.get("last_raw_payload")
        if isinstance(raw_payload, dict):
            self._last_raw_payload = raw_payload
        for attr, key in (
            ("_last_raw_queried_at", "last_raw_queried_at"),
            ("_last_full_poll_at", "last_full_poll_at"),
            ("_last_poll_failed_at", "last_poll_failed_at"),
            ("_ordinary_usage_observed_at", "ordinary_usage_observed_at"),
        ):
            if raw.get(key) is not None:
                try:
                    setattr(self, attr, float(raw[key]))
                except (TypeError, ValueError):
                    pass
        if isinstance(raw.get("pool_queried_at"), dict):
            self._pool_queried_at = {
                str(k): float(v)
                for k, v in raw["pool_queried_at"].items()
                if isinstance(v, (int, float)) and not isinstance(v, bool)
            }
        self._window_queried_at = _parse_window_timestamps(raw.get("window_queried_at"))
        if raw.get("last_poll_error") is not None:
            self._last_poll_error = str(raw["last_poll_error"])

    def _ensure_client(self) -> Any:
        if self._client is not None:
            is_running = getattr(self._client, "is_running", True)
            if is_running:
                return self._client
            self._close_client()
        client = self._client_factory(self._handle_notification)
        start_fn = getattr(client, "start", None)
        if callable(start_fn):
            start_fn()
        self._client = client
        return client

    def _close_client(self) -> None:
        client = self._client
        self._client = None
        if client is None:
            return
        close_fn = getattr(client, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception:
                pass

    def _handle_notification(self, method: str, params: dict[str, Any]) -> None:
        """Process official `account/rateLimits/updated` notifications if pushed.

        Only refreshes timestamps for quota windows that ACTUALLY carried usage readings
        in the notification. Metadata-only updates never refresh stale balances.
        """
        if method != "account/rateLimits/updated":
            return
        with self._state_lock:
            now = self._clock()
            self._notifications_received += 1
            updated_id = extract_notification_limit_id(self._last_raw_payload, params)
            updated_windows = extract_notification_updated_windows(params)

            merged = merge_sparse_rate_limit_update(self._last_raw_payload, params)

            # Persist explicit ordinaryUsageAllowed ONLY when carried by this notification;
            # otherwise reconcile merged payload against the authoritative gate file so a
            # window-only notification NEVER revives an older `True` over a newer live `False`!
            notif_ordinary = params.get("ordinaryUsageAllowed")
            if notif_ordinary is None and isinstance(params.get("rateLimits"), dict):
                notif_ordinary = params["rateLimits"].get("ordinaryUsageAllowed")
            if isinstance(notif_ordinary, bool):
                self._ordinary_usage_observed_at = now
                record_ordinary_usage_gate(
                    self.config,
                    notif_ordinary,
                    observed_at=now,
                    source="codex_app_server_notification",
                )

            gate = read_ordinary_usage_gate(self.config)
            merged = _reconcile_raw_payload_ordinary_usage(
                merged,
                gate,
                payload_ordinary_observed_at=self._ordinary_usage_observed_at,
            )
            if gate is not None and (
                self._ordinary_usage_observed_at is None
                or gate.observed_at >= self._ordinary_usage_observed_at
            ):
                self._ordinary_usage_observed_at = gate.observed_at
            self._last_raw_payload = merged

            if updated_id and updated_windows:
                win_map = self._window_queried_at.setdefault(updated_id, {})
                for wname in updated_windows:
                    win_map[wname] = now

            parsed = parse_rate_limits_response(
                merged,
                queried_at=now,
                source="codex_app_server_notification",
                model_pool_map=self.config.model_pool_map,
                applicable_limit_ids=self.config.applicable_limit_ids,
            )

            # Update pool-level summary timestamp ONLY to the min of that pool's windows
            if updated_id and updated_id in parsed.pools and updated_windows:
                pool_obj = parsed.pools[updated_id]
                fallback_ts = (
                    self._last_full_poll_at if self._last_full_poll_at is not None else now
                )
                wins = pool_obj.windows()
                if wins:
                    self._pool_queried_at[updated_id] = min(
                        _window_timestamp(
                            updated_id,
                            w.name,
                            self._window_queried_at,
                            self._pool_queried_at,
                            fallback_ts,
                        )
                        for w in wins
                    )
                else:
                    self._pool_queried_at[updated_id] = now

            ordinary_denied = (
                (gate.ordinary_usage_allowed is False)
                if gate is not None
                else self._state_machine.ordinary_usage_denied
            )
            fallback_ts = self._last_full_poll_at if self._last_full_poll_at is not None else now
            target_ids = _target_pool_ids_for_snapshot(parsed, self.config)
            snapshot = _apply_window_freshness_and_exhaustion(
                parsed,
                target_ids,
                window_queried_at=self._window_queried_at,
                pool_queried_at=self._pool_queried_at,
                fallback_queried_at=fallback_ts,
                last_poll_failed_at=self._last_poll_failed_at,
                poll_failure_reason=self._last_poll_error or self._last_error,
                legacy_cache_degraded=False,
                ordinary_denied=ordinary_denied,
                ordinary_gate_ts=gate.observed_at if gate else None,
                now=now,
                stale_after_seconds=self.config.stale_after_seconds,
            )
            self._last_raw_queried_at = snapshot.queried_at
            if not snapshot.is_stale and snapshot.status != QuotaDataStatus.STALE:
                self._last_error = None
                self._consecutive_failures = 0

            evaluation = self._state_machine.evaluate(snapshot, now=now)
            self._persist_evaluation(evaluation, now=now)
            self._dispatch_events(evaluation.events)

    def poll_once(self) -> EvaluationResult:
        """Perform one bounded-retry read-only poll cycle and persist results atomically."""
        attempts = self.config.retry.max_retries + 1
        last_error = "unknown_error"
        raw_payload: dict[str, Any] | None = None

        for attempt in range(attempts):
            try:
                client = self._ensure_client()
                raw_payload = client.read_rate_limits(
                    timeout_seconds=self.config.rpc_timeout_seconds
                )
                break
            except CodexRpcTimeoutError as exc:
                last_error = f"query_timeout: {exc}"
                self._close_client()
            except CodexRpcError as exc:
                last_error = f"rpc_error: {exc}"
                self._close_client()
            except Exception as exc:  # noqa: BLE001
                last_error = f"unexpected_monitor_error: {exc}"
                self._close_client()

            if attempt < attempts - 1 and not self._stop_event.is_set():
                self._sleep(self.config.retry.delay_for_attempt(attempt))

        with self._state_lock:
            now = self._clock()
            self._polls_completed += 1
            if raw_payload is not None:
                self._last_raw_payload = raw_payload
                self._last_raw_queried_at = now
                self._last_full_poll_at = now
                self._last_poll_failed_at = None
                self._last_poll_error = None
                self._last_error = None
                self._consecutive_failures = 0
                snapshot = parse_rate_limits_response(
                    raw_payload,
                    queried_at=now,
                    source="codex_app_server_read",
                    model_pool_map=self.config.model_pool_map,
                    applicable_limit_ids=self.config.applicable_limit_ids,
                )
                for pid, pool in snapshot.pools.items():
                    self._pool_queried_at[pid] = now
                    win_map = self._window_queried_at.setdefault(pid, {})
                    for win in pool.windows():
                        win_map[win.name] = now
                    if (
                        pool.rate_limit_reached_type is not None
                        or pool.spend_control_reached is True
                        or pool.ordinary_usage_allowed is False
                    ):
                        win_map["limit_reached_flag"] = now
                    else:
                        win_map.pop("limit_reached_flag", None)

                if snapshot.ordinary_usage_allowed is not None:
                    self._ordinary_usage_observed_at = now
                    record_ordinary_usage_gate(
                        self.config,
                        snapshot.ordinary_usage_allowed,
                        observed_at=now,
                        source="codex_app_server_read",
                    )
                else:
                    gate = read_ordinary_usage_gate(self.config)
                    if gate is not None and gate.ordinary_usage_allowed is False:
                        self._ordinary_usage_observed_at = gate.observed_at
                        self._state_machine.ordinary_usage_denied = True
                        snapshot = apply_prior_ordinary_usage_denial(snapshot, prior_denied=True)
            else:
                self._last_error = last_error
                self._last_poll_error = last_error
                self._last_poll_failed_at = now
                self._consecutive_failures += 1
                snapshot = build_failure_snapshot(
                    last_error,
                    queried_at=now,
                    source="codex_app_server_read",
                    previous_snapshot=self._state_machine.last_valid_snapshot,
                )

            evaluation = self._state_machine.evaluate(snapshot, now=now)
            self._persist_evaluation(evaluation, now=now)
            self._dispatch_events(evaluation.events)
            return evaluation

    def _persist_evaluation(self, evaluation: EvaluationResult, *, now: float) -> None:
        active_interval = poll_interval_for_state(self.config, evaluation.state)
        self._current_poll_interval_seconds = active_interval

        cache_doc: dict[str, Any] = {
            "schema_version": 1,
            "updated_at": now,
            "updated_at_iso": unix_to_iso(now),
            "monitor_pid": os.getpid(),
            "monitor_mode": self._monitor_mode,
            "active_poll_interval_seconds": active_interval,
            "state": evaluation.state.value,
            "state_since": self._state_machine.state_since,
            "state_since_iso": unix_to_iso(self._state_machine.state_since),
            "snapshot": evaluation.snapshot.to_dict(),
            "policy": evaluation.policy.to_dict(),
            "state_machine": self._state_machine.to_dict(),
            "last_raw_payload": self._last_raw_payload,
            "last_raw_queried_at": self._last_raw_queried_at,
            "last_full_poll_at": self._last_full_poll_at,
            "pool_queried_at": dict(self._pool_queried_at),
            "window_queried_at": {k: dict(v) for k, v in self._window_queried_at.items()},
            "ordinary_usage_observed_at": self._ordinary_usage_observed_at,
            "last_poll_failed_at": self._last_poll_failed_at,
            "last_poll_error": self._last_poll_error,
            "last_error": self._last_error,
            "consecutive_failures": self._consecutive_failures,
            "notifications_received": self._notifications_received,
            "polls_completed": self._polls_completed,
        }
        atomic_write_json(self.config.cache_path, cache_doc)

        status_doc: dict[str, Any] = {
            "pid": os.getpid(),
            "running": not self._stop_event.is_set(),
            "mode": self._monitor_mode,
            "started_at": self._started_at or now,
            "started_at_iso": unix_to_iso(self._started_at or now),
            "last_heartbeat": now,
            "last_heartbeat_iso": unix_to_iso(now),
            "poll_interval_seconds": self.config.poll_interval_seconds,
            "low_quota_poll_interval_seconds": self.config.low_quota_poll_interval_seconds,
            "active_poll_interval_seconds": active_interval,
            "state": evaluation.state.value,
            "effective_remaining_percent": evaluation.snapshot.effective_remaining_percent,
            "status": evaluation.snapshot.status.value,
            "polls_completed": self._polls_completed,
            "notifications_received": self._notifications_received,
            "consecutive_failures": self._consecutive_failures,
            "last_error": self._last_error,
        }
        atomic_write_json(self.config.monitor_status_path, status_doc)

        for event in evaluation.events:
            append_jsonl_line(self.config.events_path, event.to_dict())

    def _dispatch_events(self, events: list[StateTransitionEvent]) -> None:
        if self._on_event is None:
            return
        for event in events:
            try:
                self._on_event(event)
            except Exception:
                pass

    def run_once(self) -> EvaluationResult:
        """Acquire exclusive lock, run one poll cycle, update cache, and release cleanly."""
        self._monitor_mode = "oneshot"
        self._started_at = self._clock()
        self._lock.acquire({"mode": self._monitor_mode})
        try:
            self._restore_from_cache()
            return self.poll_once()
        finally:
            self._close_client()
            self._write_stopped_status()
            self._lock.release()

    def run_forever(self, *, max_cycles: int | None = None) -> int:
        """Run the monitoring loop until stopped or `max_cycles` polls complete."""
        self._monitor_mode = "notification+poll"
        self._stop_event.clear()
        self._started_at = self._clock()
        self._lock.acquire(
            {
                "mode": self._monitor_mode,
                "poll_interval_seconds": self.config.poll_interval_seconds,
                "low_quota_poll_interval_seconds": self.config.low_quota_poll_interval_seconds,
            }
        )
        cycles = 0
        try:
            self._restore_from_cache()
            while not self._stop_event.is_set():
                self.poll_once()
                cycles += 1
                if max_cycles is not None and cycles >= max_cycles:
                    break
                self._wait_for_next_poll()
            return cycles
        finally:
            self._close_client()
            self._write_stopped_status()
            self._lock.release()

    def _wait_for_next_poll(self) -> float:
        waited = 0.0
        while not self._stop_event.is_set():
            with self._state_lock:
                target_interval = self._current_poll_interval_seconds
            remaining = target_interval - waited
            if remaining <= 0:
                break
            step = min(0.5, remaining)
            self._stop_event.wait(timeout=step)
            waited += step
        return waited

    def _write_stopped_status(self) -> None:
        now = self._clock()
        if not self.config.monitor_status_path.exists():
            return
        try:
            existing = read_json_with_retry(self.config.monitor_status_path)
            if isinstance(existing, dict):
                existing["running"] = False
                existing["stopped_at"] = now
                existing["stopped_at_iso"] = unix_to_iso(now)
                atomic_write_json(self.config.monitor_status_path, existing)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            pass

    def stop(self) -> None:
        """Request graceful monitor termination."""
        self._stop_event.set()


def is_monitor_running(config: GuardConfig) -> tuple[bool, dict[str, Any]]:
    """Return `(is_running, holder_metadata)` by probing the OS monitor lock."""
    lock = ProcessFileLock(config.lock_path)
    running = lock.is_locked_by_other()
    meta = lock.read_holder_metadata()
    if config.monitor_status_path.exists():
        try:
            status = read_json_with_retry(config.monitor_status_path)
            if isinstance(status, dict):
                meta = {**status, **meta}
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            pass
    return running, meta


__all__ = [
    "CachedQuotaRecord",
    "LOW_QUOTA_POLL_STATES",
    "LockAlreadyHeldError",
    "OrdinaryUsageGateRecord",
    "QuotaMonitor",
    "build_cache_missing_snapshot",
    "is_monitor_running",
    "is_ordinary_usage_denied_for_account",
    "poll_interval_for_state",
    "read_cached_quota",
    "read_ordinary_usage_gate",
    "read_recent_events",
    "record_ordinary_usage_gate",
]
