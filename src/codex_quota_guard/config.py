"""Configuration loading and validation for Codex Quota Guard.

Security & trust boundaries:
- Configuration files must NEVER contain credentials, API keys, or OAuth tokens.
- Auto-discovered project config (`./quota-guard.json`) is treated as UNTRUSTED for
  execution settings: it may only supply data-plane settings (`thresholds`,
  `applicable_limit_ids`, `model_pool_map`, polling/staleness/retry values) and
  CANNOT set or override `codex_executable`, `state_dir`, or `enable_active_control`.
- Only explicit trusted sources (CLI flags, environment variables, explicit `--config` /
  `CODEX_QUOTA_GUARD_CONFIG`, or user config `<default_state_dir>/config.json`) may
  configure the upstream executable path or state directory.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ENV_CONFIG_PATH = "CODEX_QUOTA_GUARD_CONFIG"
ENV_STATE_DIR = "CODEX_QUOTA_GUARD_STATE_DIR"
ENV_CODEX_BIN = "CODEX_QUOTA_GUARD_CODEX_BIN"

FORBIDDEN_CONFIG_KEY_SUBSTRINGS = (
    "api_key",
    "apikey",
    "secret",
    "token",
    "password",
    "cookie",
    "credential",
)

# Keys that an auto-discovered project `./quota-guard.json` is NEVER allowed to control.
TRUSTED_ONLY_CONFIG_KEYS = frozenset(
    {
        "codex_executable",
        "state_dir",
        "enable_active_control",
    }
)


class ConfigError(ValueError):
    """Raised when configuration is invalid or unsafe."""


@dataclass(frozen=True)
class ThresholdConfig:
    """Remaining-percentage thresholds for the quota state machine.

    Boundaries:
    - NORMAL:   remaining > warning_max_remaining (default > 20%)
    - WARNING:  draining_max_remaining < remaining <= warning_max_remaining (10% < r <= 20%)
    - DRAINING: stop_max_remaining < remaining <= draining_max_remaining (5% < r <= 10%)
    - STOP:     remaining <= stop_max_remaining (r <= 5%)
    """

    warning_max_remaining: float = 20.0
    draining_max_remaining: float = 10.0
    stop_max_remaining: float = 5.0

    def validate(self) -> None:
        if not (
            0.0 <= self.stop_max_remaining
            < self.draining_max_remaining
            < self.warning_max_remaining
            < 100.0
        ):
            raise ConfigError(
                "Thresholds must satisfy 0 <= stop < draining < warning < 100; "
                f"got stop={self.stop_max_remaining}, draining={self.draining_max_remaining}, "
                f"warning={self.warning_max_remaining}."
            )


@dataclass(frozen=True)
class RetryConfig:
    """Bounded retry and exponential backoff configuration for transient failures."""

    max_retries: int = 3
    initial_backoff_seconds: float = 2.0
    max_backoff_seconds: float = 30.0
    backoff_multiplier: float = 2.0

    def validate(self) -> None:
        if self.max_retries < 0:
            raise ConfigError("retry.max_retries must be >= 0")
        if self.initial_backoff_seconds <= 0:
            raise ConfigError("retry.initial_backoff_seconds must be > 0")
        if self.max_backoff_seconds < self.initial_backoff_seconds:
            raise ConfigError("retry.max_backoff_seconds must be >= initial_backoff_seconds")
        if self.backoff_multiplier < 1.0:
            raise ConfigError("retry.backoff_multiplier must be >= 1.0")

    def delay_for_attempt(self, attempt_index: int) -> float:
        """Compute backoff delay for a 0-based retry attempt."""
        delay = self.initial_backoff_seconds * (self.backoff_multiplier ** max(0, attempt_index))
        return min(self.max_backoff_seconds, delay)


def default_state_dir() -> Path:
    """Return the default shared state directory for monitor cache and lock files."""
    env_override = os.environ.get(ENV_STATE_DIR)
    if env_override:
        return Path(env_override).expanduser().resolve()
    if os.name == "nt":
        local_app_data = os.environ.get("LOCALAPPDATA")
        if local_app_data:
            return Path(local_app_data) / "codex-quota-guard"
    return Path.home() / ".local" / "state" / "codex-quota-guard"


def default_weekly_thresholds() -> ThresholdConfig:
    """Default thresholds for long rolling windows (> 24h, e.g. 7-day weekly 10080m)."""
    return ThresholdConfig(
        warning_max_remaining=10.0,
        draining_max_remaining=5.0,
        stop_max_remaining=3.0,
    )


@dataclass(frozen=True)
class GuardConfig:
    """Complete runtime configuration for Codex Quota Guard."""

    thresholds: ThresholdConfig = field(default_factory=ThresholdConfig)
    weekly_thresholds: ThresholdConfig = field(default_factory=default_weekly_thresholds)
    retry: RetryConfig = field(default_factory=RetryConfig)
    poll_interval_seconds: float = 60.0
    low_quota_poll_interval_seconds: float = 20.0
    stale_after_seconds: float = 180.0
    rpc_timeout_seconds: float = 15.0
    state_dir: Path = field(default_factory=default_state_dir)
    codex_executable: str | None = None
    model_pool_map: dict[str, list[str]] = field(default_factory=dict)
    applicable_limit_ids: list[str] | None = None
    enable_active_control: bool = False
    ignored_untrusted_project_keys: tuple[str, ...] = field(default_factory=tuple)
    trusted_base: GuardConfig | None = field(default=None, repr=False, compare=False)
    is_explicit_config: bool = field(default=False, repr=False, compare=False)

    def validate(self) -> None:
        self.thresholds.validate()
        self.weekly_thresholds.validate()
        self.retry.validate()
        if self.poll_interval_seconds < 5.0:
            raise ConfigError("poll_interval_seconds must be >= 5.0 to avoid excessive polling")
        if self.low_quota_poll_interval_seconds < 5.0:
            raise ConfigError(
                "low_quota_poll_interval_seconds must be >= 5.0 to avoid excessive polling"
            )
        if self.stale_after_seconds <= 0.0:
            raise ConfigError("stale_after_seconds must be > 0")
        if self.rpc_timeout_seconds <= 0.0:
            raise ConfigError("rpc_timeout_seconds must be > 0")
        for model_name, pool_ids in self.model_pool_map.items():
            if not isinstance(model_name, str) or not model_name.strip():
                raise ConfigError("model_pool_map keys must be non-empty strings")
            if not isinstance(pool_ids, list) or not all(
                isinstance(pid, str) and pid.strip() for pid in pool_ids
            ):
                raise ConfigError(f"model_pool_map[{model_name!r}] must be a list of pool IDs")

    @property
    def cache_path(self) -> Path:
        return self.state_dir / "cache.json"

    @property
    def events_path(self) -> Path:
        return self.state_dir / "events.jsonl"

    @property
    def lock_path(self) -> Path:
        return self.state_dir / "monitor.lock"

    @property
    def monitor_status_path(self) -> Path:
        return self.state_dir / "monitor_status.json"

    @property
    def ordinary_usage_state_path(self) -> Path:
        return self.state_dir / "ordinary_usage_state.json"

    def to_dict(self) -> dict[str, Any]:
        return {
            "thresholds": {
                "warning_max_remaining": self.thresholds.warning_max_remaining,
                "draining_max_remaining": self.thresholds.draining_max_remaining,
                "stop_max_remaining": self.thresholds.stop_max_remaining,
            },
            "weekly_thresholds": {
                "warning_max_remaining": self.weekly_thresholds.warning_max_remaining,
                "draining_max_remaining": self.weekly_thresholds.draining_max_remaining,
                "stop_max_remaining": self.weekly_thresholds.stop_max_remaining,
            },
            "retry": {
                "max_retries": self.retry.max_retries,
                "initial_backoff_seconds": self.retry.initial_backoff_seconds,
                "max_backoff_seconds": self.retry.max_backoff_seconds,
                "backoff_multiplier": self.retry.backoff_multiplier,
            },
            "poll_interval_seconds": self.poll_interval_seconds,
            "low_quota_poll_interval_seconds": self.low_quota_poll_interval_seconds,
            "stale_after_seconds": self.stale_after_seconds,
            "rpc_timeout_seconds": self.rpc_timeout_seconds,
            "state_dir": str(self.state_dir),
            "codex_executable": self.codex_executable,
            "model_pool_map": {k: list(v) for k, v in self.model_pool_map.items()},
            "applicable_limit_ids": (
                list(self.applicable_limit_ids)
                if self.applicable_limit_ids is not None
                else None
            ),
            "enable_active_control": self.enable_active_control,
            "ignored_untrusted_project_keys": list(self.ignored_untrusted_project_keys),
        }


def _check_no_secret_keys(obj: Any, path: str = "") -> None:
    if isinstance(obj, dict):
        for key, value in obj.items():
            key_str = str(key)
            lowered = key_str.lower()
            full_path = f"{path}.{key_str}" if path else key_str
            if any(bad in lowered for bad in FORBIDDEN_CONFIG_KEY_SUBSTRINGS):
                raise ConfigError(
                    f"Refusing to load config key {full_path!r}: "
                    "secrets/credentials must never be stored in quota-guard config files."
                )
            _check_no_secret_keys(value, full_path)
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            _check_no_secret_keys(item, f"{path}[{idx}]")


def _path_exists_safe(path: Path) -> bool:
    """Python 3.10-safe existence check that treats sandbox/ACL PermissionError as absent."""
    try:
        return path.exists()
    except OSError:
        return False


def _read_config_json(path: Path) -> dict[str, Any]:
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigError(f"Failed to read config file {path}: {exc}") from exc
    if not isinstance(loaded, dict):
        raise ConfigError(f"Config file {path} must contain a JSON object")
    _check_no_secret_keys(loaded)
    return loaded


def _deep_merge_data_overlay(
    base: dict[str, Any],
    overlay: dict[str, Any],
) -> tuple[dict[str, Any], list[str]]:
    """Overlay safe project-level data settings onto a trusted base config.

    Trusted-only execution keys (`codex_executable`, `state_dir`, `enable_active_control`)
    are strictly ignored from auto-discovered project configs.
    """
    merged = dict(base)
    ignored: list[str] = []

    for key, value in overlay.items():
        if key in TRUSTED_ONLY_CONFIG_KEYS:
            ignored.append(str(key))
            continue
        if key in ("thresholds", "weekly_thresholds", "retry", "model_pool_map") and isinstance(value, dict):
            existing = dict(merged.get(key) or {}) if isinstance(merged.get(key), dict) else {}
            existing.update(value)
            merged[key] = existing
        else:
            merged[key] = value
    return merged, sorted(set(ignored))


def _build_guard_config(
    raw: dict[str, Any],
    *,
    state_dir_override: str | Path | None = None,
    codex_executable_override: str | None = None,
    poll_interval_override: float | None = None,
    low_quota_poll_interval_override: float | None = None,
    ignored_untrusted: list[str] | None = None,
    trusted_base: GuardConfig | None = None,
    is_explicit_config: bool = False,
) -> GuardConfig:
    thresholds_raw = raw.get("thresholds") or {}
    thresholds = ThresholdConfig(
        warning_max_remaining=float(thresholds_raw.get("warning_max_remaining", 20.0)),
        draining_max_remaining=float(thresholds_raw.get("draining_max_remaining", 10.0)),
        stop_max_remaining=float(thresholds_raw.get("stop_max_remaining", 5.0)),
    )

    weekly_raw = raw.get("weekly_thresholds") or {}
    weekly_thresholds = ThresholdConfig(
        warning_max_remaining=float(weekly_raw.get("warning_max_remaining", 10.0)),
        draining_max_remaining=float(weekly_raw.get("draining_max_remaining", 5.0)),
        stop_max_remaining=float(weekly_raw.get("stop_max_remaining", 3.0)),
    )

    retry_raw = raw.get("retry") or {}
    retry = RetryConfig(
        max_retries=int(retry_raw.get("max_retries", 3)),
        initial_backoff_seconds=float(retry_raw.get("initial_backoff_seconds", 2.0)),
        max_backoff_seconds=float(retry_raw.get("max_backoff_seconds", 30.0)),
        backoff_multiplier=float(retry_raw.get("backoff_multiplier", 2.0)),
    )

    if state_dir_override is not None:
        state_dir = Path(state_dir_override).expanduser().resolve()
    elif os.environ.get(ENV_STATE_DIR):
        state_dir = Path(os.environ[ENV_STATE_DIR]).expanduser().resolve()
    elif raw.get("state_dir"):
        state_dir = Path(str(raw["state_dir"])).expanduser().resolve()
    else:
        state_dir = default_state_dir()

    codex_bin = (
        codex_executable_override
        or os.environ.get(ENV_CODEX_BIN)
        or raw.get("codex_executable")
    )

    poll_interval = (
        float(poll_interval_override)
        if poll_interval_override is not None
        else float(raw.get("poll_interval_seconds", 60.0))
    )
    low_quota_raw = raw.get("low_quota_poll_interval_seconds")
    low_quota_poll_interval = (
        float(low_quota_poll_interval_override)
        if low_quota_poll_interval_override is not None
        else (20.0 if low_quota_raw is None else float(low_quota_raw))
    )

    applicable_raw = raw.get("applicable_limit_ids")
    applicable_ids = [str(x) for x in applicable_raw] if applicable_raw is not None else None

    model_pool_map_raw = raw.get("model_pool_map") or {}
    model_pool_map = {
        str(k): [str(p) for p in v]
        for k, v in model_pool_map_raw.items()
    }

    cfg = GuardConfig(
        thresholds=thresholds,
        weekly_thresholds=weekly_thresholds,
        retry=retry,
        poll_interval_seconds=poll_interval,
        low_quota_poll_interval_seconds=low_quota_poll_interval,
        stale_after_seconds=float(raw.get("stale_after_seconds", 180.0)),
        rpc_timeout_seconds=float(raw.get("rpc_timeout_seconds", 15.0)),
        state_dir=state_dir,
        codex_executable=str(codex_bin) if codex_bin else None,
        model_pool_map=model_pool_map,
        applicable_limit_ids=applicable_ids,
        enable_active_control=bool(raw.get("enable_active_control", False)),
        ignored_untrusted_project_keys=tuple(ignored_untrusted or []),
        trusted_base=trusted_base,
        is_explicit_config=is_explicit_config,
    )
    cfg.validate()
    return cfg


def load_trusted_base_config(
    config_path: str | Path | None = None,
    *,
    state_dir_override: str | Path | None = None,
    codex_executable_override: str | None = None,
    poll_interval_override: float | None = None,
    low_quota_poll_interval_override: float | None = None,
) -> tuple[GuardConfig, bool]:
    """Load ONLY trusted configuration sources (without any project `./quota-guard.json`).

    Returns `(base_config, is_explicit_config)`. When `is_explicit_config` is True,
    the caller explicitly passed `--config` or `CODEX_QUOTA_GUARD_CONFIG`.
    """
    if config_path is not None:
        resolved = Path(config_path).expanduser().resolve()
        if not resolved.exists():
            raise ConfigError(f"Config file not found: {resolved}")
        raw = _read_config_json(resolved)
        return (
            _build_guard_config(
                raw,
                state_dir_override=state_dir_override,
                codex_executable_override=codex_executable_override,
                poll_interval_override=poll_interval_override,
                low_quota_poll_interval_override=low_quota_poll_interval_override,
                is_explicit_config=True,
            ),
            True,
        )

    if os.environ.get(ENV_CONFIG_PATH):
        candidate = Path(os.environ[ENV_CONFIG_PATH]).expanduser().resolve()
        if not candidate.exists():
            raise ConfigError(f"Config file from {ENV_CONFIG_PATH} not found: {candidate}")
        raw = _read_config_json(candidate)
        return (
            _build_guard_config(
                raw,
                state_dir_override=state_dir_override,
                codex_executable_override=codex_executable_override,
                poll_interval_override=poll_interval_override,
                low_quota_poll_interval_override=low_quota_poll_interval_override,
                is_explicit_config=True,
            ),
            True,
        )

    user_cfg_path = default_state_dir() / "config.json"
    raw = _read_config_json(user_cfg_path) if _path_exists_safe(user_cfg_path) else {}
    return (
        _build_guard_config(
            raw,
            state_dir_override=state_dir_override,
            codex_executable_override=codex_executable_override,
            poll_interval_override=poll_interval_override,
            low_quota_poll_interval_override=low_quota_poll_interval_override,
        ),
        False,
    )


def load_config(
    config_path: str | Path | None = None,
    *,
    state_dir_override: str | Path | None = None,
    codex_executable_override: str | None = None,
    poll_interval_override: float | None = None,
    low_quota_poll_interval_override: float | None = None,
    project_dir: str | Path | None = None,
) -> GuardConfig:
    """Load configuration with strict trust separation.

    Precedence:
    1. Explicit `--config` or `CODEX_QUOTA_GUARD_CONFIG` (trusted).
    2. Otherwise: user config `<default_state_dir>/config.json` (trusted base),
       optionally overlaid with safe data-plane settings from auto-discovered
       `<project_dir or cwd>/quota-guard.json` (cannot override `codex_executable`,
       `state_dir`, or `enable_active_control`).
    3. Explicit CLI/env overrides (`--codex-bin`, `--state-dir`, `--interval`, env vars).

    The returned `GuardConfig.trusted_base` retains the clean user/CLI base config
    WITHOUT any project overlay, so multi-project services (like MCP) can recompute
    any target project's effective config cleanly without leaking another project's
    pool filters or thresholds.
    """
    base_cfg, is_explicit = load_trusted_base_config(
        config_path,
        state_dir_override=state_dir_override,
        codex_executable_override=codex_executable_override,
        poll_interval_override=poll_interval_override,
        low_quota_poll_interval_override=low_quota_poll_interval_override,
    )
    if is_explicit:
        return base_cfg

    search_dir = Path(project_dir).expanduser().resolve() if project_dir else Path.cwd().resolve()
    user_cfg_path = default_state_dir() / "config.json"
    project_cfg_path = search_dir / "quota-guard.json"
    if _path_exists_safe(project_cfg_path) and project_cfg_path.resolve() == user_cfg_path.resolve():
        return base_cfg

    return resolve_project_config(base_cfg, search_dir)


def resolve_project_config(
    base_config: GuardConfig,
    project_root: str | Path,
) -> GuardConfig:
    """Compute a target project's effective config from the clean trusted base.

    Priority matches CLI exactly:
    - If the server/caller was started with an explicit `--config` or
      `CODEX_QUOTA_GUARD_CONFIG` (`is_explicit_config=True`), NEVER overlay any
      project `./quota-guard.json` onto it.
    - Otherwise, recompute from `base_config.trusted_base` (never carrying over
      another startup project's overrides) + `<project_root>/quota-guard.json`.
    """
    clean_base = base_config.trusted_base if base_config.trusted_base is not None else base_config
    if clean_base.is_explicit_config or base_config.is_explicit_config:
        return clean_base

    target_dir = Path(project_root).expanduser().resolve()
    project_cfg_path = target_dir / "quota-guard.json"
    if not project_cfg_path.exists():
        # Return clean_base (preserving trusted_base reference) with NO leaked startup-project overlay!
        return GuardConfig(
            thresholds=clean_base.thresholds,
            weekly_thresholds=clean_base.weekly_thresholds,
            retry=clean_base.retry,
            poll_interval_seconds=clean_base.poll_interval_seconds,
            low_quota_poll_interval_seconds=clean_base.low_quota_poll_interval_seconds,
            stale_after_seconds=clean_base.stale_after_seconds,
            rpc_timeout_seconds=clean_base.rpc_timeout_seconds,
            state_dir=clean_base.state_dir,
            codex_executable=clean_base.codex_executable,
            model_pool_map={k: list(v) for k, v in clean_base.model_pool_map.items()},
            applicable_limit_ids=(
                list(clean_base.applicable_limit_ids)
                if clean_base.applicable_limit_ids is not None
                else None
            ),
            enable_active_control=clean_base.enable_active_control,
            ignored_untrusted_project_keys=clean_base.ignored_untrusted_project_keys,
            trusted_base=clean_base,
        )

    base_raw: dict[str, Any] = {
        "thresholds": {
            "warning_max_remaining": clean_base.thresholds.warning_max_remaining,
            "draining_max_remaining": clean_base.thresholds.draining_max_remaining,
            "stop_max_remaining": clean_base.thresholds.stop_max_remaining,
        },
        "weekly_thresholds": {
            "warning_max_remaining": clean_base.weekly_thresholds.warning_max_remaining,
            "draining_max_remaining": clean_base.weekly_thresholds.draining_max_remaining,
            "stop_max_remaining": clean_base.weekly_thresholds.stop_max_remaining,
        },
        "retry": {
            "max_retries": clean_base.retry.max_retries,
            "initial_backoff_seconds": clean_base.retry.initial_backoff_seconds,
            "max_backoff_seconds": clean_base.retry.max_backoff_seconds,
            "backoff_multiplier": clean_base.retry.backoff_multiplier,
        },
        "poll_interval_seconds": clean_base.poll_interval_seconds,
        "low_quota_poll_interval_seconds": clean_base.low_quota_poll_interval_seconds,
        "stale_after_seconds": clean_base.stale_after_seconds,
        "rpc_timeout_seconds": clean_base.rpc_timeout_seconds,
        "model_pool_map": {k: list(v) for k, v in clean_base.model_pool_map.items()},
        "applicable_limit_ids": (
            list(clean_base.applicable_limit_ids)
            if clean_base.applicable_limit_ids is not None
            else None
        ),
    }

    project_raw = _read_config_json(project_cfg_path)
    merged, ignored = _deep_merge_data_overlay(base_raw, project_raw)

    thresholds_raw = merged.get("thresholds") or {}
    thresholds = ThresholdConfig(
        warning_max_remaining=float(thresholds_raw.get("warning_max_remaining", 20.0)),
        draining_max_remaining=float(thresholds_raw.get("draining_max_remaining", 10.0)),
        stop_max_remaining=float(thresholds_raw.get("stop_max_remaining", 5.0)),
    )
    weekly_raw = merged.get("weekly_thresholds") or {}
    weekly_thresholds = ThresholdConfig(
        warning_max_remaining=float(weekly_raw.get("warning_max_remaining", 10.0)),
        draining_max_remaining=float(weekly_raw.get("draining_max_remaining", 5.0)),
        stop_max_remaining=float(weekly_raw.get("stop_max_remaining", 3.0)),
    )
    retry_raw = merged.get("retry") or {}
    retry = RetryConfig(
        max_retries=int(retry_raw.get("max_retries", 3)),
        initial_backoff_seconds=float(retry_raw.get("initial_backoff_seconds", 2.0)),
        max_backoff_seconds=float(retry_raw.get("max_backoff_seconds", 30.0)),
        backoff_multiplier=float(retry_raw.get("backoff_multiplier", 2.0)),
    )
    applicable_raw = merged.get("applicable_limit_ids")
    applicable_ids = [str(x) for x in applicable_raw] if applicable_raw is not None else None
    model_pool_map_raw = merged.get("model_pool_map") or {}
    model_pool_map = {str(k): [str(p) for p in v] for k, v in model_pool_map_raw.items()}

    low_quota_merged = merged.get("low_quota_poll_interval_seconds")
    resolved = GuardConfig(
        thresholds=thresholds,
        weekly_thresholds=weekly_thresholds,
        retry=retry,
        poll_interval_seconds=float(merged.get("poll_interval_seconds", 60.0)),
        low_quota_poll_interval_seconds=(
            20.0 if low_quota_merged is None else float(low_quota_merged)
        ),
        stale_after_seconds=float(merged.get("stale_after_seconds", 180.0)),
        rpc_timeout_seconds=float(merged.get("rpc_timeout_seconds", 15.0)),
        state_dir=clean_base.state_dir,
        codex_executable=clean_base.codex_executable,
        model_pool_map=model_pool_map,
        applicable_limit_ids=applicable_ids,
        enable_active_control=clean_base.enable_active_control,
        ignored_untrusted_project_keys=tuple(
            sorted(set(clean_base.ignored_untrusted_project_keys) | set(ignored))
        ),
        trusted_base=clean_base,
    )
    resolved.validate()
    return resolved
