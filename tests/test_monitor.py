"""Phase 3 synthetic tests: local monitor, notifications, crash recovery, multi-project concurrency."""

from __future__ import annotations

import concurrent.futures
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any

from codex_quota_guard.atomic_io import LockAlreadyHeldError
from codex_quota_guard.cli import build_parser
from codex_quota_guard.config import ConfigError, GuardConfig, RetryConfig, load_config
from codex_quota_guard.models import GuardState, QuotaDataStatus
from codex_quota_guard.monitor import (
    QuotaMonitor,
    is_monitor_running,
    poll_interval_for_state,
    read_cached_quota,
    read_recent_events,
)


class FakeAppServerClient:
    def __init__(
        self,
        payloads: list[dict[str, Any]],
        on_notification: Any,
    ) -> None:
        self._payloads = list(payloads)
        self._idx = 0
        self.on_notification = on_notification
        self.is_running = True
        self.read_calls = 0

    def start(self) -> dict[str, Any]:
        self.is_running = True
        return {"fake": True}

    def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]:
        self.read_calls += 1
        item = self._payloads[min(self._idx, len(self._payloads) - 1)]
        self._idx += 1
        return item

    def push_notification(self, params: dict[str, Any]) -> None:
        self.on_notification("account/rateLimits/updated", params)

    def close(self) -> None:
        self.is_running = False


def make_raw(used_percent: int, resets_at: int = 1800000000) -> dict[str, Any]:
    return {
        "rateLimits": {
            "limitId": "codex",
            "limitName": "Codex Standard",
            "planType": "plus",
            "primary": {
                "usedPercent": used_percent,
                "windowDurationMins": 300,
                "resetsAt": resets_at,
            },
            "secondary": {
                "usedPercent": 20,
                "windowDurationMins": 10080,
                "resetsAt": resets_at + 500000,
            },
            "rateLimitReachedType": "rate_limit_reached" if used_percent >= 100 else None,
        },
        "rateLimitsByLimitId": {
            "codex": {
                "limitId": "codex",
                "limitName": "Codex Standard",
                "planType": "plus",
                "primary": {
                    "usedPercent": used_percent,
                    "windowDurationMins": 300,
                    "resetsAt": resets_at,
                },
                "secondary": {
                    "usedPercent": 20,
                    "windowDurationMins": 10080,
                    "resetsAt": resets_at + 500000,
                },
                "rateLimitReachedType": "rate_limit_reached" if used_percent >= 100 else None,
            }
        },
    }


class TestQuotaMonitor(unittest.TestCase):
    def test_monitor_single_instance_prevents_duplicate_polling(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = GuardConfig(
                state_dir=Path(td),
                poll_interval_seconds=5.0,
                retry=RetryConfig(max_retries=0),
            )
            clients: list[FakeAppServerClient] = []

            def factory(cb: Any) -> FakeAppServerClient:
                c = FakeAppServerClient([make_raw(30)], cb)
                clients.append(c)
                return c

            monitor1 = QuotaMonitor(cfg, client_factory=factory)
            t = threading.Thread(target=monitor1.run_forever, daemon=True)
            t.start()
            try:
                # Wait until monitor1 acquires the lock and writes cache.json
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and not cfg.cache_path.exists():
                    time.sleep(0.05)
                self.assertTrue(cfg.cache_path.exists())

                running, meta = is_monitor_running(cfg)
                self.assertTrue(running)
                self.assertEqual(meta.get("pid"), os.getpid())

                # Second monitor instance targeting same state_dir MUST fail to acquire lock
                monitor2 = QuotaMonitor(cfg, client_factory=factory)
                with self.assertRaises(LockAlreadyHeldError):
                    monitor2.run_once()
                self.assertEqual(len(clients), 1)
            finally:
                monitor1.stop()
                t.join(timeout=5.0)

    def test_monitor_merges_duplicate_notifications_without_duplicate_events(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            now = [1000.0]
            cfg = GuardConfig(state_dir=Path(td), retry=RetryConfig(max_retries=0))
            client_holder: list[FakeAppServerClient] = []

            def factory(cb: Any) -> FakeAppServerClient:
                c = FakeAppServerClient([make_raw(50)], cb)
                client_holder.append(c)
                return c

            monitor = QuotaMonitor(cfg, client_factory=factory, clock_fn=lambda: now[0])
            monitor._lock.acquire()
            try:
                res = monitor.poll_once()
                self.assertEqual(res.state, GuardState.NORMAL)

                # Push duplicate sparse notifications crossing into WARNING (85% used = 15% remaining)
                now[0] = 1010.0
                client_holder[0].push_notification(
                    {"rateLimits": {"limitId": "codex", "primary": {"usedPercent": 85}}}
                )
                now[0] = 1015.0
                client_holder[0].push_notification(
                    {"rateLimits": {"limitId": "codex", "primary": {"usedPercent": 85}}}
                )
                now[0] = 1020.0
                client_holder[0].push_notification(
                    {"rateLimits": {"limitId": "codex", "primary": {"usedPercent": 96}}}
                )

                cached = read_cached_quota(cfg, now=1025.0)
                self.assertIsNotNone(cached)
                assert cached is not None
                self.assertEqual(cached.state, GuardState.STOP)
                self.assertEqual(cached.snapshot.effective_remaining_percent, 4.0)
                self.assertEqual(cached.notifications_received, 3)

                events = read_recent_events(cfg, limit=20)
                event_types = [e.event_type for e in events]
                self.assertEqual(event_types, ["ENTER_WARNING", "ENTER_STOP"])
            finally:
                monitor._close_client()
                monitor._lock.release()

    def test_abnormal_exit_crash_recovery_via_os_lock(self) -> None:
        """Spawn a child process that acquires the OS lock and crashes via os._exit(99).

        Verifies that Windows/POSIX releases the OS lock immediately on crash and a new
        QuotaMonitor recovers previous state without re-emitting duplicate events.
        """
        with tempfile.TemporaryDirectory() as td:
            cfg = GuardConfig(state_dir=Path(td), stale_after_seconds=120.0)
            # First write a WARNING state to cache
            m_init = QuotaMonitor(
                cfg,
                client_factory=lambda cb: FakeAppServerClient([make_raw(85)], cb),
                clock_fn=lambda: 1000.0,
            )
            m_init.run_once()
            self.assertEqual([e.event_type for e in read_recent_events(cfg)], ["ENTER_WARNING"])

            # Spawn a child that grabs the OS lock and dies abnormally
            src_path = Path(__file__).resolve().parent.parent / "src"
            crash_code = (
                "import os, sys; "
                f"sys.path.insert(0, {str(src_path)!r}); "
                "from pathlib import Path; "
                "from codex_quota_guard.atomic_io import ProcessFileLock; "
                f"lk = ProcessFileLock(Path({str(cfg.lock_path)!r})); "
                "lk.acquire({'mode': 'will_crash'}); "
                "os._exit(99)"
            )
            proc = subprocess.run([sys.executable, "-c", crash_code], check=False)
            self.assertEqual(proc.returncode, 99)

            # Stale metadata may still exist on disk, yet OS lock MUST be released!
            running, _ = is_monitor_running(cfg)
            self.assertFalse(running)

            # Reading cache after stale_after_seconds flags STALE even while monitor is down
            stale_view = read_cached_quota(cfg, now=1300.0)
            self.assertIsNotNone(stale_view)
            assert stale_view is not None
            self.assertEqual(stale_view.state, GuardState.STALE)
            self.assertEqual(stale_view.snapshot.status, QuotaDataStatus.STALE)

            # Restarted monitor acquires lock cleanly and does NOT duplicate ENTER_WARNING
            m_recover = QuotaMonitor(
                cfg,
                client_factory=lambda cb: FakeAppServerClient([make_raw(86)], cb),
                clock_fn=lambda: 1310.0,
            )
            res = m_recover.run_once()
            self.assertEqual(res.state, GuardState.WARNING)
            self.assertEqual(res.events, [])
            self.assertEqual([e.event_type for e in read_recent_events(cfg)], ["ENTER_WARNING"])

    def test_multi_project_concurrent_cache_reads(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td) / "shared_state"
            cfg = GuardConfig(state_dir=state_dir, retry=RetryConfig(max_retries=0))
            monitor = QuotaMonitor(
                cfg,
                client_factory=lambda cb: FakeAppServerClient([make_raw(35)], cb),
                clock_fn=lambda: 5000.0,
            )
            monitor.run_once()

            # Simulate 8 concurrent project processes reading the shared cache while updates happen
            def reader(_idx: int) -> tuple[GuardState, float | None]:
                rec = read_cached_quota(cfg, now=5010.0)
                assert rec is not None
                return rec.state, rec.snapshot.effective_remaining_percent

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(reader, range(24)))

            for state, rem in results:
                self.assertEqual(state, GuardState.NORMAL)
                self.assertEqual(rem, 65.0)

    def test_poll_interval_for_state_and_config_validation(self) -> None:
        cfg = GuardConfig(poll_interval_seconds=60.0, low_quota_poll_interval_seconds=20.0)
        self.assertEqual(poll_interval_for_state(cfg, GuardState.NORMAL), 60.0)
        self.assertEqual(poll_interval_for_state(cfg, GuardState.WARNING), 20.0)
        self.assertEqual(poll_interval_for_state(cfg, GuardState.DRAINING), 20.0)
        self.assertEqual(poll_interval_for_state(cfg, GuardState.STOP), 60.0)
        self.assertEqual(poll_interval_for_state(cfg, GuardState.UNKNOWN), 60.0)
        self.assertEqual(poll_interval_for_state(cfg, GuardState.STALE), 60.0)

        # Never slows down when base interval is already shorter than low-quota interval
        fast_cfg = GuardConfig(poll_interval_seconds=10.0, low_quota_poll_interval_seconds=20.0)
        self.assertEqual(poll_interval_for_state(fast_cfg, GuardState.WARNING), 10.0)
        self.assertEqual(poll_interval_for_state(fast_cfg, GuardState.DRAINING), 10.0)

        with self.assertRaises(ConfigError):
            GuardConfig(low_quota_poll_interval_seconds=4.9).validate()

        with tempfile.TemporaryDirectory() as td:
            cfg_path = Path(td) / "config.json"
            cfg_path.write_text(
                '{"poll_interval_seconds": 60.0, "low_quota_poll_interval_seconds": 15.0}',
                encoding="utf-8",
            )
            loaded = load_config(cfg_path)
            self.assertEqual(loaded.poll_interval_seconds, 60.0)
            self.assertEqual(loaded.low_quota_poll_interval_seconds, 15.0)
            self.assertEqual(loaded.to_dict()["low_quota_poll_interval_seconds"], 15.0)

            overridden = load_config(cfg_path, low_quota_poll_interval_override=25.0)
            self.assertEqual(overridden.low_quota_poll_interval_seconds, 25.0)

        parser = build_parser()
        parsed = parser.parse_args(["watch", "--interval", "60", "--low-quota-interval", "20"])
        self.assertEqual(parsed.interval, 60.0)
        self.assertEqual(parsed.low_quota_interval, 20.0)

    def test_adaptive_polling_accelerates_during_warning_and_draining(self) -> None:
        import json

        with tempfile.TemporaryDirectory() as td:
            now = [1000.0]
            cfg = GuardConfig(
                state_dir=Path(td),
                poll_interval_seconds=60.0,
                low_quota_poll_interval_seconds=20.0,
                retry=RetryConfig(max_retries=0),
            )
            # Cycle 1: NORMAL (70% rem) -> wait 60s
            # Cycle 2: WARNING (19% rem) -> wait 20s
            # Cycle 3: DRAINING (9% rem) -> wait 20s
            # Cycle 4: STOP (0% rem) -> wait 60s
            # Cycle 5: NORMAL (100% rem after reset) -> exits max_cycles=5
            payloads = [
                make_raw(30, resets_at=1800000000),
                make_raw(81, resets_at=1800000000),
                make_raw(91, resets_at=1800000000),
                make_raw(100, resets_at=1800000000),
                make_raw(0, resets_at=1800018000),
            ]
            monitor = QuotaMonitor(
                cfg,
                client_factory=lambda cb: FakeAppServerClient(payloads, cb),
                clock_fn=lambda: now[0],
            )
            waited_intervals: list[float] = []
            observed_status_intervals: list[float] = []

            orig_wait = monitor._wait_for_next_poll

            def fake_event_wait(timeout: float | None = None) -> bool:
                now[0] += float(timeout or 0.0)
                return False

            def tracked_wait() -> float:
                status_doc = json.loads(cfg.monitor_status_path.read_text(encoding="utf-8"))
                observed_status_intervals.append(float(status_doc["active_poll_interval_seconds"]))
                waited = orig_wait()
                waited_intervals.append(round(waited, 3))
                return waited

            monitor._stop_event.wait = fake_event_wait  # type: ignore[method-assign]
            monitor._wait_for_next_poll = tracked_wait  # type: ignore[method-assign]

            cycles = monitor.run_forever(max_cycles=5)
            self.assertEqual(cycles, 5)
            self.assertEqual(observed_status_intervals, [60.0, 20.0, 20.0, 60.0])
            self.assertEqual(waited_intervals, [60.0, 20.0, 20.0, 60.0])
            self.assertEqual(monitor.current_poll_interval_seconds, 60.0)

            final_status = json.loads(cfg.monitor_status_path.read_text(encoding="utf-8"))
            self.assertEqual(final_status["poll_interval_seconds"], 60.0)
            self.assertEqual(final_status["low_quota_poll_interval_seconds"], 20.0)
            self.assertEqual(final_status["active_poll_interval_seconds"], 60.0)

    def test_adaptive_wait_shortens_immediately_on_warning_notification(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            now = [2000.0]
            cfg = GuardConfig(
                state_dir=Path(td),
                poll_interval_seconds=60.0,
                low_quota_poll_interval_seconds=20.0,
                retry=RetryConfig(max_retries=0),
            )
            client_holder: list[FakeAppServerClient] = []

            def factory(cb: Any) -> FakeAppServerClient:
                c = FakeAppServerClient([make_raw(40)], cb)
                client_holder.append(c)
                return c

            monitor = QuotaMonitor(cfg, client_factory=factory, clock_fn=lambda: now[0])
            monitor._lock.acquire()
            try:
                res = monitor.poll_once()
                self.assertEqual(res.state, GuardState.NORMAL)
                self.assertEqual(monitor.current_poll_interval_seconds, 60.0)

                # Simulate 10s elapsed in NORMAL sleep, then a notification pushes WARNING (18% rem)
                elapsed_ticks = [0]

                def fake_wait(timeout: float | None = None) -> bool:
                    elapsed_ticks[0] += 1
                    now[0] += float(timeout or 0.0)
                    if elapsed_ticks[0] == 20:  # 10.0s into sleep
                        client_holder[0].push_notification(
                            {"rateLimits": {"limitId": "codex", "primary": {"usedPercent": 82}}}
                        )
                    return False

                monitor._stop_event.wait = fake_wait  # type: ignore[method-assign]
                waited = monitor._wait_for_next_poll()
                self.assertAlmostEqual(waited, 20.0, places=3)
                self.assertEqual(monitor.current_poll_interval_seconds, 20.0)
            finally:
                monitor._close_client()
                monitor._lock.release()

    def test_full_poll_clears_stale_limit_reached_flag_timestamp_after_reset(self) -> None:
        import json

        with tempfile.TemporaryDirectory() as td:
            now = [3000.0]
            cfg = GuardConfig(
                state_dir=Path(td),
                poll_interval_seconds=60.0,
                low_quota_poll_interval_seconds=20.0,
                retry=RetryConfig(max_retries=0),
            )
            payloads = [
                make_raw(100, resets_at=1800000000),
                make_raw(5, resets_at=1800018000),
            ]
            monitor = QuotaMonitor(
                cfg,
                client_factory=lambda cb: FakeAppServerClient(payloads, cb),
                clock_fn=lambda: now[0],
            )
            monitor._lock.acquire()
            try:
                res1 = monitor.poll_once()
                self.assertEqual(res1.state, GuardState.STOP)
                cache1 = json.loads(cfg.cache_path.read_text(encoding="utf-8"))
                self.assertIn("limit_reached_flag", cache1["window_queried_at"]["codex"])

                now[0] = 3120.0
                res2 = monitor.poll_once()
                self.assertEqual(res2.state, GuardState.NORMAL)
                self.assertEqual(res2.snapshot.effective_remaining_percent, 80.0)
                primary_win = res2.snapshot.pools["codex"].primary
                self.assertIsNotNone(primary_win)
                assert primary_win is not None
                self.assertEqual(primary_win.remaining_percent, 95.0)
                cache2 = json.loads(cfg.cache_path.read_text(encoding="utf-8"))
                self.assertNotIn("limit_reached_flag", cache2["window_queried_at"]["codex"])
                self.assertEqual(cache2["window_queried_at"]["codex"]["primary"], 3120.0)
                self.assertEqual(cache2["window_queried_at"]["codex"]["secondary"], 3120.0)

                cached = read_cached_quota(cfg, now=3130.0)
                self.assertIsNotNone(cached)
                assert cached is not None
                self.assertEqual(cached.state, GuardState.NORMAL)
                self.assertEqual(cached.snapshot.effective_remaining_percent, 80.0)
            finally:
                monitor._close_client()
                monitor._lock.release()


if __name__ == "__main__":
    unittest.main()
