"""Windows file lock and atomic I/O resilience tests."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from codex_quota_guard.atomic_io import (
    AtomicWriteError,
    LockAlreadyHeldError,
    ProcessFileLock,
    atomic_write_json,
    atomic_write_text,
)


class TestAtomicIoAndWindowsLocks(unittest.TestCase):
    def test_exclusive_file_lock_blocks_second_acquirer_until_released(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            lock_path = Path(td) / "monitor.lock"
            lock1 = ProcessFileLock(lock_path)
            lock2 = ProcessFileLock(lock_path)

            meta = lock1.acquire({"owner": "first"})
            self.assertEqual(meta["pid"], os.getpid())
            self.assertTrue(lock2.is_locked_by_other())

            with self.assertRaises(LockAlreadyHeldError) as ctx:
                lock2.acquire({"owner": "second"})
            self.assertEqual(ctx.exception.holder_info.get("owner"), "first")

            lock1.release()
            self.assertFalse(lock2.is_locked_by_other())

            # Now lock2 acquires cleanly
            meta2 = lock2.acquire({"owner": "second"})
            self.assertEqual(meta2["owner"], "second")
            lock2.release()

    def test_atomic_write_retries_transient_windows_sharing_violation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "cache.json"
            real_replace = os.replace
            calls = {"count": 0}

            def flaky_replace(src: str, dst: str) -> None:
                calls["count"] += 1
                if calls["count"] <= 2:
                    err = PermissionError(13, "Sharing violation")
                    err.winerror = 32  # type: ignore[attr-defined]
                    raise err
                real_replace(src, dst)

            with mock.patch("os.replace", side_effect=flaky_replace):
                atomic_write_json(target, {"ok": True}, max_retries=5, retry_delay_seconds=0.005)

            self.assertEqual(calls["count"], 3)
            self.assertIn('"ok": true', target.read_text(encoding="utf-8"))

    def test_atomic_write_cleans_up_temp_file_on_permanent_failure(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "locked.txt"
            target.write_text("original", encoding="utf-8")

            def always_locked(_src: str, _dst: str) -> None:
                err = PermissionError(13, "Access denied")
                err.winerror = 5  # type: ignore[attr-defined]
                raise err

            with mock.patch("os.replace", side_effect=always_locked):
                with self.assertRaises(AtomicWriteError):
                    atomic_write_text(target, "new", max_retries=2, retry_delay_seconds=0.002)

            # Original file preserved and no leftover .tmp files
            self.assertEqual(target.read_text(encoding="utf-8"), "original")
            leftovers = [p for p in Path(td).iterdir() if p.suffix == ".tmp"]
            self.assertEqual(leftovers, [])


if __name__ == "__main__":
    unittest.main()
