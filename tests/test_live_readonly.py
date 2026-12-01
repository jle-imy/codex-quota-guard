"""Opt-in read-only live verification against the local official `codex app-server`.

Strictly separated from synthetic tests:
- Skipped by default unless `CODEX_QUOTA_GUARD_LIVE_TEST=1` is set.
- Read-only: calls `account/rateLimits/read` only, NEVER creates threads/turns,
  NEVER consumes reset credits, and NEVER reads credential files.
"""

from __future__ import annotations

import os
import unittest

from codex_quota_guard.config import GuardConfig
from codex_quota_guard.models import QuotaDataStatus
from codex_quota_guard.quota_query import QuotaQueryService


@unittest.skipUnless(
    os.environ.get("CODEX_QUOTA_GUARD_LIVE_TEST") == "1",
    "Live read-only test skipped by default; set CODEX_QUOTA_GUARD_LIVE_TEST=1 to run.",
)
class TestLiveReadOnlyOfficialInterface(unittest.TestCase):
    def test_live_readonly_rate_limits_and_zero_inference_stability(self) -> None:
        cfg = GuardConfig()
        svc = QuotaQueryService(cfg)

        snap1 = svc.query_once()
        snap2 = svc.query_once()

        self.assertIn(snap1.status, (QuotaDataStatus.KNOWN, QuotaDataStatus.EXHAUSTED))
        self.assertIsNotNone(snap1.effective_remaining_percent)
        self.assertTrue(len(snap1.pools) >= 1)
        # Two consecutive read-only queries must not consume quota on their own
        self.assertEqual(snap1.effective_remaining_percent, snap2.effective_remaining_percent)

        # Requesting an unmapped model must still return UNKNOWN (never guessed)
        unmapped = svc.query_once(requested_model="gpt-6.2-astra")
        self.assertEqual(unmapped.status, QuotaDataStatus.UNKNOWN)
        self.assertEqual(unmapped.failure_reason, "model_pool_unmapped")


if __name__ == "__main__":
    unittest.main()
