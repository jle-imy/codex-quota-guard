"""Phase 4 synthetic tests: .handoff/ incremental checkpoints, dirty Git, write failures, degraded snapshot."""

from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from codex_quota_guard.atomic_io import AtomicWriteError
from codex_quota_guard.handoff import (
    HandoffManager,
    HandoffWriteError,
    TestEvidenceRecord,
    inspect_git_workspace,
)
from codex_quota_guard.models import GuardState, HandoffCompleteness
from codex_quota_guard.quota_query import parse_rate_limits_response


def init_temp_git_repo(repo_dir: Path) -> str:
    subprocess.run(["git", "init"], cwd=str(repo_dir), check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=str(repo_dir),
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test User"],
        cwd=str(repo_dir),
        check=True,
        capture_output=True,
    )
    (repo_dir / "app.py").write_text("print('v1')\n", encoding="utf-8")
    subprocess.run(["git", "add", "app.py"], cwd=str(repo_dir), check=True, capture_output=True)
    subprocess.run(
        ["git", "commit", "-m", "initial commit"],
        cwd=str(repo_dir),
        check=True,
        capture_output=True,
    )
    res = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=str(repo_dir),
        check=True,
        capture_output=True,
        text=True,
    )
    return res.stdout.strip()


class TestHandoffSystem(unittest.TestCase):
    def test_incremental_checkpoint_and_test_evidence_invalidation_on_dirty_git(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            head = init_temp_git_repo(repo)
            mgr = HandoffManager(repo)

            snap = parse_rate_limits_response(
                {
                    "rateLimitsByLimitId": {
                        "codex": {
                            "limitId": "codex",
                            "primary": {"usedPercent": 40, "windowDurationMins": 300},
                        }
                    }
                },
                queried_at=1795000000.0,
            )

            mgr.save_checkpoint(
                project_goal="Build reliable payment worker",
                current_phase="Phase 2",
                current_task="Implement retry queue",
                add_completed_tasks=["Setup project skeleton"],
                pending_tasks=["Implement retry queue", "Write integration tests"],
                add_design_decisions=["Use pure stdlib for zero dependency drift"],
                test_record=TestEvidenceRecord(
                    command="python -m unittest tests/test_core.py",
                    executed_at=1795000000.0,
                    executed_at_iso="2026-11-28T10:00:00Z",
                    passed=12,
                    failed=0,
                    skipped=0,
                    exit_code=0,
                ),
                quota_snapshot=snap,
                guard_state=GuardState.NORMAL,
                completeness=HandoffCompleteness.PARTIAL,
                now=1795000005.0,
            )

            # All 4 files must exist and test evidence is VALID on clean HEAD
            for fname in ("HANDOFF.md", "state.json", "TEST_RESULTS.md", "NEXT_PROMPT.md"):
                self.assertTrue((mgr.handoff_dir / fname).exists())

            status_clean = mgr.get_status()
            self.assertEqual(status_clean["test_evidence_summary"]["valid_records"], 1)
            self.assertEqual(status_clean["test_evidence_summary"]["needs_rerun"], 0)
            self.assertIn("VALID_EVIDENCE", mgr.test_results_md_path.read_text(encoding="utf-8"))

            # Now introduce uncommitted Git changes (unstaged + untracked) — never auto-committed!
            (repo / "app.py").write_text("print('v2 uncommitted')\n", encoding="utf-8")
            (repo / "draft.txt").write_text("untracked\n", encoding="utf-8")

            git_after = inspect_git_workspace(repo)
            self.assertTrue(git_after.is_dirty)
            self.assertIn("app.py", git_after.unstaged_files)
            self.assertIn("draft.txt", git_after.untracked_files)

            # Previously valid test is now flagged NEEDS_RERUN because working tree changed!
            status_dirty = mgr.get_status()
            self.assertEqual(status_dirty["test_evidence_summary"]["valid_records"], 0)
            self.assertEqual(status_dirty["test_evidence_summary"]["needs_rerun"], 1)

            # Incremental update preserves project_goal and does NOT commit dirty files
            mgr.save_checkpoint(
                add_completed_tasks=["Implement retry queue"],
                quota_snapshot=snap,
                guard_state=GuardState.WARNING,
                completeness=HandoffCompleteness.COMPLETE,
            )
            state_data = json.loads(mgr.state_path.read_text(encoding="utf-8"))
            self.assertEqual(state_data["project_goal"], "Build reliable payment worker")
            self.assertIn("Implement retry queue", state_data["completed_tasks"])
            self.assertNotIn("Implement retry queue", state_data["pending_tasks"])
            self.assertEqual(state_data["git"]["head_commit"], head)
            self.assertTrue(state_data["git"]["is_dirty"])

            # Verify git HEAD never moved (no auto-commit!)
            git_head_now = subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=str(repo),
                check=True,
                capture_output=True,
                text=True,
            ).stdout.strip()
            self.assertEqual(git_head_now, head)

    def test_degraded_zero_llm_safety_snapshot_when_model_out_of_quota(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            init_temp_git_repo(repo)
            mgr = HandoffManager(repo)

            # Seed an earlier milestone checkpoint
            mgr.save_checkpoint(
                project_goal="Ship Quota Guard",
                current_phase="Phase 4",
                current_task="Finalizing tests",
                add_completed_tasks=["Phase 1", "Phase 2"],
                pending_tasks=["Finish Phase 4"],
                completeness=HandoffCompleteness.PARTIAL,
            )

            # Model hits 0% quota and cannot write semantic handoff; local script runs snapshot
            (repo / "app.py").write_text("print('half-edited')\n", encoding="utf-8")
            exhausted_snap = parse_rate_limits_response(
                {
                    "rateLimitsByLimitId": {
                        "codex": {
                            "limitId": "codex",
                            "primary": {"usedPercent": 100, "windowDurationMins": 300},
                            "rateLimitReachedType": "rate_limit_reached",
                        }
                    }
                },
                queried_at=1795000100.0,
            )
            saved = mgr.create_safety_snapshot(
                quota_snapshot=exhausted_snap,
                guard_state=GuardState.STOP,
                reason="Usage limit reached before final model handoff.",
            )

            self.assertEqual(saved["handoff_completeness"], "snapshot_only")
            self.assertEqual(saved["project_goal"], "Ship Quota Guard")
            self.assertEqual(saved["completed_tasks"], ["Phase 1", "Phase 2"])
            self.assertTrue(saved["git"]["is_dirty"])
            self.assertEqual(saved["quota"]["state"], "STOP")

            handoff_text = mgr.handoff_md_path.read_text(encoding="utf-8")
            next_prompt_text = mgr.next_prompt_md_path.read_text(encoding="utf-8")
            self.assertIn("INCOMPLETE SEMANTIC HANDOFF", handoff_text)
            self.assertIn("snapshot_only", next_prompt_text)
            self.assertIn("git diff", next_prompt_text)

    def test_handoff_write_failure_surfaces_structured_error_without_corrupting_existing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            mgr = HandoffManager(repo)
            mgr.save_checkpoint(project_goal="Original intact goal")
            original_state = mgr.state_path.read_text(encoding="utf-8")

            with mock.patch(
                "codex_quota_guard.handoff.atomic_write_json",
                side_effect=AtomicWriteError("disk full"),
            ):
                with self.assertRaises(HandoffWriteError) as ctx:
                    mgr.save_checkpoint(project_goal="Should fail")
                self.assertEqual(ctx.exception.failed_file, str(mgr.state_path))

            # Original state.json remains completely intact!
            self.assertEqual(mgr.state_path.read_text(encoding="utf-8"), original_state)


if __name__ == "__main__":
    unittest.main()
