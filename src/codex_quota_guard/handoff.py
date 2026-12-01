"""Phase 4: Per-project autonomous handoff manager (.handoff/).

Manages four synchronized files inside `<project_root>/.handoff/`:
- `HANDOFF.md`     : Human & agent-readable semantic handoff report
- `state.json`     : Machine-readable canonical state (schema v1)
- `TEST_RESULTS.md`: Verified test evidence with Git-based staleness detection
- `NEXT_PROMPT.md` : Ready-to-use resumption prompt for the next Codex turn

Safety invariants:
- Never fabricates test results; requires explicit positive passing counts (`passed > 0`).
- Never runs `git add`, `git commit`, or mutates Git history/index.
- Serializes the entire read-merge-render-write cycle per project using a thread +
  OS file lock so concurrent checkpoints never lose increments.
- Distinguishes first-time creation from corrupted/unreadable existing state: never
  overwrites existing handoff files when `state.json` cannot be read/parsed; writes
  isolated recovery snapshot files instead during emergency snapshots.
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .atomic_io import (
    AtomicWriteError,
    LockAlreadyHeldError,
    ProcessFileLock,
    atomic_write_json,
    atomic_write_text,
    read_json_with_retry,
)
from .models import GuardState, HandoffCompleteness, QuotaSnapshot, unix_to_iso

HANDOFF_DIR_NAME = ".handoff"
HANDOFF_SCHEMA_VERSION = 1

_THREAD_LOCKS_GUARD = threading.Lock()
_PROJECT_THREAD_LOCKS: dict[str, threading.RLock] = {}


def _get_project_thread_lock(handoff_dir: Path) -> threading.RLock:
    key = os.path.normcase(str(handoff_dir.resolve()))
    with _THREAD_LOCKS_GUARD:
        lock = _PROJECT_THREAD_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _PROJECT_THREAD_LOCKS[key] = lock
        return lock


class HandoffWriteError(OSError):
    """Raised when one or more .handoff/ files cannot be written atomically."""

    def __init__(self, message: str, failed_file: str | None = None) -> None:
        super().__init__(message)
        self.failed_file = failed_file


class HandoffStateReadError(OSError):
    """Raised when an existing .handoff/state.json exists but cannot be read or parsed."""

    def __init__(self, message: str, state_path: str | None = None) -> None:
        super().__init__(message)
        self.state_path = state_path


@dataclass(frozen=True)
class GitWorkspaceStatus:
    """Read-only snapshot of a project's Git repository state."""

    is_git_repo: bool
    branch: str | None = None
    head_commit: str | None = None
    head_commit_short: str | None = None
    is_dirty: bool = False
    staged_files: list[str] = field(default_factory=list)
    unstaged_files: list[str] = field(default_factory=list)
    untracked_files: list[str] = field(default_factory=list)
    error: str | None = None

    @property
    def all_changed_files(self) -> list[str]:
        return sorted(set(self.staged_files + self.unstaged_files + self.untracked_files))

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["dirty_file_count"] = len(self.all_changed_files)
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> GitWorkspaceStatus:
        return cls(
            is_git_repo=bool(data.get("is_git_repo", False)),
            branch=data.get("branch"),
            head_commit=data.get("head_commit"),
            head_commit_short=data.get("head_commit_short"),
            is_dirty=bool(data.get("is_dirty", False)),
            staged_files=[str(x) for x in data.get("staged_files", [])],
            unstaged_files=[str(x) for x in data.get("unstaged_files", [])],
            untracked_files=[str(x) for x in data.get("untracked_files", [])],
            error=data.get("error"),
        )


@dataclass(frozen=True)
class TestEvidenceRecord:
    """A verified test run recorded with its exact code state."""

    command: str
    executed_at: float
    executed_at_iso: str
    passed: int
    failed: int
    skipped: int
    exit_code: int | None = None
    failure_reason: str | None = None
    git_commit: str | None = None
    workspace_dirty: bool = False
    dirty_files_snapshot: list[str] = field(default_factory=list)
    notes: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TestEvidenceRecord:
        executed_at = float(data["executed_at"])
        return cls(
            command=str(data["command"]),
            executed_at=executed_at,
            executed_at_iso=str(data.get("executed_at_iso") or unix_to_iso(executed_at)),
            passed=int(data.get("passed", 0)),
            failed=int(data.get("failed", 0)),
            skipped=int(data.get("skipped", 0)),
            exit_code=int(data["exit_code"]) if data.get("exit_code") is not None else None,
            failure_reason=data.get("failure_reason"),
            git_commit=data.get("git_commit"),
            workspace_dirty=bool(data.get("workspace_dirty", False)),
            dirty_files_snapshot=[str(x) for x in data.get("dirty_files_snapshot", [])],
            notes=data.get("notes"),
        )


def _run_git(
    project_root: Path,
    args: list[str],
    timeout: float = 5.0,
) -> subprocess.CompletedProcess[str]:
    creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0
    return subprocess.run(
        ["git", *args],
        cwd=str(project_root),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
        check=False,
        creationflags=creationflags,
    )


def inspect_git_workspace(project_root: Path) -> GitWorkspaceStatus:
    """Inspect Git branch, HEAD commit, and working tree modifications read-only."""
    project_root = Path(project_root).resolve()
    try:
        inside = _run_git(project_root, ["rev-parse", "--is-inside-work-tree"])
    except (OSError, subprocess.TimeoutExpired) as exc:
        return GitWorkspaceStatus(is_git_repo=False, error=f"git_unavailable: {exc}")

    if inside.returncode != 0 or inside.stdout.strip().lower() != "true":
        return GitWorkspaceStatus(is_git_repo=False)

    branch_res = _run_git(project_root, ["rev-parse", "--abbrev-ref", "HEAD"])
    branch = branch_res.stdout.strip() if branch_res.returncode == 0 else None

    commit_res = _run_git(project_root, ["rev-parse", "HEAD"])
    head_commit = commit_res.stdout.strip() if commit_res.returncode == 0 else None
    head_short = head_commit[:12] if head_commit else None

    status_res = _run_git(project_root, ["status", "--porcelain=v1"])
    staged: list[str] = []
    unstaged: list[str] = []
    untracked: list[str] = []
    if status_res.returncode == 0:
        for line in status_res.stdout.splitlines():
            if len(line) < 4:
                continue
            x_flag = line[0]
            y_flag = line[1]
            rel_path = line[3:].strip()
            # Ignore .handoff/ itself when judging whether project code changed.
            if rel_path == HANDOFF_DIR_NAME or rel_path.startswith(f"{HANDOFF_DIR_NAME}/"):
                continue
            if x_flag == "?" and y_flag == "?":
                untracked.append(rel_path)
            else:
                if x_flag not in (" ", "?"):
                    staged.append(rel_path)
                if y_flag not in (" ", "?"):
                    unstaged.append(rel_path)

    is_dirty = bool(staged or unstaged or untracked)
    return GitWorkspaceStatus(
        is_git_repo=True,
        branch=branch,
        head_commit=head_commit,
        head_commit_short=head_short,
        is_dirty=is_dirty,
        staged_files=sorted(staged),
        unstaged_files=sorted(unstaged),
        untracked_files=sorted(untracked),
    )


def evaluate_test_validity(
    record: TestEvidenceRecord,
    current_git: GitWorkspaceStatus,
) -> tuple[bool, str]:
    """Determine whether recorded test evidence is still valid or must be re-run.

    Requires an explicit positive passing outcome (`passed > 0`, `failed == 0`,
    and `exit_code in (None, 0)`). Bare commands with `passed=0` and missing
    exit codes are never treated as valid passing evidence.
    """
    if record.failed > 0 or (record.exit_code is not None and record.exit_code != 0):
        return False, "previous run had failures; must re-run after fixing"

    if record.passed <= 0:
        return (
            False,
            "missing verified passing test count (passed=0); provide explicit test results or re-run",
        )

    if not current_git.is_git_repo:
        return False, "not a Git repo; cannot verify whether source files changed since test run"

    if record.git_commit is None or current_git.head_commit is None:
        return False, "missing Git commit metadata; cannot verify unchanged code"

    if record.git_commit != current_git.head_commit:
        return (
            False,
            f"HEAD commit changed ({record.git_commit[:10]} -> {current_git.head_commit[:10]})",
        )

    current_changed = current_git.all_changed_files
    recorded_changed = sorted(set(record.dirty_files_snapshot))
    if current_git.is_dirty != record.workspace_dirty or current_changed != recorded_changed:
        return (
            False,
            "working tree modified files changed since test run",
        )

    if current_git.is_dirty:
        return (
            False,
            "workspace has uncommitted edits (contents may have changed after test run); re-verify affected tests",
        )

    return True, "clean Git HEAD matches verified passing run"


def _quota_summary_dict(
    snapshot: QuotaSnapshot | None,
    guard_state: GuardState | None,
) -> dict[str, Any]:
    if snapshot is None:
        return {
            "state": guard_state.value if guard_state else GuardState.UNKNOWN.value,
            "status": "UNKNOWN",
            "effective_remaining_percent": None,
            "limiting_pool_id": None,
            "limiting_window": None,
            "limiting_resets_at_iso": None,
            "queried_at_iso": None,
            "is_stale": False,
            "source": "unavailable",
            "failure_reason": "no_quota_snapshot_supplied",
        }
    return {
        "state": guard_state.value if guard_state else GuardState.UNKNOWN.value,
        "status": snapshot.status.value,
        "effective_remaining_percent": snapshot.effective_remaining_percent,
        "limiting_pool_id": snapshot.limiting_pool_id,
        "limiting_window": snapshot.limiting_window,
        "limiting_resets_at_iso": snapshot.limiting_resets_at_iso,
        "queried_at_iso": snapshot.queried_at_iso,
        "is_stale": snapshot.is_stale,
        "source": snapshot.source,
        "failure_reason": snapshot.failure_reason,
    }


def _dedupe_preserve_order(items: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        clean = item.strip()
        if clean and clean not in seen:
            seen.add(clean)
            out.append(clean)
    return out


class HandoffManager:
    """Manages incremental `.handoff/` updates and degraded snapshots for a project."""

    def __init__(self, project_root: str | Path) -> None:
        self.project_root = Path(project_root).resolve()
        self.handoff_dir = self.project_root / HANDOFF_DIR_NAME
        self.state_path = self.handoff_dir / "state.json"
        self.handoff_md_path = self.handoff_dir / "HANDOFF.md"
        self.test_results_md_path = self.handoff_dir / "TEST_RESULTS.md"
        self.next_prompt_md_path = self.handoff_dir / "NEXT_PROMPT.md"
        self.recovery_json_path = self.handoff_dir / "RECOVERY_SNAPSHOT.json"
        self.recovery_md_path = self.handoff_dir / "RECOVERY_SNAPSHOT.md"
        self.lock_path = self.handoff_dir / ".handoff.lock"

    @contextmanager
    def _project_write_lock(self, *, timeout_seconds: float = 10.0) -> Iterator[None]:
        """Serialize the entire read-merge-render-write transaction per project."""
        thread_lock = _get_project_thread_lock(self.handoff_dir)
        acquired_thread = thread_lock.acquire(timeout=timeout_seconds)
        if not acquired_thread:
            raise HandoffWriteError(
                f"Timed out waiting for in-process handoff lock for {self.handoff_dir}",
                failed_file=str(self.lock_path),
            )
        file_lock = ProcessFileLock(self.lock_path, write_metadata=False)
        try:
            try:
                file_lock.acquire_blocking(timeout_seconds=timeout_seconds)
            except (LockAlreadyHeldError, OSError) as exc:
                raise HandoffWriteError(
                    f"Failed to acquire project handoff lock {self.lock_path}: {exc}",
                    failed_file=str(self.lock_path),
                ) from exc
            try:
                yield
            finally:
                file_lock.release()
        finally:
            thread_lock.release()

    def load_state_strict(self) -> dict[str, Any] | None:
        """Read and validate `state.json`, distinguishing missing (None) from corrupt/invalid.

        Catches OSError, UnicodeDecodeError, JSONDecodeError, and structurally invalid
        JSON objects (such as `{}` or unsupported schema versions) and raises
        `HandoffStateReadError` so callers never silently overwrite recoverable artifacts.
        """
        if not self.state_path.exists():
            return None
        try:
            data = read_json_with_retry(self.state_path)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HandoffStateReadError(
                f"Existing handoff state {self.state_path} could not be read or parsed: {exc}",
                state_path=str(self.state_path),
            ) from exc
        if not isinstance(data, dict):
            raise HandoffStateReadError(
                f"Existing handoff state {self.state_path} does not contain a JSON object",
                state_path=str(self.state_path),
            )
        self._validate_state_schema(data)
        return data

    def _validate_state_schema(self, data: dict[str, Any]) -> None:
        schema_ver = data.get("schema_version")
        if isinstance(schema_ver, bool) or schema_ver != HANDOFF_SCHEMA_VERSION:
            raise HandoffStateReadError(
                f"Existing handoff state {self.state_path} has missing or unsupported "
                f"schema_version={schema_ver!r} (expected {HANDOFF_SCHEMA_VERSION})",
                state_path=str(self.state_path),
            )

        project_id = data.get("project_id")
        if not isinstance(project_id, str) or not project_id.strip():
            raise HandoffStateReadError(
                f"Existing handoff state {self.state_path} is missing a valid project_id",
                state_path=str(self.state_path),
            )

        for req_str_key in ("project_goal", "current_phase", "current_task"):
            if req_str_key not in data or not isinstance(data[req_str_key], str):
                raise HandoffStateReadError(
                    f"Existing handoff state {self.state_path} is missing required string field "
                    f"{req_str_key!r}",
                    state_path=str(self.state_path),
                )

        updated_at = data.get("updated_at")
        if isinstance(updated_at, bool) or not isinstance(updated_at, (int, float)):
            raise HandoffStateReadError(
                f"Existing handoff state {self.state_path} is missing a valid updated_at timestamp",
                state_path=str(self.state_path),
            )

        valid_completeness = {c.value for c in HandoffCompleteness}
        completeness = data.get("handoff_completeness")
        if not isinstance(completeness, str) or completeness not in valid_completeness:
            raise HandoffStateReadError(
                f"Existing handoff state {self.state_path} has invalid "
                f"handoff_completeness={completeness!r}",
                state_path=str(self.state_path),
            )

        # Require every v1 list field to be PRESENT (distinguishing missing keys from explicit []).
        for str_list_key in (
            "completed_tasks",
            "pending_tasks",
            "design_decisions",
            "known_issues",
            "blockers",
            "failed_attempts",
            "next_priorities",
        ):
            if str_list_key not in data or not isinstance(data[str_list_key], list):
                raise HandoffStateReadError(
                    f"Existing handoff state {self.state_path} is missing required list field "
                    f"{str_list_key!r}",
                    state_path=str(self.state_path),
                )
            if not all(isinstance(item, str) for item in data[str_list_key]):
                raise HandoffStateReadError(
                    f"Existing handoff state {self.state_path} field {str_list_key!r} must contain "
                    "only strings",
                    state_path=str(self.state_path),
                )

        if "test_records" not in data or not isinstance(data["test_records"], list):
            raise HandoffStateReadError(
                f"Existing handoff state {self.state_path} is missing required list field 'test_records'",
                state_path=str(self.state_path),
            )
        for idx, rec in enumerate(data["test_records"]):
            if not isinstance(rec, dict):
                raise HandoffStateReadError(
                    f"Existing handoff state {self.state_path} test_records[{idx}] must be an object",
                    state_path=str(self.state_path),
                )
            cmd = rec.get("command")
            if not isinstance(cmd, str) or not cmd.strip():
                raise HandoffStateReadError(
                    f"Existing handoff state {self.state_path} test_records[{idx}].command is invalid",
                    state_path=str(self.state_path),
                )
            exec_at = rec.get("executed_at")
            if isinstance(exec_at, bool) or not isinstance(exec_at, (int, float)):
                raise HandoffStateReadError(
                    f"Existing handoff state {self.state_path} test_records[{idx}].executed_at is invalid",
                    state_path=str(self.state_path),
                )
            for count_key in ("passed", "failed", "skipped"):
                cval = rec.get(count_key)
                if isinstance(cval, bool) or not isinstance(cval, int) or cval < 0:
                    raise HandoffStateReadError(
                        f"Existing handoff state {self.state_path} "
                        f"test_records[{idx}].{count_key} is invalid",
                        state_path=str(self.state_path),
                    )
            exit_code = rec.get("exit_code")
            if exit_code is not None and (isinstance(exit_code, bool) or not isinstance(exit_code, int)):
                raise HandoffStateReadError(
                    f"Existing handoff state {self.state_path} test_records[{idx}].exit_code is invalid",
                    state_path=str(self.state_path),
                )
            if "dirty_files_snapshot" in rec:
                dfs = rec["dirty_files_snapshot"]
                if not isinstance(dfs, list) or not all(isinstance(x, str) for x in dfs):
                    raise HandoffStateReadError(
                        f"Existing handoff state {self.state_path} "
                        f"test_records[{idx}].dirty_files_snapshot must be a list of strings",
                        state_path=str(self.state_path),
                    )
            if "workspace_dirty" in rec and not isinstance(rec["workspace_dirty"], bool):
                raise HandoffStateReadError(
                    f"Existing handoff state {self.state_path} "
                    f"test_records[{idx}].workspace_dirty must be a boolean",
                    state_path=str(self.state_path),
                )
            if "executed_at_iso" in rec and not isinstance(rec["executed_at_iso"], str):
                raise HandoffStateReadError(
                    f"Existing handoff state {self.state_path} "
                    f"test_records[{idx}].executed_at_iso must be a string",
                    state_path=str(self.state_path),
                )
            for opt_str_key in ("git_commit", "failure_reason", "notes"):
                if opt_str_key in rec and rec[opt_str_key] is not None and not isinstance(rec[opt_str_key], str):
                    raise HandoffStateReadError(
                        f"Existing handoff state {self.state_path} "
                        f"test_records[{idx}].{opt_str_key} must be a string or null",
                        state_path=str(self.state_path),
                    )

        for dict_key in ("git", "quota"):
            if dict_key not in data or not isinstance(data[dict_key], dict):
                raise HandoffStateReadError(
                    f"Existing handoff state {self.state_path} is missing required object field "
                    f"{dict_key!r}",
                    state_path=str(self.state_path),
                )

    def _load_existing_state_for_write(self) -> dict[str, Any]:
        """Shared write-guard for BOTH `save_checkpoint` and `create_safety_snapshot`.

        Raises `HandoffStateReadError` if:
        - `state.json` exists but cannot be decoded, parsed, or fails schema validation, OR
        - `state.json` is missing while recoverable handoff Markdown artifacts still exist.
        """
        existing = self.load_state_strict()
        if existing is None and self._existing_markdown_artifacts():
            names = ", ".join(p.name for p in self._existing_markdown_artifacts())
            raise HandoffStateReadError(
                f"state.json is missing while existing handoff Markdown files ({names}) are "
                "present; refusing to overwrite recoverable handoff artifacts.",
                state_path=str(self.state_path),
            )
        return existing or {}

    def load_state(self) -> dict[str, Any] | None:
        """Backward-compatible helper returning parsed state or None if absent/unreadable."""
        try:
            return self.load_state_strict()
        except HandoffStateReadError:
            return None

    def _existing_markdown_artifacts(self) -> list[Path]:
        return [
            p
            for p in (
                self.handoff_md_path,
                self.test_results_md_path,
                self.next_prompt_md_path,
            )
            if p.exists()
        ]

    def get_status(self) -> dict[str, Any]:
        """Return handoff completeness, Git drift, and per-test validity for resumption."""
        current_git = inspect_git_workspace(self.project_root)
        files_present = {
            "HANDOFF.md": self.handoff_md_path.exists(),
            "state.json": self.state_path.exists(),
            "TEST_RESULTS.md": self.test_results_md_path.exists(),
            "NEXT_PROMPT.md": self.next_prompt_md_path.exists(),
            "RECOVERY_SNAPSHOT.json": self.recovery_json_path.exists(),
        }

        try:
            existing = self.load_state_strict()
        except HandoffStateReadError as exc:
            return {
                "exists": True,
                "state_corrupted": True,
                "state_read_error": str(exc),
                "project_root": str(self.project_root),
                "handoff_dir": str(self.handoff_dir),
                "files_present": files_present,
                "handoff_completeness": "corrupted",
                "current_git": current_git.to_dict(),
                "test_evidence_summary": {
                    "total_records": 0,
                    "valid_records": 0,
                    "needs_rerun": 0,
                    "records": [],
                },
            }

        if existing is None:
            has_md = any(
                files_present[k]
                for k in ("HANDOFF.md", "TEST_RESULTS.md", "NEXT_PROMPT.md")
            )
            return {
                "exists": has_md,
                "state_corrupted": has_md,
                "state_read_error": (
                    "state.json is missing while existing handoff Markdown artifacts are present"
                    if has_md
                    else None
                ),
                "project_root": str(self.project_root),
                "handoff_dir": str(self.handoff_dir),
                "files_present": files_present,
                "handoff_completeness": "corrupted" if has_md else None,
                "current_git": current_git.to_dict(),
                "test_evidence_summary": {
                    "total_records": 0,
                    "valid_records": 0,
                    "needs_rerun": 0,
                    "records": [],
                },
            }

        raw_tests = existing.get("test_records") or []
        evaluated_records: list[dict[str, Any]] = []
        valid_count = 0
        rerun_count = 0
        for item in raw_tests:
            if not isinstance(item, dict):
                continue
            try:
                rec = TestEvidenceRecord.from_dict(item)
            except (KeyError, TypeError, ValueError):
                continue
            is_valid, validity_reason = evaluate_test_validity(rec, current_git)
            if is_valid:
                valid_count += 1
            else:
                rerun_count += 1
            evaluated_records.append(
                {
                    "command": rec.command,
                    "executed_at_iso": rec.executed_at_iso,
                    "passed": rec.passed,
                    "failed": rec.failed,
                    "skipped": rec.skipped,
                    "is_valid": is_valid,
                    "validity_reason": validity_reason,
                }
            )

        return {
            "exists": True,
            "state_corrupted": False,
            "state_read_error": None,
            "project_root": str(self.project_root),
            "handoff_dir": str(self.handoff_dir),
            "files_present": files_present,
            "project_id": existing.get("project_id"),
            "current_phase": existing.get("current_phase"),
            "current_task": existing.get("current_task"),
            "updated_at_iso": existing.get("updated_at_iso"),
            "handoff_completeness": existing.get("handoff_completeness"),
            "completeness_note": existing.get("completeness_note"),
            "quota_at_handoff": existing.get("quota"),
            "completed_tasks": existing.get("completed_tasks", []),
            "pending_tasks": existing.get("pending_tasks", []),
            "blockers": existing.get("blockers", []),
            "next_priorities": existing.get("next_priorities", []),
            "recorded_git": existing.get("git"),
            "current_git": current_git.to_dict(),
            "test_evidence_summary": {
                "total_records": len(evaluated_records),
                "valid_records": valid_count,
                "needs_rerun": rerun_count,
                "records": evaluated_records,
            },
        }

    def save_checkpoint(
        self,
        *,
        project_id: str | None = None,
        project_goal: str | None = None,
        current_phase: str | None = None,
        current_task: str | None = None,
        completed_tasks: list[str] | None = None,
        add_completed_tasks: list[str] | None = None,
        pending_tasks: list[str] | None = None,
        design_decisions: list[str] | None = None,
        add_design_decisions: list[str] | None = None,
        known_issues: list[str] | None = None,
        blockers: list[str] | None = None,
        failed_attempts: list[str] | None = None,
        next_priorities: list[str] | None = None,
        test_record: TestEvidenceRecord | None = None,
        quota_snapshot: QuotaSnapshot | None = None,
        guard_state: GuardState | None = None,
        completeness: HandoffCompleteness = HandoffCompleteness.PARTIAL,
        completeness_note: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Incrementally update state.json and re-render all .handoff/ markdown artifacts.

        Serialized per project so concurrent checkpoints never overwrite each other's
        increments. Raises `HandoffStateReadError` without touching existing files if
        an existing `state.json` cannot be read or parsed.
        """
        with self._project_write_lock():
            prev = self._load_existing_state_for_write()
            return self._merge_and_write_checkpoint(
                prev=prev,
                project_id=project_id,
                project_goal=project_goal,
                current_phase=current_phase,
                current_task=current_task,
                completed_tasks=completed_tasks,
                add_completed_tasks=add_completed_tasks,
                pending_tasks=pending_tasks,
                design_decisions=design_decisions,
                add_design_decisions=add_design_decisions,
                known_issues=known_issues,
                blockers=blockers,
                failed_attempts=failed_attempts,
                next_priorities=next_priorities,
                test_record=test_record,
                quota_snapshot=quota_snapshot,
                guard_state=guard_state,
                completeness=completeness,
                completeness_note=completeness_note,
                now=now,
            )

    def _merge_and_write_checkpoint(
        self,
        *,
        prev: dict[str, Any],
        project_id: str | None,
        project_goal: str | None,
        current_phase: str | None,
        current_task: str | None,
        completed_tasks: list[str] | None,
        add_completed_tasks: list[str] | None,
        pending_tasks: list[str] | None,
        design_decisions: list[str] | None,
        add_design_decisions: list[str] | None,
        known_issues: list[str] | None,
        blockers: list[str] | None,
        failed_attempts: list[str] | None,
        next_priorities: list[str] | None,
        test_record: TestEvidenceRecord | None,
        quota_snapshot: QuotaSnapshot | None,
        guard_state: GuardState | None,
        completeness: HandoffCompleteness,
        completeness_note: str | None,
        now: float | None,
    ) -> dict[str, Any]:
        ts = time.time() if now is None else float(now)
        ts_iso = unix_to_iso(ts) or ""
        git_status = inspect_git_workspace(self.project_root)

        resolved_project_id = project_id or prev.get("project_id") or self.project_root.name
        resolved_goal = project_goal if project_goal is not None else prev.get("project_goal", "")
        resolved_phase = (
            current_phase if current_phase is not None else prev.get("current_phase", "unspecified")
        )
        resolved_task = (
            current_task if current_task is not None else prev.get("current_task", "")
        )

        if completed_tasks is not None:
            merged_completed = _dedupe_preserve_order(completed_tasks)
        else:
            merged_completed = _dedupe_preserve_order(
                list(prev.get("completed_tasks", [])) + list(add_completed_tasks or [])
            )

        if pending_tasks is not None:
            merged_pending = _dedupe_preserve_order(pending_tasks)
        else:
            merged_pending = [
                t for t in prev.get("pending_tasks", []) if t not in set(merged_completed)
            ]

        if design_decisions is not None:
            merged_decisions = _dedupe_preserve_order(design_decisions)
        else:
            merged_decisions = _dedupe_preserve_order(
                list(prev.get("design_decisions", [])) + list(add_design_decisions or [])
            )

        merged_issues = (
            _dedupe_preserve_order(known_issues)
            if known_issues is not None
            else list(prev.get("known_issues", []))
        )
        merged_blockers = (
            _dedupe_preserve_order(blockers)
            if blockers is not None
            else list(prev.get("blockers", []))
        )
        merged_failed = (
            _dedupe_preserve_order(failed_attempts)
            if failed_attempts is not None
            else list(prev.get("failed_attempts", []))
        )
        merged_priorities = (
            _dedupe_preserve_order(next_priorities)
            if next_priorities is not None
            else list(prev.get("next_priorities", []))
        )

        existing_tests = list(prev.get("test_records", []))
        if test_record is not None:
            if not isinstance(test_record.command, str) or not test_record.command.strip():
                raise ValueError("test_record.command must be a non-empty string")
            for cname, cval in (
                ("passed", test_record.passed),
                ("failed", test_record.failed),
                ("skipped", test_record.skipped),
            ):
                if isinstance(cval, bool) or not isinstance(cval, int) or cval < 0:
                    raise ValueError(f"test_record.{cname} must be a non-negative integer, got {cval!r}")
            stamped_record = TestEvidenceRecord(
                command=test_record.command,
                executed_at=test_record.executed_at,
                executed_at_iso=test_record.executed_at_iso,
                passed=test_record.passed,
                failed=test_record.failed,
                skipped=test_record.skipped,
                exit_code=test_record.exit_code,
                failure_reason=test_record.failure_reason,
                git_commit=test_record.git_commit or git_status.head_commit,
                workspace_dirty=(
                    test_record.workspace_dirty
                    if test_record.git_commit is not None
                    else git_status.is_dirty
                ),
                dirty_files_snapshot=(
                    list(test_record.dirty_files_snapshot)
                    if test_record.dirty_files_snapshot
                    else git_status.all_changed_files
                ),
                notes=test_record.notes,
            )
            existing_tests.append(stamped_record.to_dict())

        note = completeness_note
        if note is None:
            if completeness == HandoffCompleteness.COMPLETE:
                note = "Semantic handoff report and machine state updated completely."
            elif completeness == HandoffCompleteness.SNAPSHOT_ONLY:
                note = (
                    "Semantic handoff report is INCOMPLETE (snapshot_only): generated by local "
                    "script without model reasoning; contains live Git state, quota snapshot, "
                    "and previously recorded tasks/tests."
                )
            else:
                note = "Incremental checkpoint saved during active work."

        state_doc: dict[str, Any] = {
            "schema_version": HANDOFF_SCHEMA_VERSION,
            "project_id": resolved_project_id,
            "project_root": str(self.project_root),
            "project_goal": resolved_goal,
            "current_phase": resolved_phase,
            "current_task": resolved_task,
            "updated_at": ts,
            "updated_at_iso": ts_iso,
            "git": git_status.to_dict(),
            "quota": _quota_summary_dict(quota_snapshot, guard_state),
            "completed_tasks": merged_completed,
            "pending_tasks": merged_pending,
            "design_decisions": merged_decisions,
            "known_issues": merged_issues,
            "blockers": merged_blockers,
            "failed_attempts": merged_failed,
            "next_priorities": merged_priorities,
            "test_records": existing_tests,
            "handoff_completeness": completeness.value,
            "completeness_note": note,
        }

        handoff_md = self._render_handoff_md(state_doc)
        test_results_md = self._render_test_results_md(state_doc, git_status)
        next_prompt_md = self._render_next_prompt_md(state_doc, git_status)

        self._write_all_files(state_doc, handoff_md, test_results_md, next_prompt_md)
        return state_doc

    def create_safety_snapshot(
        self,
        *,
        quota_snapshot: QuotaSnapshot | None = None,
        guard_state: GuardState | None = None,
        reason: str = "Local zero-LLM safety snapshot triggered.",
        now: float | None = None,
    ) -> dict[str, Any]:
        """Persist Git state, quota snapshot, and existing records without any LLM calls.

        If existing `state.json` is unreadable/corrupted (or if existing handoff Markdown
        files exist without `state.json`), preserves ALL existing `.handoff/` files untouched
        and writes isolated recovery artifacts (`RECOVERY_SNAPSHOT.json` / `.md`) instead.
        """
        with self._project_write_lock():
            try:
                prev = self._load_existing_state_for_write()
            except HandoffStateReadError as exc:
                return self._write_isolated_recovery_snapshot(
                    quota_snapshot=quota_snapshot,
                    guard_state=guard_state,
                    reason=reason,
                    existing_state_error=str(exc),
                    now=now,
                )

            note = (
                f"Semantic handoff report is INCOMPLETE (snapshot_only): {reason} "
                "Inspect `git status` and `git diff` before resuming work."
            )
            return self._merge_and_write_checkpoint(
                prev=prev,
                project_id=None,
                project_goal=None,
                current_phase=None,
                current_task=None,
                completed_tasks=None,
                add_completed_tasks=None,
                pending_tasks=None,
                design_decisions=None,
                add_design_decisions=None,
                known_issues=None,
                blockers=None,
                failed_attempts=None,
                next_priorities=None,
                test_record=None,
                quota_snapshot=quota_snapshot,
                guard_state=guard_state,
                completeness=HandoffCompleteness.SNAPSHOT_ONLY,
                completeness_note=note,
                now=now,
            )

    def _write_isolated_recovery_snapshot(
        self,
        *,
        quota_snapshot: QuotaSnapshot | None,
        guard_state: GuardState | None,
        reason: str,
        existing_state_error: str,
        now: float | None,
    ) -> dict[str, Any]:
        ts = time.time() if now is None else float(now)
        ts_iso = unix_to_iso(ts) or ""
        git_status = inspect_git_workspace(self.project_root)
        quota_dict = _quota_summary_dict(quota_snapshot, guard_state)

        recovery_doc: dict[str, Any] = {
            "schema_version": HANDOFF_SCHEMA_VERSION,
            "recovery_mode": True,
            "preserved_existing_files": True,
            "existing_state_error": existing_state_error,
            "project_id": self.project_root.name,
            "project_root": str(self.project_root),
            "updated_at": ts,
            "updated_at_iso": ts_iso,
            "git": git_status.to_dict(),
            "quota": quota_dict,
            "handoff_completeness": HandoffCompleteness.SNAPSHOT_ONLY.value,
            "completeness_note": (
                f"Isolated recovery snapshot written because existing handoff state could not be "
                f"loaded safely ({existing_state_error}). Existing .handoff/ files were preserved "
                f"untouched. Trigger reason: {reason}"
            ),
            "recovery_files": [
                str(self.recovery_json_path),
                str(self.recovery_md_path),
            ],
        }

        recovery_md = (
            f"# Isolated Recovery Snapshot: {self.project_root.name}\n\n"
            f"> **[EXISTING HANDOFF FILES PRESERVED — RECOVERY SNAPSHOT ONLY]**  \n"
            f"> Existing `.handoff/state.json` could not be parsed/loaded safely, so original "
            f"`HANDOFF.md`, `TEST_RESULTS.md`, `NEXT_PROMPT.md`, and `state.json` were left untouched.\n\n"
            f"- **Updated At**: `{ts_iso}`\n"
            f"- **Existing State Error**: `{existing_state_error}`\n"
            f"- **Trigger Reason**: {reason}\n"
            f"- **Git Branch / HEAD**: `{git_status.branch or 'n/a'}` @ "
            f"`{git_status.head_commit_short or 'n/a'}` (dirty=`{git_status.is_dirty}`)\n"
            f"- **Quota State**: `{quota_dict['state']}` (status=`{quota_dict['status']}`, "
            f"remaining=`{quota_dict['effective_remaining_percent']}`)\n\n"
            f"## Next Recovery Steps\n\n"
            f"1. Inspect the preserved `.handoff/HANDOFF.md` and repair `.handoff/state.json`.\n"
            f"2. Run `git status` and `git diff` to review uncommitted changes.\n"
        )

        for target, content, is_json in (
            (self.recovery_json_path, recovery_doc, True),
            (self.recovery_md_path, recovery_md, False),
        ):
            try:
                if is_json:
                    atomic_write_json(target, content)
                else:
                    assert isinstance(content, str)
                    atomic_write_text(target, content)
            except (AtomicWriteError, OSError) as exc:
                raise HandoffWriteError(
                    f"Failed to write recovery snapshot {target}: {exc}",
                    failed_file=str(target),
                ) from exc

        return recovery_doc

    def _write_all_files(
        self,
        state_doc: dict[str, Any],
        handoff_md: str,
        test_results_md: str,
        next_prompt_md: str,
    ) -> None:
        writes: list[tuple[Path, str | dict[str, Any], bool]] = [
            (self.state_path, state_doc, True),
            (self.handoff_md_path, handoff_md, False),
            (self.test_results_md_path, test_results_md, False),
            (self.next_prompt_md_path, next_prompt_md, False),
        ]
        for target_path, content, is_json in writes:
            try:
                if is_json:
                    atomic_write_json(target_path, content)
                else:
                    assert isinstance(content, str)
                    atomic_write_text(target_path, content)
            except (AtomicWriteError, OSError) as exc:
                raise HandoffWriteError(
                    f"Failed to write handoff artifact {target_path}: {exc}",
                    failed_file=str(target_path),
                ) from exc

    @staticmethod
    def _format_bullets(items: list[str], empty_text: str = "_None recorded._") -> str:
        if not items:
            return empty_text
        return "\n".join(f"- {item}" for item in items)

    def _render_handoff_md(self, state: dict[str, Any]) -> str:
        completeness = state.get("handoff_completeness", "partial")
        git = state.get("git") or {}
        quota = state.get("quota") or {}

        warning_banner = ""
        if completeness == HandoffCompleteness.SNAPSHOT_ONLY.value:
            warning_banner = (
                "> **[INCOMPLETE SEMANTIC HANDOFF — SNAPSHOT ONLY]**  \n"
                f"> {state.get('completeness_note', '')}\n\n"
            )

        git_line = (
            f"Branch `{git.get('branch') or 'unknown'}` @ `{git.get('head_commit_short') or 'none'}` "
            f"({'DIRTY: ' + str(git.get('dirty_file_count', 0)) + ' changed file(s)' if git.get('is_dirty') else 'clean'})"
            if git.get("is_git_repo")
            else "Not a Git repository"
        )

        rem = quota.get("effective_remaining_percent")
        rem_str = f"{rem:.1f}%" if isinstance(rem, (int, float)) else "UNKNOWN"
        quota_line = (
            f"State `{quota.get('state', 'UNKNOWN')}` | Status `{quota.get('status', 'UNKNOWN')}` | "
            f"Remaining `{rem_str}` | Pool `{quota.get('limiting_pool_id') or 'n/a'}` "
            f"(`{quota.get('limiting_window') or 'n/a'}`) | Queried `{quota.get('queried_at_iso') or 'n/a'}`"
        )

        changed_files = sorted(
            set(
                list(git.get("staged_files") or [])
                + list(git.get("unstaged_files") or [])
                + list(git.get("untracked_files") or [])
            )
        )
        dirty_section = ""
        if changed_files:
            dirty_section = (
                "\n## Uncommitted Workspace Files (Read-Only Snapshot)\n\n"
                + self._format_bullets([f"`{p}`" for p in changed_files])
                + "\n"
            )

        return (
            f"# Project Handoff: {state.get('project_id', 'unknown')}\n\n"
            f"{warning_banner}"
            f"- **Updated At**: `{state.get('updated_at_iso')}`\n"
            f"- **Handoff Completeness**: `{completeness}`\n"
            f"- **Git Status**: {git_line}\n"
            f"- **Quota Snapshot**: {quota_line}\n\n"
            f"## Current Project Goal\n\n"
            f"{state.get('project_goal') or '_Not specified yet._'}\n\n"
            f"## Current Development Phase & Active Task\n\n"
            f"- **Phase**: {state.get('current_phase') or 'unspecified'}\n"
            f"- **Active Task**: {state.get('current_task') or '_None recorded._'}\n\n"
            f"## Completed Work\n\n"
            f"{self._format_bullets(state.get('completed_tasks') or [])}\n\n"
            f"## Remaining Work\n\n"
            f"{self._format_bullets(state.get('pending_tasks') or [])}\n\n"
            f"## Key Design Decisions & Rationale\n\n"
            f"{self._format_bullets(state.get('design_decisions') or [])}\n\n"
            f"## Known Issues\n\n"
            f"{self._format_bullets(state.get('known_issues') or [])}\n\n"
            f"## Blockers\n\n"
            f"{self._format_bullets(state.get('blockers') or [])}\n\n"
            f"## Attempted But Failed Approaches\n\n"
            f"{self._format_bullets(state.get('failed_attempts') or [])}\n\n"
            f"## Next Task Priorities\n\n"
            f"{self._format_bullets(state.get('next_priorities') or [])}\n"
            f"{dirty_section}"
        )

    def _render_test_results_md(
        self,
        state: dict[str, Any],
        current_git: GitWorkspaceStatus,
    ) -> str:
        records = state.get("test_records") or []
        lines = [
            f"# Verified Test Results: {state.get('project_id', 'unknown')}",
            "",
            f"- **Updated At**: `{state.get('updated_at_iso')}`",
            f"- **Current Git HEAD**: `{current_git.head_commit or 'n/a'}` "
            f"({'dirty' if current_git.is_dirty else 'clean'})",
            "- **Policy**: Do NOT fabricate test results. Do NOT re-run tests marked `VALID_EVIDENCE` "
            "unless relevant code, dependencies, or environment have changed.",
            "",
        ]
        if not records:
            lines.append("_No verified test executions recorded yet._")
            lines.append("")
            return "\n".join(lines)

        rerun_list: list[str] = []
        valid_list: list[str] = []

        lines.append("## Recorded Test Runs")
        lines.append("")
        for idx, item in enumerate(records, start=1):
            rec = TestEvidenceRecord.from_dict(item)
            is_valid, reason = evaluate_test_validity(rec, current_git)
            verdict = "VALID_EVIDENCE" if is_valid else "NEEDS_RERUN"
            if is_valid:
                valid_list.append(f"`{rec.command}` ({rec.passed} passed, {rec.skipped} skipped)")
            else:
                rerun_list.append(f"`{rec.command}` — {reason}")

            lines.extend(
                [
                    f"### {idx}. `{rec.command}` [{verdict}]",
                    f"- **Executed At**: `{rec.executed_at_iso}`",
                    f"- **Counts**: passed=`{rec.passed}`, failed=`{rec.failed}`, skipped=`{rec.skipped}`"
                    + (f", exit_code=`{rec.exit_code}`" if rec.exit_code is not None else ""),
                    f"- **Code Version**: commit=`{rec.git_commit or 'n/a'}`, "
                    f"workspace_dirty=`{rec.workspace_dirty}`",
                    f"- **Failure Reason**: {rec.failure_reason or '_None_'}",
                    f"- **Evidence Status**: `{verdict}` ({reason})",
                ]
            )
            if rec.notes:
                lines.append(f"- **Notes**: {rec.notes}")
            lines.append("")

        lines.append("## Re-run Guidance")
        lines.append("")
        lines.append("### Valid (Skip Unless Affected Files Change)")
        lines.append(self._format_bullets(valid_list, "_None._"))
        lines.append("")
        lines.append("### Must Re-run")
        lines.append(self._format_bullets(rerun_list, "_None._"))
        lines.append("")
        return "\n".join(lines)

    def _render_next_prompt_md(
        self,
        state: dict[str, Any],
        current_git: GitWorkspaceStatus,
    ) -> str:
        completeness = state.get("handoff_completeness", "partial")
        priorities = state.get("next_priorities") or state.get("pending_tasks") or []
        blockers = state.get("blockers") or []

        incomplete_notice = ""
        if completeness == HandoffCompleteness.SNAPSHOT_ONLY.value:
            incomplete_notice = (
                "IMPORTANT: The previous turn ended with a `snapshot_only` handoff (incomplete semantic notes). "
                "Before making changes, inspect `git status` and `git diff` to verify partially completed work.\n\n"
            )

        priority_block = (
            "\n".join(f"{i}. {item}" for i, item in enumerate(priorities, start=1))
            if priorities
            else "1. Review `.handoff/HANDOFF.md` and confirm the next engineering milestone."
        )

        blocker_block = (
            "\n".join(f"- {b}" for b in blockers) if blockers else "- None recorded."
        )

        return (
            f"# Next Session Prompt ({state.get('project_id', 'unknown')})\n\n"
            f"Resume engineering work on **{state.get('project_id', 'unknown')}** without re-reading the full previous conversation.\n\n"
            f"{incomplete_notice}"
            f"## 1. Read Handoff Context First\n"
            f"1. Read `.handoff/HANDOFF.md` (goals, decisions, completed/remaining work, failed attempts).\n"
            f"2. Read `.handoff/state.json` (canonical state, Git commit `{current_git.head_commit_short or 'n/a'}`, branch `{current_git.branch or 'n/a'}`).\n"
            f"3. Read `.handoff/TEST_RESULTS.md` and do NOT re-run tests already marked `VALID_EVIDENCE` unless you modify affected code.\n\n"
            f"## 2. Quota Guard Protocol\n"
            f"- Before starting a new phase or high-cost task, call `get_execution_policy` (MCP) or run `quota-guard check`.\n"
            f"- Follow `NORMAL` / `WARNING` / `DRAINING` / `STOP` / `UNKNOWN` / `STALE` constraints.\n"
            f"- Update `.handoff/` incrementally via `save_checkpoint` (or `quota-guard handoff`) at milestones and whenever entering `WARNING` or `DRAINING`.\n\n"
            f"## 3. Current Phase & Immediate Priorities\n"
            f"- **Current Phase**: {state.get('current_phase') or 'unspecified'}\n"
            f"- **Active Task**: {state.get('current_task') or 'Resume top priority item below'}\n\n"
            f"### Priority Order\n"
            f"{priority_block}\n\n"
            f"### Active Blockers to Keep in Mind\n"
            f"{blocker_block}\n"
        )
