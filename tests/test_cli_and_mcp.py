"""Phase 5 synthetic integration tests: CLI exit codes, doctor, snapshot, handoff, and MCP server."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

from codex_quota_guard.cli import main as cli_main
from codex_quota_guard.config import GuardConfig
from codex_quota_guard.mcp_server import QuotaGuardMcpServer
from codex_quota_guard.monitor import QuotaMonitor


def make_raw(used_percent: int) -> dict[str, Any]:
    return {
        "rateLimitsByLimitId": {
            "codex": {
                "limitId": "codex",
                "limitName": "Codex Standard",
                "primary": {
                    "usedPercent": used_percent,
                    "windowDurationMins": 300,
                    "resetsAt": 1800000000,
                },
                "secondary": {
                    "usedPercent": 15,
                    "windowDurationMins": 10080,
                    "resetsAt": 1800500000,
                },
                "rateLimitReachedType": "rate_limit_reached" if used_percent >= 100 else None,
            }
        }
    }


def seed_cache(state_dir: Path, used_percent: int, now: float | None = None) -> None:
    cfg = GuardConfig(state_dir=state_dir)

    class _FakeClient:
        is_running = True

        def start(self) -> dict[str, Any]:
            return {}

        def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]:
            return make_raw(used_percent)

        def close(self) -> None:
            pass

    kwargs: dict[str, Any] = {"client_factory": lambda _cb: _FakeClient()}
    if now is not None:
        kwargs["clock_fn"] = lambda: now
    QuotaMonitor(cfg, **kwargs).run_once()


class TestCliAndMcp(unittest.TestCase):
    def _run_cli(self, argv: list[str]) -> tuple[int, str]:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(argv)
        return code, buf.getvalue()

    def test_cli_check_exit_codes_for_all_states(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            # Missing cache -> UNKNOWN -> exit 40
            code, out = self._run_cli(["--state-dir", str(state_dir), "check", "--json"])
            self.assertEqual(code, 40)
            self.assertEqual(json.loads(out)["state"], "UNKNOWN")

            cases = [
                (20, 0, "NORMAL"),     # 80% remaining
                (80, 10, "WARNING"),   # 20% remaining
                (90, 20, "DRAINING"),  # 10% remaining
                (95, 30, "STOP"),      # 5% remaining
                (100, 30, "STOP"),     # 0% remaining / EXHAUSTED
            ]
            for used, expected_code, expected_state in cases:
                with self.subTest(used=used):
                    seed_cache(state_dir, used)
                    code, out = self._run_cli(["--state-dir", str(state_dir), "check", "--json"])
                    self.assertEqual(code, expected_code)
                    self.assertEqual(json.loads(out)["state"], expected_state)

            # Unmapped model -> UNKNOWN -> exit 40
            code, out = self._run_cli(
                ["--state-dir", str(state_dir), "check", "--model", "gpt-6.2-astra", "--json"]
            )
            self.assertEqual(code, 40)
            data = json.loads(out)
            self.assertEqual(data["state"], "UNKNOWN")
            self.assertEqual(data["failure_reason"], "model_pool_unmapped")

    def test_cli_doctor_reports_desktop_control_limitation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            project = Path(td) / "proj"
            project.mkdir()
            state_dir = Path(td) / "state"
            code, out = self._run_cli(
                ["--state-dir", str(state_dir), "doctor", "--project", str(project), "--json"]
            )
            report = json.loads(out)
            self.assertIn(code, (0, 1))
            self.assertFalse(report["checks"]["desktop_active_control"]["supported"])
            self.assertIn("Unix-only", report["checks"]["desktop_active_control"]["note"])
            self.assertFalse(report["config"]["enable_active_control"])

    def test_cli_handoff_and_snapshot_commands(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            project = Path(td) / "proj"
            project.mkdir()
            state_dir = Path(td) / "state"
            seed_cache(state_dir, 85)

            code, out = self._run_cli(
                [
                    "--state-dir",
                    str(state_dir),
                    "handoff",
                    "--project",
                    str(project),
                    "--goal",
                    "Deliver v1",
                    "--phase",
                    "Phase 5",
                    "--task",
                    "Wire CLI",
                    "--add-completed",
                    "Built monitor",
                    "--json",
                ]
            )
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(out)["state"]["quota"]["state"], "WARNING")

            code2, out2 = self._run_cli(
                [
                    "--state-dir",
                    str(state_dir),
                    "snapshot",
                    "--project",
                    str(project),
                    "--reason",
                    "Emergency stop",
                    "--json",
                ]
            )
            self.assertEqual(code2, 0)
            snap_data = json.loads(out2)
            self.assertEqual(snap_data["state"]["handoff_completeness"], "snapshot_only")

    def test_mcp_server_stdio_protocol_and_all_four_tools(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            project = Path(td) / "proj"
            project.mkdir()
            state_dir = Path(td) / "state"
            seed_cache(state_dir, 91)  # 9% remaining -> DRAINING

            cfg = GuardConfig(state_dir=state_dir)
            server = QuotaGuardMcpServer(cfg, default_project_root=project)

            requests = [
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2024-11-05"},
                },
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "get_quota_status", "arguments": {}},
                },
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "get_execution_policy", "arguments": {}},
                },
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {
                        "name": "save_checkpoint",
                        "arguments": {
                            "project_goal": "Test MCP checkpoint",
                            "current_phase": "Phase 5",
                            "add_completed_tasks": ["Implemented MCP tools"],
                            "completeness": "complete",
                        },
                    },
                },
                {
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "tools/call",
                    "params": {"name": "get_handoff_status", "arguments": {}},
                },
            ]
            in_stream = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\n")
            out_stream = io.StringIO()
            rc = server.serve_stdio(stdin=in_stream, stdout=out_stream)
            self.assertEqual(rc, 0)

            responses = [
                json.loads(line) for line in out_stream.getvalue().splitlines() if line.strip()
            ]
            # Notification produces no response -> 6 responses for 6 requests with ids
            self.assertEqual(len(responses), 6)

            tool_names = [t["name"] for t in responses[1]["result"]["tools"]]
            self.assertEqual(
                tool_names,
                [
                    "get_quota_status",
                    "get_execution_policy",
                    "save_checkpoint",
                    "get_handoff_status",
                ],
            )

            quota_res = responses[2]["result"]["structuredContent"]
            self.assertEqual(quota_res["state"], "DRAINING")
            self.assertEqual(quota_res["snapshot"]["effective_remaining_percent"], 9.0)

            policy_res = responses[3]["result"]["structuredContent"]
            self.assertEqual(policy_res["state"], "DRAINING")
            self.assertTrue(policy_res["policy"]["should_wrap_up"])
            self.assertFalse(policy_res["policy"]["allow_new_tasks"])

            cp_res = responses[4]["result"]["structuredContent"]
            self.assertTrue(cp_res["saved"])
            self.assertEqual(cp_res["handoff_completeness"], "complete")

            hf_res = responses[5]["result"]["structuredContent"]
            self.assertTrue(hf_res["exists"])
            self.assertEqual(hf_res["current_phase"], "Phase 5")


if __name__ == "__main__":
    unittest.main()
