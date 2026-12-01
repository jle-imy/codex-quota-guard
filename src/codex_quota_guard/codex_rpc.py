"""Read-only JSON-RPC 2.0 client for the official `codex app-server --stdio` interface.

Security & read-only guarantees:
- Never reads ~/.codex/auth.json or any credential files directly.
- Never invokes billing, login/logout, account-switching, or reset-credit-consumption RPCs.
- Redacts sensitive fields defensively if encountered in account diagnostics.
"""

from __future__ import annotations

import json
import os
import queue
import shutil
import subprocess
import threading
import time
from collections.abc import Callable
from typing import Any

from . import __version__

NotificationCallback = Callable[[str, dict[str, Any]], None]


class CodexRpcError(RuntimeError):
    """Base error for Codex app-server JSON-RPC communication."""


class CodexExecutableNotFoundError(CodexRpcError):
    """Raised when the Codex CLI executable cannot be located."""


class CodexRpcTimeoutError(CodexRpcError):
    """Raised when an app-server JSON-RPC call exceeds the configured timeout."""


def find_codex_executable(override: str | None = None) -> str:
    """Locate the Codex CLI executable on Windows or POSIX."""
    if override:
        if os.path.isfile(override):
            return override
        resolved = shutil.which(override)
        if resolved:
            return resolved
        raise CodexExecutableNotFoundError(f"Configured codex executable not found: {override}")

    candidates = ("codex.exe", "codex.cmd", "codex") if os.name == "nt" else ("codex",)
    for name in candidates:
        found = shutil.which(name)
        if found:
            return found
    raise CodexExecutableNotFoundError(
        "Codex CLI executable not found in PATH (searched codex.exe, codex.cmd, codex)."
    )


def redact_sensitive_fields(obj: Any) -> Any:
    """Recursively redact any fields whose names indicate secrets or PII."""
    if isinstance(obj, dict):
        result: dict[str, Any] = {}
        for key, value in obj.items():
            lowered = str(key).lower()
            if any(
                marker in lowered
                for marker in ("token", "secret", "password", "cookie", "apikey", "api_key", "email")
            ):
                result[key] = "<REDACTED>"
            else:
                result[key] = redact_sensitive_fields(value)
        return result
    if isinstance(obj, list):
        return [redact_sensitive_fields(item) for item in obj]
    return obj


class CodexAppServerClient:
    """Persistent read-only JSON-RPC client speaking to `codex app-server --stdio`."""

    def __init__(
        self,
        *,
        codex_executable: str | None = None,
        timeout_seconds: float = 15.0,
        on_notification: NotificationCallback | None = None,
    ) -> None:
        self._executable_override = codex_executable
        self._timeout_seconds = timeout_seconds
        self._on_notification = on_notification
        self._proc: subprocess.Popen[str] | None = None
        self._lock = threading.Lock()
        self._pending: dict[int, queue.Queue[dict[str, Any]]] = {}
        self._stderr_lines: list[str] = []
        self._req_id = 0
        self._initialized = False
        self._closed = False
        self._server_info: dict[str, Any] = {}
        self._threads: list[threading.Thread] = []

    @property
    def is_running(self) -> bool:
        return self._proc is not None and self._proc.poll() is None and self._initialized

    @property
    def server_info(self) -> dict[str, Any]:
        return dict(self._server_info)

    @property
    def recent_stderr(self) -> list[str]:
        return list(self._stderr_lines[-20:])

    def start(self) -> dict[str, Any]:
        """Spawn `codex app-server --stdio` and complete the initialize handshake."""
        if self.is_running:
            return self.server_info

        executable = find_codex_executable(self._executable_override)
        creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0
        self._closed = False
        self._stderr_lines.clear()

        try:
            self._proc = subprocess.Popen(
                [executable, "app-server", "--stdio"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                creationflags=creationflags,
            )
        except OSError as exc:
            raise CodexRpcError(f"Failed to start codex app-server ({executable}): {exc}") from exc

        t_out = threading.Thread(target=self._stdout_loop, name="codex-rpc-stdout", daemon=True)
        t_err = threading.Thread(target=self._stderr_loop, name="codex-rpc-stderr", daemon=True)
        self._threads = [t_out, t_err]
        t_out.start()
        t_err.start()

        try:
            init_result = self._call_raw(
                "initialize",
                {
                    "clientInfo": {
                        "name": "codex-quota-guard",
                        "title": "Codex Quota Guard",
                        "version": __version__,
                    },
                    "capabilities": {"experimentalApi": False},
                },
                require_initialized=False,
            )
            self._send_notification("initialized")
        except Exception:
            self.close()
            raise

        self._initialized = True
        self._server_info = init_result if isinstance(init_result, dict) else {}
        return self.server_info

    def _stdout_loop(self) -> None:
        proc = self._proc
        if proc is None or proc.stdout is None:
            return
        try:
            for raw_line in proc.stdout:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    self._stderr_lines.append(f"[non-json stdout] {line[:200]}")
                    continue
                if not isinstance(msg, dict):
                    continue
                if "id" in msg and ("result" in msg or "error" in msg):
                    req_id = msg.get("id")
                    with self._lock:
                        waiter = self._pending.pop(req_id, None)  # type: ignore[arg-type]
                    if waiter is not None:
                        waiter.put(msg)
                elif "method" in msg:
                    method = str(msg["method"])
                    params = msg.get("params")
                    if self._on_notification is not None:
                        try:
                            self._on_notification(
                                method,
                                params if isinstance(params, dict) else {},
                            )
                        except Exception:
                            # Never allow callback errors to break RPC reader thread.
                            pass
        finally:
            self._fail_all_pending("codex app-server stdout closed")

    def _stderr_loop(self) -> None:
        proc = self._proc
        if proc is None or proc.stderr is None:
            return
        for raw_line in proc.stderr:
            text = raw_line.rstrip()
            if text:
                self._stderr_lines.append(text)
                if len(self._stderr_lines) > 100:
                    del self._stderr_lines[:50]

    def _fail_all_pending(self, reason: str) -> None:
        with self._lock:
            pending_items = list(self._pending.items())
            self._pending.clear()
        for _, waiter in pending_items:
            waiter.put({"error": {"code": -32000, "message": reason}})

    def _send_json(self, payload: dict[str, Any]) -> None:
        proc = self._proc
        if proc is None or proc.stdin is None or proc.poll() is not None:
            stderr_tail = "; ".join(self.recent_stderr[-3:])
            detail = f" ({stderr_tail})" if stderr_tail else ""
            raise CodexRpcError(f"codex app-server is not running{detail}")
        try:
            proc.stdin.write(json.dumps(payload) + "\n")
            proc.stdin.flush()
        except OSError as exc:
            raise CodexRpcError(f"Failed writing to codex app-server stdin: {exc}") from exc

    def _send_notification(self, method: str, params: dict[str, Any] | None = None) -> None:
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        self._send_json(payload)

    def _call_raw(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_seconds: float | None = None,
        require_initialized: bool = True,
    ) -> Any:
        if require_initialized and not self.is_running:
            self.start()

        waiter: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=1)
        with self._lock:
            self._req_id += 1
            req_id = self._req_id
            self._pending[req_id] = waiter

        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            payload["params"] = params

        try:
            self._send_json(payload)
        except Exception:
            with self._lock:
                self._pending.pop(req_id, None)
            raise

        effective_timeout = (
            self._timeout_seconds if timeout_seconds is None else timeout_seconds
        )
        deadline = time.monotonic() + effective_timeout
        while time.monotonic() < deadline:
            remaining = min(0.25, max(0.02, deadline - time.monotonic()))
            try:
                response = waiter.get(timeout=remaining)
            except queue.Empty:
                if self._proc is not None and self._proc.poll() is not None:
                    with self._lock:
                        self._pending.pop(req_id, None)
                    stderr_tail = "; ".join(self.recent_stderr[-3:])
                    raise CodexRpcError(
                        f"codex app-server exited with code {self._proc.returncode}: {stderr_tail}"
                    )
                continue
            if "error" in response:
                err = response["error"]
                if isinstance(err, dict):
                    msg = f"RPC error {err.get('code')}: {err.get('message')}"
                else:
                    msg = f"RPC error: {err}"
                raise CodexRpcError(msg)
            return response.get("result")

        with self._lock:
            self._pending.pop(req_id, None)
        raise CodexRpcTimeoutError(
            f"Timed out after {effective_timeout:.1f}s waiting for RPC {method}"
        )

    def read_rate_limits(self, *, timeout_seconds: float | None = None) -> dict[str, Any]:
        """Invoke read-only `account/rateLimits/read`."""
        result = self._call_raw("account/rateLimits/read", {}, timeout_seconds=timeout_seconds)
        if not isinstance(result, dict):
            raise CodexRpcError(
                f"Unexpected account/rateLimits/read payload type: {type(result).__name__}"
            )
        return result

    def read_account(
        self,
        *,
        refresh_token: bool = False,
        timeout_seconds: float | None = None,
    ) -> dict[str, Any]:
        """Invoke read-only `account/read` and redact sensitive fields."""
        result = self._call_raw(
            "account/read",
            {"refreshToken": refresh_token},
            timeout_seconds=timeout_seconds,
        )
        if not isinstance(result, dict):
            raise CodexRpcError(f"Unexpected account/read payload type: {type(result).__name__}")
        redacted = redact_sensitive_fields(result)
        return redacted if isinstance(redacted, dict) else {}

    def list_models(
        self,
        *,
        include_hidden: bool = False,
        timeout_seconds: float | None = None,
    ) -> list[dict[str, Any]]:
        """Invoke read-only `model/list`."""
        result = self._call_raw(
            "model/list",
            {"includeHidden": include_hidden, "limit": 100},
            timeout_seconds=timeout_seconds,
        )
        if not isinstance(result, dict):
            raise CodexRpcError(f"Unexpected model/list payload type: {type(result).__name__}")
        data = result.get("data")
        return [item for item in data if isinstance(item, dict)] if isinstance(data, list) else []

    def close(self) -> None:
        """Terminate the app-server subprocess cleanly."""
        self._closed = True
        self._initialized = False
        proc = self._proc
        self._proc = None
        if proc is None:
            return
        try:
            if proc.stdin is not None:
                proc.stdin.close()
        except OSError:
            pass
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    pass
        for thread in self._threads:
            thread.join(timeout=1.0)
        self._threads.clear()
        for pipe in (proc.stdout, proc.stderr):
            if pipe is not None:
                try:
                    pipe.close()
                except OSError:
                    pass
        self._fail_all_pending("codex app-server client closed")

    def __enter__(self) -> CodexAppServerClient:
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()
