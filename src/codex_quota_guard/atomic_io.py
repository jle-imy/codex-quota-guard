"""Windows-safe atomic file I/O and exclusive process file locking."""

from __future__ import annotations

import json
import os
import socket
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

if os.name == "nt":
    import msvcrt
else:
    import fcntl


class AtomicWriteError(OSError):
    """Raised when an atomic file write fails after retries."""


class LockAlreadyHeldError(RuntimeError):
    """Raised when another active process already holds the exclusive monitor lock."""

    def __init__(self, message: str, holder_info: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.holder_info = holder_info or {}


def _is_windows_sharing_error(exc: OSError) -> bool:
    winerror = getattr(exc, "winerror", None)
    return winerror in (5, 32, 33) or isinstance(exc, PermissionError)


def atomic_write_text(
    path: Path,
    content: str,
    *,
    encoding: str = "utf-8",
    max_retries: int = 8,
    retry_delay_seconds: float = 0.05,
) -> None:
    """Atomically write text via same-directory temp file + fsync + os.replace.

    Retries transient Windows sharing/access violations (WinError 5 / 32) when
    concurrent readers or endpoint scanners momentarily open the target file.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding=encoding,
            newline="\n",
            dir=str(path.parent),
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())

        last_exc: OSError | None = None
        for attempt in range(max_retries + 1):
            try:
                os.replace(str(tmp_path), str(path))
                tmp_path = None
                return
            except OSError as exc:
                last_exc = exc
                if attempt < max_retries and _is_windows_sharing_error(exc):
                    time.sleep(retry_delay_seconds * (attempt + 1))
                    continue
                raise AtomicWriteError(
                    f"Atomic write failed for {path} after {attempt + 1} attempt(s): {exc}"
                ) from exc
        if last_exc is not None:
            raise AtomicWriteError(f"Atomic write failed for {path}: {last_exc}") from last_exc
    except AtomicWriteError:
        raise
    except OSError as exc:
        raise AtomicWriteError(f"Atomic write failed for {path}: {exc}") from exc
    finally:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def atomic_write_json(
    path: Path,
    payload: Any,
    *,
    indent: int = 2,
    max_retries: int = 8,
    retry_delay_seconds: float = 0.05,
) -> None:
    """Serialize payload as UTF-8 JSON and write it atomically."""
    serialized = json.dumps(payload, indent=indent, ensure_ascii=False) + "\n"
    atomic_write_text(
        path,
        serialized,
        max_retries=max_retries,
        retry_delay_seconds=retry_delay_seconds,
    )


def append_jsonl_line(
    path: Path,
    payload: dict[str, Any],
    *,
    max_retries: int = 6,
    retry_delay_seconds: float = 0.05,
) -> None:
    """Append a single JSON line with flush+fsync and Windows retry support."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(payload, ensure_ascii=False) + "\n"
    for attempt in range(max_retries + 1):
        try:
            with path.open("a", encoding="utf-8", newline="\n") as handle:
                handle.write(line)
                handle.flush()
                os.fsync(handle.fileno())
            return
        except OSError as exc:
            if attempt < max_retries and _is_windows_sharing_error(exc):
                time.sleep(retry_delay_seconds * (attempt + 1))
                continue
            raise AtomicWriteError(f"Failed to append JSONL event to {path}: {exc}") from exc


def read_json_with_retry(
    path: Path,
    *,
    max_retries: int = 6,
    retry_delay_seconds: float = 0.04,
) -> Any:
    """Read a JSON file while tolerating brief Windows sharing violations."""
    path = Path(path)
    for attempt in range(max_retries + 1):
        try:
            text = path.read_text(encoding="utf-8")
            return json.loads(text)
        except OSError as exc:
            if attempt < max_retries and _is_windows_sharing_error(exc):
                time.sleep(retry_delay_seconds * (attempt + 1))
                continue
            raise


def _ensure_lock_file_size(fd: int, min_bytes: int = 2) -> None:
    size = os.fstat(fd).st_size
    if size < min_bytes:
        os.lseek(fd, size, os.SEEK_SET)
        os.write(fd, b"0" * (min_bytes - size))


def _try_lock_byte(fd: int, offset: int) -> None:
    """Acquire an exclusive non-blocking byte lock (Windows msvcrt)."""
    os.lseek(fd, offset, os.SEEK_SET)
    if os.name == "nt":
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
    else:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock_byte(fd: int, offset: int) -> None:
    """Release a byte lock (Windows msvcrt) or flock (POSIX)."""
    os.lseek(fd, offset, os.SEEK_SET)
    if os.name == "nt":
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    else:
        fcntl.flock(fd, fcntl.LOCK_UN)


class ProcessFileLock:
    """Exclusive OS-level lockfile with resident/probe separation and OFD semantics.

    Platform lock design:
    - **Windows (`msvcrt.locking`)**:
      - Byte 0 (`RESIDENT_OFFSET = 0`): Resident election lock. Only real holders
        acquire byte 0. Status probes NEVER lock byte 0 on 2-byte files, so a probe
        can never preempt a resident monitor startup.
      - Byte 1 (`PROBE_OFFSET = 1`): Status visibility byte. After winning byte 0,
        the resident holder claims byte 1; if a slow probe holds byte 1 longer than
        `probe_contention_timeout`, a background claimer thread claims byte 1 as soon
        as the probe releases it so status probes never stay stuck reporting "stopped".
      - Legacy 1-byte lock files (`st_size < 2`): `is_locked_by_other()` probes byte 0
        non-blockingly (without touching `.meta.json`) so an older still-running monitor
        is accurately detected as running.
    - **POSIX (`fcntl.flock`)**:
      - Uses open-file-description-scoped `flock` (NOT process-scoped `fcntl.lockf`),
        so closing a probe descriptor in the same process NEVER releases a resident
        lock held on another descriptor, and two handles in the same process mutually
        exclude each other.
      - Separates resident election (`<lock_path>`) from status probing
        (`<lock_path>.probe`) with the same background claimer and legacy fallback.
      - Note on Linux upgrades: because `flock` and legacy `fcntl.lockf` record locks
        use separate kernel lock tables on Linux, stop any running pre-flock monitor
        before launching an upgraded instance.
    """

    RESIDENT_OFFSET = 0
    PROBE_OFFSET = 1

    def __init__(self, lock_path: Path, *, write_metadata: bool = True) -> None:
        self.lock_path = Path(lock_path)
        self.meta_path = Path(f"{self.lock_path}.meta.json")
        self.probe_path = Path(f"{self.lock_path}.probe")
        self._write_metadata = write_metadata
        self._fd_lock = threading.Lock()
        self._fd: int | None = None
        self._posix_probe_fd: int | None = None
        self._acquired = False
        self._probe_byte_locked = False
        self._stop_claimer = threading.Event()
        self._claimer_thread: threading.Thread | None = None

    @property
    def is_acquired(self) -> bool:
        return self._acquired

    def read_holder_metadata(self) -> dict[str, Any]:
        if not self.meta_path.exists():
            return {}
        try:
            data = read_json_with_retry(self.meta_path)
            return data if isinstance(data, dict) else {}
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return {}

    def _try_claim_probe_locked(self) -> bool:
        """Attempt to acquire the probe visibility lock (caller must hold `_fd_lock`)."""
        if not self._acquired or self._fd is None:
            return False
        if self._probe_byte_locked:
            return True

        if os.name == "nt":
            try:
                _try_lock_byte(self._fd, self.PROBE_OFFSET)
                self._probe_byte_locked = True
                return True
            except OSError:
                return False

        # POSIX: acquire OFD flock on companion `.probe` file
        pfd: int | None = None
        try:
            pfd = os.open(str(self.probe_path), os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(pfd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._posix_probe_fd = pfd
            self._probe_byte_locked = True
            return True
        except OSError:
            if pfd is not None:
                try:
                    os.close(pfd)
                except OSError:
                    pass
            return False

    def _background_claim_probe_loop(self) -> None:
        """Keep trying to claim the probe lock if a slow probe exceeded startup timeout."""
        while not self._stop_claimer.is_set():
            with self._fd_lock:
                if not self._acquired or self._fd is None:
                    return
                if self._try_claim_probe_locked():
                    return
            self._stop_claimer.wait(timeout=0.02)

    def acquire(
        self,
        extra_metadata: dict[str, Any] | None = None,
        *,
        probe_contention_timeout: float = 0.5,
    ) -> dict[str, Any]:
        """Acquire the resident lock non-blockingly against other resident holders."""
        if self._acquired:
            return self.read_holder_metadata()

        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_CREAT | os.O_RDWR
        fd = os.open(str(self.lock_path), flags, 0o600)
        try:
            if os.name == "nt":
                # IMPORTANT: Never expand a legacy 1-byte lock file to 2 bytes BEFORE
                # winning byte 0! Only initialize byte 0 if the file is empty (0 bytes).
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b"0")
                _try_lock_byte(fd, self.RESIDENT_OFFSET)
                # Only AFTER winning byte 0 (proving no legacy/active holder exists),
                # ensure byte 1 exists for status probing.
                _ensure_lock_file_size(fd, min_bytes=2)
            else:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            holder = self.read_holder_metadata()
            raise LockAlreadyHeldError(
                f"Lock {self.lock_path} is already held by another process.",
                holder_info=holder,
            ) from exc

        with self._fd_lock:
            self._fd = fd
            self._acquired = True
            self._probe_byte_locked = False
            self._stop_claimer.clear()

        # Claim status-probe visibility lock; retry briefly if a transient probe holds it.
        deadline = time.monotonic() + max(0.0, probe_contention_timeout)
        claimed = False
        while True:
            with self._fd_lock:
                claimed = self._try_claim_probe_locked()
            if claimed or time.monotonic() >= deadline:
                break
            time.sleep(0.01)

        # If a slow probe STILL held the probe lock past `probe_contention_timeout`, spawn a
        # tiny claimer thread so byte 1 / `.probe` is claimed immediately upon probe release.
        if not claimed:
            claimer = threading.Thread(
                target=self._background_claim_probe_loop,
                name="quota-guard-probe-claimer",
                daemon=True,
            )
            self._claimer_thread = claimer
            claimer.start()

        metadata: dict[str, Any] = {
            "pid": os.getpid(),
            "hostname": socket.gethostname(),
            "acquired_at": time.time(),
            "lock_path": str(self.lock_path),
        }
        if extra_metadata:
            metadata.update(extra_metadata)
        if self._write_metadata:
            try:
                atomic_write_json(self.meta_path, metadata)
            except OSError:
                pass
        return metadata

    def acquire_blocking(
        self,
        *,
        timeout_seconds: float = 5.0,
        poll_interval_seconds: float = 0.02,
        extra_metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Acquire the resident lock, waiting up to `timeout_seconds` for contention to clear."""
        deadline = time.monotonic() + max(0.0, timeout_seconds)
        while True:
            try:
                return self.acquire(extra_metadata=extra_metadata)
            except LockAlreadyHeldError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(poll_interval_seconds)

    def is_locked_by_other(self) -> bool:
        """Probe whether a resident holder currently owns this lock.

        Never writes or deletes `.meta.json`. Supports legacy 1-byte lock files
        during upgrades and uses OFD-scoped `flock` on POSIX so probing never
        releases an in-process resident lock.
        """
        if self._acquired:
            return False
        if not self.lock_path.exists():
            return False

        if os.name == "nt":
            try:
                fd = os.open(str(self.lock_path), os.O_RDWR)
            except FileNotFoundError:
                return False
            except OSError:
                return True

            try:
                size = os.fstat(fd).st_size
                # Legacy 1-byte lock compatibility: probe byte 0 directly without touching metadata.
                target_offset = self.RESIDENT_OFFSET if size < 2 else self.PROBE_OFFSET
                try:
                    _try_lock_byte(fd, target_offset)
                except OSError:
                    return True
                try:
                    _unlock_byte(fd, target_offset)
                except OSError:
                    pass
                return False
            finally:
                try:
                    os.close(fd)
                except OSError:
                    pass

        # POSIX: probe `.probe` file with OFD-scoped flock; fall back to `lock_path` for legacy locks.
        probe_target = self.probe_path if self.probe_path.exists() else self.lock_path
        try:
            fd = os.open(str(probe_target), os.O_RDWR)
        except FileNotFoundError:
            return False
        except OSError:
            return True

        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                return True
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            return False
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

    def release(self) -> None:
        """Release the OS lock cleanly."""
        self._stop_claimer.set()
        claimer = self._claimer_thread
        self._claimer_thread = None
        if claimer is not None and claimer is not threading.current_thread():
            claimer.join(timeout=1.0)

        with self._fd_lock:
            if not self._acquired or self._fd is None:
                return
            fd = self._fd
            posix_probe_fd = self._posix_probe_fd
            probe_locked = self._probe_byte_locked
            self._fd = None
            self._posix_probe_fd = None
            self._acquired = False
            self._probe_byte_locked = False

            try:
                if os.name == "nt":
                    if probe_locked:
                        try:
                            _unlock_byte(fd, self.PROBE_OFFSET)
                        except OSError:
                            pass
                    try:
                        _unlock_byte(fd, self.RESIDENT_OFFSET)
                    except OSError:
                        pass
                else:
                    if posix_probe_fd is not None:
                        try:
                            fcntl.flock(posix_probe_fd, fcntl.LOCK_UN)
                        except OSError:
                            pass
                        try:
                            os.close(posix_probe_fd)
                        except OSError:
                            pass
                    try:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                    except OSError:
                        pass
            finally:
                try:
                    os.close(fd)
                except OSError:
                    pass
                if self._write_metadata:
                    try:
                        if self.meta_path.exists():
                            self.meta_path.unlink()
                    except OSError:
                        pass

    def __enter__(self) -> ProcessFileLock:
        self.acquire()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()
