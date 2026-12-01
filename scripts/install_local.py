"""Offline zero-dependency local installer for the project's virtual environment.

Registers `src/` via a `.pth` file inside the active Python environment's
site-packages and creates a Windows `quota-guard.cmd` launcher in the same
Scripts directory as `sys.executable`.
"""

from __future__ import annotations

import os
import sys
import sysconfig
from pathlib import Path


def main() -> int:
    repo_root = Path(__file__).resolve().parent.parent
    src_dir = repo_root / "src"
    purelib = Path(sysconfig.get_paths()["purelib"])
    scripts_dir = Path(sys.executable).resolve().parent

    pth_path = purelib / "codex_quota_guard.pth"
    pth_path.write_text(str(src_dir) + "\n", encoding="utf-8")
    print(f"Wrote {pth_path} -> {src_dir}")

    if os.name == "nt":
        cmd_path = scripts_dir / "quota-guard.cmd"
        cmd_content = (
            "@echo off\r\n"
            f'"{sys.executable}" -m codex_quota_guard %*\r\n'
        )
        cmd_path.write_text(cmd_content, encoding="utf-8")
        print(f"Wrote {cmd_path}")
    else:
        sh_path = scripts_dir / "quota-guard"
        sh_path.write_text(
            f'#!/usr/bin/env sh\nexec "{sys.executable}" -m codex_quota_guard "$@"\n',
            encoding="utf-8",
        )
        sh_path.chmod(0o755)
        print(f"Wrote {sh_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
