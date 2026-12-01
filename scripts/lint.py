"""Zero-dependency static quality & lint checks (plus optional ruff/mypy invocation)."""

from __future__ import annotations

import ast
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TARGETS = [ROOT / "src", ROOT / "tests", ROOT / "scripts"]
FORBIDDEN_LITERALS = ("sk-" + "proj-", "sk-" + "live-", "BEGIN " + "PRIVATE KEY")


def check_file(path: Path) -> list[str]:
    errors: list[str] = []
    text = path.read_text(encoding="utf-8")

    # 1. Syntax / AST check
    try:
        tree = ast.parse(text, filename=str(path))
    except SyntaxError as exc:
        return [f"{path}: SyntaxError at line {exc.lineno}: {exc.msg}"]

    # 2. Check no accidental secret literals
    for marker in FORBIDDEN_LITERALS:
        if marker in text:
            errors.append(f"{path}: found forbidden secret-like literal {marker!r}")

    # 3. Check `from __future__ import annotations` present in src/
    if (ROOT / "src") in path.parents:
        has_future = any(
            isinstance(node, ast.ImportFrom)
            and node.module == "__future__"
            and any(alias.name == "annotations" for alias in node.names)
            for node in tree.body
        )
        if not has_future:
            errors.append(f"{path}: missing `from __future__ import annotations`")

        # 4. Check all public functions/methods in src/ have return annotations
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if not node.name.startswith("_") and node.returns is None:
                    errors.append(
                        f"{path}:{node.lineno}: public function `{node.name}` missing return type annotation"
                    )

    # 5. Trailing whitespace check
    for lineno, line in enumerate(text.splitlines(), start=1):
        if line.rstrip(" \t") != line:
            errors.append(f"{path}:{lineno}: trailing whitespace")

    return errors


def main() -> int:
    all_errors: list[str] = []
    file_count = 0
    for directory in TARGETS:
        if not directory.exists():
            continue
        for py_file in sorted(directory.rglob("*.py")):
            file_count += 1
            all_errors.extend(check_file(py_file))

    if all_errors:
        for err in all_errors:
            print(f"LINT FAIL: {err}", file=sys.stderr)
        return 1

    print(f"Static lint OK across {file_count} Python files.")

    # Optional external linters if installed in PATH
    for tool, args in (("ruff", ["check", "src", "tests", "scripts"]), ("mypy", ["src"])):
        exe = shutil.which(tool)
        if exe:
            print(f"Running optional external tool: {tool} {' '.join(args)}")
            res = subprocess.run([exe, *args], cwd=str(ROOT), check=False)
            if res.returncode != 0:
                return res.returncode

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
