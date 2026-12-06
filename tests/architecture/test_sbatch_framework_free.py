"""``srunx.runtime.sbatch`` must not import a CLI / terminal framework."""

from __future__ import annotations

import ast
from pathlib import Path

import srunx.runtime.sbatch as sbatch_pkg

FORBIDDEN = {"typer", "rich", "click"}


def _imported_roots(path: Path) -> set[str]:
    roots: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            roots.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            roots.add(node.module.split(".")[0])
    return roots


def test_runtime_sbatch_imports_no_cli_framework() -> None:
    package_dir = Path(next(iter(sbatch_pkg.__path__)))
    files = sorted(package_dir.rglob("*.py"))
    assert files
    offenders = {
        str(f.relative_to(package_dir)): sorted(_imported_roots(f) & FORBIDDEN)
        for f in files
        if _imported_roots(f) & FORBIDDEN
    }
    assert offenders == {}
