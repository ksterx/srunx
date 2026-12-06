"""Guard: SLURM job ids are strings end to end (REQ-F1).

``int("123_4")`` is ``1234`` (Python's digit-separator syntax), so an integer
job id silently addresses a different job. This test scans ``src/srunx`` and
fails on:

* ``int(<expr mentioning job_id>)`` calls;
* parameters named ``job_id`` / ``job_ids`` annotated ``int``, ``list[int]``,
  ``Sequence[int]``, ``int | None`` and similar (also inside ``Annotated[...]``).

Exempt: ``srunx/domain/job_ids.py`` (the only place that splits ids) and
``srunx/snapshot/`` (lease files keep an integer base id by design).
``cli/_helpers/snapshot_submit.py`` and, after the sbatch extraction,
``runtime/sbatch/snapshot.py`` are checked.
"""

from __future__ import annotations

import ast
from pathlib import Path

import srunx

SRC_ROOT = Path(srunx.__file__).resolve().parent
EXEMPT_FILES = {SRC_ROOT / "domain" / "job_ids.py"}
EXEMPT_DIRS = {SRC_ROOT / "snapshot"}
ID_PARAM_NAMES = {"job_id", "job_ids"}
CONTAINERS = {"list", "Sequence", "set", "frozenset", "tuple", "Iterable", "Collection"}


def _source_files() -> list[Path]:
    files = []
    for path in sorted(SRC_ROOT.rglob("*.py")):
        if path in EXEMPT_FILES or any(d in path.parents for d in EXEMPT_DIRS):
            continue
        files.append(path)
    return files


def _mentions_job_id(node: ast.AST) -> bool:
    for sub in ast.walk(node):
        if isinstance(sub, ast.Name) and "job_id" in sub.id:
            return True
        if isinstance(sub, ast.Attribute) and "job_id" in sub.attr:
            return True
        if isinstance(sub, ast.Constant) and isinstance(sub.value, str):
            if "job_id" in sub.value:
                return True
    return False


def _is_int_only(node: ast.expr | None) -> bool:
    """True when the annotation can only hold integers (or ``None``)."""
    if node is None:
        return False
    if isinstance(node, ast.Constant):
        if node.value is None:
            return True
        if isinstance(node.value, str):
            try:
                return _is_int_only(ast.parse(node.value, mode="eval").body)
            except SyntaxError:
                return False
        return False
    if isinstance(node, ast.Name):
        return node.id == "int"
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
        sides = (node.left, node.right)
        return any(_is_int_only(s) for s in sides) and all(
            _is_int_only(s) or _is_none(s) for s in sides
        )
    if isinstance(node, ast.Subscript):
        base = node.value
        name = base.id if isinstance(base, ast.Name) else getattr(base, "attr", "")
        slice_ = node.slice
        if name == "Annotated" and isinstance(slice_, ast.Tuple) and slice_.elts:
            return _is_int_only(slice_.elts[0])
        if name == "Optional":
            return _is_int_only(slice_)
        if name in CONTAINERS:
            elts = slice_.elts if isinstance(slice_, ast.Tuple) else [slice_]
            return bool(elts) and all(_is_int_only(e) for e in elts)
    return False


def _is_none(node: ast.expr) -> bool:
    return isinstance(node, ast.Constant) and node.value is None


def violations(source: str, filename: str = "<src>") -> list[str]:
    tree = ast.parse(source, filename=filename)
    found: list[str] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "int"
            and any(_mentions_job_id(a) for a in node.args)
        ):
            found.append(f"{filename}:{node.lineno}: int(...) on a job id")
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
            args = node.args
            for arg in [*args.posonlyargs, *args.args, *args.kwonlyargs]:
                if arg.arg in ID_PARAM_NAMES and _is_int_only(arg.annotation):
                    found.append(
                        f"{filename}:{arg.lineno}: parameter {arg.arg!r} "
                        "annotated as an integer"
                    )
    return found


class TestDetector:
    """The detector itself catches every documented form."""

    def test_flags_int_call_on_job_id_expression(self) -> None:
        assert violations("x = int(job.job_id)")
        assert violations("x = int(result['job_id'])")
        assert violations("x = int(submitted_job_id)")

    def test_ignores_unrelated_int_calls(self) -> None:
        assert not violations("x = int(count)")

    def test_flags_integer_annotations(self) -> None:
        for ann in (
            "int",
            "int | None",
            "list[int]",
            "list[int] | None",
            "Sequence[int]",
            "Annotated[int, typer.Argument()]",
            "Annotated[list[int] | None, typer.Option()]",
            "'int'",
        ):
            assert violations(f"def f(job_id: {ann}): ..."), ann
        assert violations("def f(*, job_ids: list[int]): ...")
        assert violations("async def f(job_id: int): ...")

    def test_accepts_string_annotations(self) -> None:
        for ann in (
            "str",
            "str | None",
            "list[str]",
            "int | str",
            "Annotated[str, typer.Argument()]",
            "Sequence[str]",
        ):
            assert not violations(f"def f(job_id: {ann}): ..."), ann

    def test_other_parameter_names_are_not_checked(self) -> None:
        assert not violations("def f(run_id: int, count: int): ...")


def test_no_integer_job_ids_in_src() -> None:
    problems: list[str] = []
    for path in _source_files():
        problems += violations(
            path.read_text(encoding="utf-8"), str(path.relative_to(SRC_ROOT))
        )
    assert not problems, "integer job ids found:\n" + "\n".join(problems)
