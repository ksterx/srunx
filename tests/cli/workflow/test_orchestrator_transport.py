"""Phase 5b: workflow CLI transport integration.

Covers the ``--profile`` / ``--local`` conflict check (REQ-1, AC-1.2)
for ``srunx flow run`` — the shared ``resolve_transport`` entry point
raises :class:`typer.BadParameter` before any SLURM work happens, so
the runner exits non-zero without touching the network.
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from srunx.cli.main import app


class TestFlowRunTransport:
    """``srunx flow run`` transport flag plumbing."""

    def test_profile_and_local_conflict(self, tmp_path: Path) -> None:
        yaml_file = tmp_path / "wf.yaml"
        yaml_file.write_text(
            "name: test\njobs:\n  - name: a\n    command: ['echo', 'hi']\n"
        )
        runner = CliRunner()
        result = runner.invoke(
            app,
            ["flow", "run", "--cluster", "foo", "--cluster", "local", str(yaml_file)],
        )
        assert result.exit_code != 0


class TestFlowRunPoolSize:
    """The SSH pool covers every job a run monitors at once (one lease each)."""

    @pytest.mark.parametrize(
        ("sweep", "expected"),
        [
            ("", 3),  # plain run: three independent jobs
            ("sweep:\n  matrix:\n    lr: [1, 2]\n  max_parallel: 2\n", 6),
        ],
    )
    def test_pool_size_passed_to_the_transport(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sweep: str, expected: int
    ) -> None:
        seen: list[dict[str, Any]] = []

        @contextlib.contextmanager
        def fake_resolve_transport(**kwargs: Any) -> Iterator[Any]:
            seen.append(kwargs)
            raise RuntimeError("stop after transport resolution")
            yield  # pragma: no cover

        monkeypatch.setattr(
            "srunx.cli.workflow.orchestrator.resolve_transport",
            fake_resolve_transport,
        )
        yaml_file = tmp_path / "wf.yaml"
        yaml_file.write_text(
            "name: test\nargs:\n  lr: 1\n"
            + sweep
            + "jobs:\n"
            + "".join(f"  - name: j{i}\n    command: ['echo']\n" for i in range(3))
        )
        CliRunner().invoke(app, ["flow", "run", "--cluster", "local", str(yaml_file)])
        assert [kw.get("pool_size") for kw in seen] == [expected]
