"""Tests for :mod:`srunx.cli.workflow.sweep`."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml  # type: ignore

from srunx.cli.workflow.sweep import _run_sweep
from srunx.runtime.sweep import CellSpec, SweepSpec
from srunx.runtime.sweep.orchestrator import SweepOrchestrator


@pytest.fixture(autouse=True)
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    from srunx.observability.storage.connection import init_db

    init_db()


def _sweep_row() -> tuple[int, str]:
    from srunx.observability.storage.connection import open_connection

    conn = open_connection()
    try:
        row = conn.execute(
            "SELECT id, status FROM sweep_runs ORDER BY id DESC LIMIT 1"
        ).fetchone()
    finally:
        conn.close()
    assert row is not None
    return int(row[0]), str(row[1])


def _orphaned(sweep_id: int) -> bool | None:
    from srunx.mcp.tools.workflow_runs import _orphaned as probe
    from srunx.observability.storage.connection import open_connection

    conn = open_connection()
    try:
        return probe(conn, "sweep", sweep_id)
    finally:
        conn.close()


def _finish_cell(workflow_run_id: int, status: str) -> None:
    from srunx.observability.storage.connection import open_connection, transaction
    from srunx.observability.storage.repositories.base import now_iso
    from srunx.runtime.sweep.state_service import WorkflowRunStateService

    conn = open_connection()
    try:
        with transaction(conn, "IMMEDIATE"):
            WorkflowRunStateService.update(
                conn=conn,
                workflow_run_id=workflow_run_id,
                from_status="running",
                to_status=status,
                completed_at=now_iso(),
            )
    finally:
        conn.close()


def _run(tmp_path: Path) -> None:
    yaml_path = tmp_path / "wf.yaml"
    data = {"name": "cli_sweep", "jobs": [{"name": "a", "command": ["echo"]}]}
    yaml_path.write_text(yaml.dump(data))
    _run_sweep(
        yaml_file=yaml_path,
        workflow_data=data,
        args_override={},
        sweep_spec=SweepSpec(matrix={"lr": [0.1, 0.01]}, max_parallel=2),
        callbacks=[],
        endpoint_id=None,
        preset="terminal",
        rt=SimpleNamespace(executor_factory=None, submission_context=None),  # type: ignore[arg-type]
    )


@pytest.mark.parametrize("final", ["completed", "failed"])
def test_cli_sweep_is_lock_owned_until_final(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, final: str
) -> None:
    from srunx.runtime.workflow.run_lock import is_run_lock_held

    during: list[tuple[bool | None, bool | None]] = []

    def cell(self: SweepOrchestrator, spec: CellSpec) -> None:
        sweep_id, _ = _sweep_row()
        during.append((is_run_lock_held("sweep", sweep_id), _orphaned(sweep_id)))
        _finish_cell(spec.workflow_run_id, final)

    monkeypatch.setattr(SweepOrchestrator, "_run_cell_sync", cell)
    _run(tmp_path)

    sweep_id, status = _sweep_row()
    assert during == [(True, False), (True, False)]
    assert status == final
    assert is_run_lock_held("sweep", sweep_id) is False
    assert _orphaned(sweep_id) is False


def test_cli_sweep_crash_is_finalized_before_release(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from srunx.runtime.workflow.run_lock import is_run_lock_held

    async def crash(self: SweepOrchestrator, sweep_run_id: int) -> Any:
        raise RuntimeError("cell pool exploded")

    monkeypatch.setattr(SweepOrchestrator, "arun_from_materialized", crash)
    with pytest.raises(RuntimeError, match="cell pool exploded"):
        _run(tmp_path)

    sweep_id, status = _sweep_row()
    assert status == "failed"
    assert is_run_lock_held("sweep", sweep_id) is False
    assert _orphaned(sweep_id) is False
