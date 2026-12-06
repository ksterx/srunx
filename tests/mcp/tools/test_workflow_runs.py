"""Tests for :mod:`srunx.mcp.tools.workflow_runs`."""

from __future__ import annotations

import functools
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import patch

import anyio
import pytest
import yaml

from srunx.mcp.tools.workflow_runs import get_workflow_run, list_workflow_runs
from srunx.mcp.tools.workflows import run_workflow as run_workflow_tool
from srunx.runtime.workflow.control import RunKind
from srunx.runtime.workflow.run_context import RunTarget, record_run_target
from srunx.runtime.workflow.run_lock import try_acquire_run_lock


@pytest.fixture(autouse=True)
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    from srunx.observability.storage.connection import init_db

    yield init_db()


def _conn():
    from srunx.observability.storage.connection import open_connection

    return open_connection()


def _run(
    status: str = "running", sweep_run_id: int | None = None, name: str = "w"
) -> int:
    from srunx.observability.storage.repositories.workflow_runs import (
        WorkflowRunRepository,
    )

    conn = _conn()
    try:
        repo = WorkflowRunRepository(conn)
        run_id = repo.create(
            workflow_name=name,
            yaml_path=None,
            args={"cell": name},
            triggered_by="mcp",
            sweep_run_id=sweep_run_id,
        )
        if status != "pending":
            repo.update_status(run_id, status)
        conn.commit()
    finally:
        conn.close()
    return run_id


def _job(job_id: str, run_id: int, *, name: str, status: str = "RUNNING") -> None:
    from srunx.observability.storage.repositories.jobs import JobRepository
    from srunx.observability.storage.repositories.workflow_run_jobs import (
        WorkflowRunJobRepository,
    )

    conn = _conn()
    try:
        JobRepository(conn).record_submission(
            job_id=job_id,
            name=name,
            status=status,
            submission_source="mcp",
            workflow_run_id=run_id,
            transport_type="ssh",
            profile_name="pyxis",
            scheduler_key="ssh:pyxis",
        )
        WorkflowRunJobRepository(conn).create(
            run_id, name, job_id=job_id, scheduler_key="ssh:pyxis"
        )
        conn.commit()
    finally:
        conn.close()


def _sweep(cells: list[str], status: str = "running") -> tuple[int, list[int]]:
    from srunx.observability.storage.repositories.sweep_runs import (
        SweepRunRepository,
    )

    conn = _conn()
    try:
        sweep_id = SweepRunRepository(conn).create(
            name="s",
            matrix={"x": list(range(len(cells)))},
            args=None,
            fail_fast=False,
            max_parallel=len(cells),
            cell_count=len(cells),
            submission_source="mcp",
        )
        counts = {s: cells.count(s) for s in set(cells)}
        conn.execute(
            "UPDATE sweep_runs SET status = ?, cells_pending = ?, cells_running = ?, "
            "cells_completed = ? WHERE id = ?",
            (
                status,
                counts.get("pending", 0),
                counts.get("running", 0),
                counts.get("completed", 0),
                sweep_id,
            ),
        )
        conn.commit()
    finally:
        conn.close()
    return sweep_id, [
        _run(s, sweep_run_id=sweep_id, name=f"cell{i}") for i, s in enumerate(cells)
    ]


def _record_sweep_target(sweep_id: int, cluster: str = "pyxis") -> None:
    from srunx.common.config import SrunxConfig, activate_config
    from srunx.runtime.sweep.context import record_sweep_context

    with activate_config(SrunxConfig(cluster=cluster)):
        record_sweep_context(sweep_id, scheduler_key=f"ssh:{cluster}")


def _lock_file(kind: RunKind, run_id: int, *, held: bool) -> Any:
    lock = try_acquire_run_lock(kind, run_id)
    assert lock is not None
    if held:
        return lock
    lock.release()
    return None


def _write_workflow(tmp_path: Path) -> Path:
    path = tmp_path / "wf.yaml"
    path.write_text(
        yaml.dump(
            {
                "name": "mcp_wf",
                "args": {"lr": 0.01},
                "jobs": [{"name": "train", "command": ["echo", "train"]}],
            }
        )
    )
    return path


def run_workflow(*args: Any, wait_seconds: float = 30, **kwargs: Any) -> Any:
    return anyio.run(
        functools.partial(run_workflow_tool, *args, wait_seconds=wait_seconds, **kwargs)
    )


class TestGetWorkflowRun:
    def test_plain_run_reports_jobs_and_recorded_cluster(self) -> None:
        run_id = _run("running")
        _job("101", run_id, name="prep", status="COMPLETED")
        _job("102", run_id, name="train")
        record_run_target(
            run_id,
            RunTarget(cluster="pyxis", scheduler_key="ssh:pyxis", project_root=None),
        )
        lock = _lock_file("workflow", run_id, held=True)
        try:
            result = get_workflow_run(run_id)
        finally:
            lock.release()

        assert result["success"] is True, result
        assert result["kind"] == "workflow"
        assert result["run_id"] == run_id
        assert result["workflow"] == "w"
        assert result["status"] == "running"
        assert result["triggered_by"] == "mcp"
        assert result["cluster"] == "pyxis"
        assert result["started_at"] is not None
        assert result["completed_at"] is None
        assert result["error"] is None
        assert result["jobs"] == [
            {"name": "prep", "job_id": "101", "status": "COMPLETED"},
            {"name": "train", "job_id": "102", "status": "RUNNING"},
        ]
        assert result["orphaned"] is False
        assert result["in_process"] is False

    def test_orphaned_when_non_terminal_and_lock_free(self) -> None:
        run_id = _run("running")
        _job("201", run_id, name="train")
        _lock_file("workflow", run_id, held=False)
        result = get_workflow_run(run_id)
        assert result["success"] is True, result
        assert result["orphaned"] is True
        assert [j["job_id"] for j in result["jobs"]] == ["201"]

    def test_terminal_run_with_free_lock_is_not_orphaned(self) -> None:
        run_id = _run("completed")
        _lock_file("workflow", run_id, held=False)
        assert get_workflow_run(run_id)["orphaned"] is False

    def test_orphaned_null_without_lock_file(self) -> None:
        run_id = _run("running")  # a CLI / Web run never had a run lock
        result = get_workflow_run(run_id)
        assert result["orphaned"] is None
        assert result["cluster"] is None

    def test_run_failed_in_worker_is_not_orphaned(self, tmp_path: Path) -> None:
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.run",
            side_effect=RuntimeError("runner exploded"),
        ):
            started = run_workflow(str(_write_workflow(tmp_path)), cluster="local")
        assert started["finished"] is True
        result = get_workflow_run(started["run_id"])
        assert result["status"] == "failed"
        assert result["error"] == "runner exploded"
        assert result["orphaned"] is False
        assert result["in_process"] is False
        assert result["cluster"] == "local"

    def test_in_process_while_the_worker_runs(self, tmp_path: Path) -> None:
        started_evt = threading.Event()
        release = threading.Event()

        def blocked(**_kw: Any) -> dict[str, Any]:
            started_evt.set()
            assert release.wait(10)
            return {}

        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.run", side_effect=blocked
        ):
            try:
                started = run_workflow(
                    str(_write_workflow(tmp_path)), cluster="local", wait_seconds=0
                )
                assert started_evt.wait(5)
                during = get_workflow_run(started["run_id"])
            finally:
                release.set()
            from srunx.runtime.workflow.background import REGISTRY

            run = REGISTRY.get("workflow", started["run_id"])
            assert run is not None and run.done.wait(5)
        assert during["in_process"] is True
        assert during["orphaned"] is False
        assert get_workflow_run(started["run_id"])["in_process"] is False

    def test_sweep_reports_cells_and_counters(self) -> None:
        sweep_id, cells = _sweep(["completed", "running", "pending"])
        _job("301", cells[1], name="train")
        _record_sweep_target(sweep_id)
        _lock_file("sweep", sweep_id, held=False)

        result = get_workflow_run(sweep_id, kind="sweep")

        assert result["success"] is True, result
        assert result["kind"] == "sweep"
        assert result["run_id"] == sweep_id
        assert result["workflow"] == "s"
        assert result["status"] == "running"
        assert result["triggered_by"] == "mcp"
        assert result["cluster"] == "pyxis"
        assert result["cell_count"] == 3
        assert (
            result["cells_pending"],
            result["cells_running"],
            result["cells_completed"],
            result["cells_failed"],
            result["cells_cancelled"],
        ) == (1, 1, 1, 0, 0)
        assert [c["run_id"] for c in result["cells"]] == cells
        assert [c["status"] for c in result["cells"]] == [
            "completed",
            "running",
            "pending",
        ]
        assert result["cells"][1]["jobs"] == [
            {"name": "train", "job_id": "301", "status": "RUNNING"}
        ]
        assert result["cells"][0]["args"] == {"cell": "cell0"}
        assert result["orphaned"] is True

    def test_not_found(self) -> None:
        result = get_workflow_run(999)
        assert result["success"] is False
        assert result["error_code"] == "not_found"
        sweep = get_workflow_run(999, kind="sweep")
        assert sweep["error_code"] == "not_found"

    def test_bad_kind(self) -> None:
        result = get_workflow_run(1, kind="all")
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        assert result["param"] == "kind"


class TestListWorkflowRuns:
    @pytest.fixture
    def seeded(self) -> dict[str, Any]:
        first = _run("completed", name="first")
        sweep_id, cells = _sweep(["running", "pending"])
        last = _run("running", name="last")
        conn = _conn()
        try:  # distinct start times; creation can share a millisecond
            for table, row_id, second in (
                ("workflow_runs", first, 1),
                ("sweep_runs", sweep_id, 2),
                ("workflow_runs", last, 3),
            ):
                conn.execute(
                    f"UPDATE {table} SET started_at = ? WHERE id = ?",
                    (f"2026-01-01T00:00:0{second}.000Z", row_id),
                )
            conn.commit()
        finally:
            conn.close()
        return {"first": first, "sweep": sweep_id, "cells": cells, "last": last}

    def test_all_lists_runs_and_sweeps_newest_first_without_cells(
        self, seeded: dict[str, Any]
    ) -> None:
        result = list_workflow_runs()
        assert result["success"] is True, result
        listed = [(r["kind"], r["run_id"]) for r in result["runs"]]
        assert listed == [
            ("workflow", seeded["last"]),
            ("sweep", seeded["sweep"]),
            ("workflow", seeded["first"]),
        ]
        assert result["count"] == 3
        entry = result["runs"][0]
        assert entry["workflow"] == "last"
        assert entry["status"] == "running"
        assert entry["triggered_by"] == "mcp"
        assert "started_at" in entry and "completed_at" in entry

    def test_kind_filter(self, seeded: dict[str, Any]) -> None:
        sweeps = list_workflow_runs(kind="sweep")
        assert [r["run_id"] for r in sweeps["runs"]] == [seeded["sweep"]]
        plain = list_workflow_runs(kind="workflow")
        assert [r["run_id"] for r in plain["runs"]] == [seeded["last"], seeded["first"]]

    def test_status_filter(self, seeded: dict[str, Any]) -> None:
        running = list_workflow_runs(status="running")
        assert [(r["kind"], r["run_id"]) for r in running["runs"]] == [
            ("workflow", seeded["last"]),
            ("sweep", seeded["sweep"]),
        ]
        assert list_workflow_runs(status="failed")["runs"] == []

    def test_limit(self, seeded: dict[str, Any]) -> None:
        result = list_workflow_runs(limit=2)
        assert result["count"] == 2
        assert [r["run_id"] for r in result["runs"]] == [
            seeded["last"],
            seeded["sweep"],
        ]

    @pytest.mark.parametrize(
        ("kwargs", "param"),
        [
            ({"kind": "cells"}, "kind"),
            ({"limit": 0}, "limit"),
            ({"status": "bogus"}, "status"),
        ],
    )
    def test_bad_arguments(self, kwargs: dict[str, Any], param: str) -> None:
        result = list_workflow_runs(**kwargs)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        assert result["param"] == param
