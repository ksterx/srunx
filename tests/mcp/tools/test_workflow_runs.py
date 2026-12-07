"""Tests for :mod:`srunx.mcp.tools.workflow_runs`."""

from __future__ import annotations

import contextlib
import functools
import threading
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import anyio
import pytest
import yaml

from srunx.mcp.tools.workflow_runs import (
    cancel_workflow_run,
    get_workflow_run,
    list_workflow_runs,
)
from srunx.mcp.tools.workflows import run_workflow as run_workflow_tool
from srunx.runtime.workflow.control import RunControl, RunKind, WorkflowCancelled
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
        run_id = _run("running")  # created before run locks: never had one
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


# -- cancel (T7.10) -----------------------------------------------------------


def _status(run_id: int, table: str = "workflow_runs") -> str:
    conn = _conn()
    try:
        return str(
            conn.execute(
                f"SELECT status FROM {table} WHERE id = ?", (run_id,)
            ).fetchone()[0]
        )
    finally:
        conn.close()


def _snapshot(table: str, run_id: int) -> dict[str, Any]:
    conn = _conn()
    try:
        return dict(
            conn.execute(f"SELECT * FROM {table} WHERE id = ?", (run_id,)).fetchone()
        )
    finally:
        conn.close()


def _cells_snapshot(sweep_id: int) -> list[dict[str, Any]]:
    conn = _conn()
    try:
        return [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM workflow_runs WHERE sweep_run_id = ? ORDER BY id",
                (sweep_id,),
            ).fetchall()
        ]
    finally:
        conn.close()


def _write_clusters() -> None:
    import os

    from srunx.common.config import clear_settings_cache

    path = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
    path.write_text(
        'default_cluster = "local"\n\n'
        "[clusters.local]\n"
        'transport = "local"\n\n'
        "[clusters.pyxis]\n"
        'transport = "ssh"\n'
        'hostname = "pyxis.example.com"\n'
        'username = "u"\n'
    )
    clear_settings_cache()


@pytest.fixture
def scheduler() -> Iterator[MagicMock]:
    """The cancel tool's transport; ``job_ops.cancel`` records scancels."""
    job_ops = MagicMock(name="job_ops")
    opened: list[str | None] = []

    @contextlib.contextmanager
    def fake_transport(cluster: str | None, **_kw: Any) -> Iterator[Any]:
        opened.append(cluster)
        yield SimpleNamespace(job_ops=job_ops)

    with patch(
        "srunx.mcp.tools.workflow_runs.mcp_transport", side_effect=fake_transport
    ):
        job_ops.opened = opened
        yield job_ops


def _set_running(run_id: int) -> None:
    from srunx.observability.storage.connection import transaction
    from srunx.runtime.sweep.state_service import WorkflowRunStateService

    conn = _conn()
    try:
        with transaction(conn, "IMMEDIATE"):
            WorkflowRunStateService.update(
                conn=conn,
                workflow_run_id=run_id,
                from_status="pending",
                to_status="running",
            )
    finally:
        conn.close()


class _CancellableRunner:
    """Patched ``WorkflowRunner.run``: runs until its control is cancelled."""

    def __init__(self, job_id: str | None = None, *, runs: int = 1) -> None:
        self.started = threading.Event()  # set once ``runs`` runners are going
        self.job_id = job_id
        self.runs = runs
        self.controls: list[RunControl] = []
        self._lock = threading.Lock()

    def __call__(self, **kwargs: Any) -> dict[str, Any]:
        control: RunControl = kwargs["control"]
        _set_running(kwargs["workflow_run_id"])
        if self.job_id is not None:
            with control.submission():
                control.record_submitted(self.job_id)
        with self._lock:
            self.controls.append(control)
            if len(self.controls) == self.runs:
                self.started.set()
        assert control.wait(10), "never cancelled"
        raise WorkflowCancelled("cancelled")


def _start_blocked(tmp_path: Path, runner: _CancellableRunner, **kw: Any) -> Any:
    with patch("srunx.runtime.workflow.runner.WorkflowRunner.run", side_effect=runner):
        started = run_workflow(
            str(_write_workflow(tmp_path)), cluster="local", wait_seconds=0, **kw
        )
        assert started["success"] is True, started
    return started


def _background(kind: RunKind, run_id: int) -> Any:
    from srunx.runtime.workflow.background import REGISTRY

    run = REGISTRY.get(kind, run_id)
    assert run is not None
    return run


class TestCancelWorkflowRunTool:
    def test_cancels_an_in_process_plain_run(
        self, tmp_path: Path, scheduler: MagicMock
    ) -> None:
        runner = _CancellableRunner(job_id="555")
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.run", side_effect=runner
        ):
            started = run_workflow(
                str(_write_workflow(tmp_path)), cluster="local", wait_seconds=0
            )
            assert runner.started.wait(5)
            result = cancel_workflow_run(started["run_id"], cluster="local")
            run = _background("workflow", started["run_id"])
            assert run.done.wait(10)

        assert result["success"] is True, result
        assert result["kind"] == "workflow"
        assert result["run_id"] == started["run_id"]
        assert result["status"] == "cancelled"
        assert result["cancelled_job_ids"] == ["555"]
        assert result["warnings"] == []
        scheduler.cancel.assert_called_once_with("555")
        assert scheduler.opened == ["local"]
        assert runner.controls[0].cancel_event.is_set()

    @pytest.mark.parametrize("kind", ["workflow", "sweep"])
    def test_final_status_is_cancelled_after_worker_exit(
        self, tmp_path: Path, scheduler: MagicMock, kind: RunKind
    ) -> None:
        # A sweep's two cells are both running before the cancel arrives.
        runner = _CancellableRunner(runs=2 if kind == "sweep" else 1)
        extra: dict[str, Any] = {}
        if kind == "sweep":
            extra["sweep"] = {"matrix": {"lr": [0.1, 0.01]}, "max_parallel": 2}
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.run", side_effect=runner
        ):
            started = run_workflow(
                str(_write_workflow(tmp_path)),
                cluster="local",
                wait_seconds=0,
                **extra,
            )
            run_id = started["sweep_run_id" if kind == "sweep" else "run_id"]
            assert runner.started.wait(5)
            result = cancel_workflow_run(run_id, kind=kind, cluster="local")
            run = _background(kind, run_id)
            assert run.done.wait(10)

        assert result["success"] is True, result
        assert run.exception is None
        if kind == "workflow":
            assert _status(run_id) == "cancelled"
            assert get_workflow_run(run_id)["status"] == "cancelled"
        else:
            sweep = _snapshot("sweep_runs", run_id)
            assert sweep["status"] == "cancelled"
            assert sweep["cells_cancelled"] == 2
            assert sweep["cells_failed"] == 0
            assert {c["status"] for c in _cells_snapshot(run_id)} == {"cancelled"}
        assert get_workflow_run(run_id, kind=kind)["orphaned"] is False

    def test_cancels_an_orphaned_run(self, scheduler: MagicMock) -> None:
        run_id = _run("running")
        _job("701", run_id, name="train")
        record_run_target(
            run_id,
            RunTarget(cluster="local", scheduler_key="local", project_root=None),
        )
        _lock_file("workflow", run_id, held=False)
        assert get_workflow_run(run_id)["orphaned"] is True

        result = cancel_workflow_run(run_id, cluster="local")

        assert result["success"] is True, result
        assert result["cancelled_job_ids"] == ["701"]
        assert _status(run_id) == "cancelled"
        assert get_workflow_run(run_id)["orphaned"] is False

    def test_scancel_failure_becomes_a_warning(self, scheduler: MagicMock) -> None:
        run_id = _run("running")
        _job("801", run_id, name="train")
        record_run_target(
            run_id,
            RunTarget(cluster="local", scheduler_key="local", project_root=None),
        )
        scheduler.cancel.side_effect = RuntimeError("scancel: invalid job id")
        result = cancel_workflow_run(run_id, cluster="local")
        assert result["success"] is True, result
        assert result["warnings"] == ["train: scancel: invalid job id"]
        assert _status(run_id) == "cancelled"

    def test_already_terminal(self, scheduler: MagicMock) -> None:
        run_id = _run("completed")
        record_run_target(
            run_id,
            RunTarget(cluster="local", scheduler_key="local", project_root=None),
        )
        result = cancel_workflow_run(run_id, cluster="local")
        assert result["success"] is False
        assert result["error_code"] == "already_terminal"
        assert result["status"] == "completed"
        scheduler.cancel.assert_not_called()

    def test_not_found(self, scheduler: MagicMock) -> None:
        result = cancel_workflow_run(404, cluster="local")
        assert result["error_code"] == "not_found"
        sweep = cancel_workflow_run(404, kind="sweep", cluster="local")
        assert sweep["error_code"] == "not_found"
        assert scheduler.opened == []

    def test_cluster_is_required(self, scheduler: MagicMock) -> None:
        run_id = _run("running")
        result = cancel_workflow_run(run_id, cluster=None)
        assert result["success"] is False
        assert _status(run_id) == "running"
        assert scheduler.opened == []

    def test_mount_locks_free_after_cancel(self, tmp_path: Path) -> None:
        """An SSH run holding its mount lock releases it once cancelled."""
        from srunx.sync.lock import acquire_sync_lock
        from tests.mcp.tools.test_workflows import _write_project, _write_user_config

        _write_user_config()
        root = _write_project(tmp_path)
        script = root / "step.sbatch"
        script.write_text("#!/bin/bash\necho hi\n")
        wf = tmp_path / "shell.yaml"
        wf.write_text(
            yaml.dump(
                {"name": "shell_wf", "jobs": [{"name": "a", "path": str(script)}]}
            )
        )
        submitted = threading.Event()

        def blocking_executor_run(job: Any, **kwargs: Any) -> Any:
            control: RunControl = kwargs["control"]
            with control.submission():
                job.job_id = "901"
                control.record_submitted("901")
            submitted.set()
            assert control.wait(10)
            raise WorkflowCancelled("cancelled")

        executor = MagicMock(name="executor")
        executor.run.side_effect = blocking_executor_run
        scancelled: list[str] = []
        with (
            patch("srunx.slurm.clients.ssh.SlurmSSHClient.__init__", return_value=None),
            patch(
                "srunx.slurm.clients.ssh.SlurmSSHClient.connection_spec",
                new=MagicMock(),
            ),
            patch(
                "srunx.slurm.clients.ssh.SlurmSSHClient.disconnect", new=lambda s: None
            ),
            patch(
                "srunx.slurm.clients.ssh.SlurmSSHClient.cancel",
                new=lambda s, job_id: scancelled.append(job_id),
            ),
            patch("srunx.slurm.ssh_executor.SlurmSSHExecutorPool") as pool_cls,
        ):
            pool_cls.return_value.lease.side_effect = lambda: contextlib.nullcontext(
                executor
            )
            started = run_workflow(
                str(wf),
                cluster="pyxis",
                project=str(root),
                sync=False,
                wait_seconds=0,
            )
            assert started["success"] is True, started
            assert submitted.wait(5)
            result = cancel_workflow_run(started["run_id"], cluster="pyxis")
            run = _background("workflow", started["run_id"])
            assert run.done.wait(10)

        assert result["success"] is True, result
        assert scancelled == ["901"]
        executor.cancel.assert_called_with("901")  # the worker's own sweep-up
        assert _status(started["run_id"]) == "cancelled"
        with acquire_sync_lock("pyxis", "cookbook2", timeout=0.5):
            pass


class TestCancelTargetMismatch:
    """A cancel aimed at the wrong cluster changes nothing at all."""

    @pytest.fixture(autouse=True)
    def _clusters(self) -> None:
        _write_clusters()

    def test_in_process_run_without_jobs(
        self, tmp_path: Path, scheduler: MagicMock
    ) -> None:
        runner = _CancellableRunner()
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.run", side_effect=runner
        ):
            started = run_workflow(
                str(_write_workflow(tmp_path)), cluster="local", wait_seconds=0
            )
            assert runner.started.wait(5)
            run_id = started["run_id"]
            before = _snapshot("workflow_runs", run_id)
            try:
                result = cancel_workflow_run(run_id, cluster="pyxis")
                assert result["success"] is False
                assert result["error_code"] == "target_mismatch"
                assert result["expected"] == "pyxis"
                assert result["recorded"] == "local"
                assert not runner.controls[0].cancel_event.is_set()
                assert _snapshot("workflow_runs", run_id) == before
                assert scheduler.opened == []
                scheduler.cancel.assert_not_called()
            finally:
                runner.controls[0].request_cancel()
            assert _background("workflow", run_id).done.wait(10)

    def test_run_with_jobs_on_another_cluster(self, scheduler: MagicMock) -> None:
        run_id = _run("running")
        _job("111", run_id, name="train")  # scheduler key ssh:pyxis, no record
        before = _snapshot("workflow_runs", run_id)
        result = cancel_workflow_run(run_id, cluster="local")
        assert result["error_code"] == "target_mismatch"
        assert result["expected"] == "local"
        assert result["recorded"] == "ssh:pyxis"
        assert _snapshot("workflow_runs", run_id) == before
        assert scheduler.opened == []

    def test_run_without_record_or_jobs_is_refused(self, scheduler: MagicMock) -> None:
        run_id = _run("running")
        result = cancel_workflow_run(run_id, cluster="local")
        assert result["error_code"] == "target_mismatch"
        assert "recorded" not in result
        assert _status(run_id) == "running"
        assert scheduler.opened == []

    def test_sweep(self, scheduler: MagicMock) -> None:
        sweep_id, cells = _sweep(["running", "pending"])
        _job("121", cells[0], name="train")
        _record_sweep_target(sweep_id, cluster="pyxis")
        before = (_snapshot("sweep_runs", sweep_id), _cells_snapshot(sweep_id))
        result = cancel_workflow_run(sweep_id, kind="sweep", cluster="local")
        assert result["error_code"] == "target_mismatch"
        assert result["recorded"] == "pyxis"
        assert (_snapshot("sweep_runs", sweep_id), _cells_snapshot(sweep_id)) == before
        assert scheduler.opened == []
