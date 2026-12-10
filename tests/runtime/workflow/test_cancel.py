"""Tests for :mod:`srunx.runtime.workflow.cancel`."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from srunx.runtime.workflow.cancel import (
    RunAlreadyTerminalError,
    RunNotFoundError,
    RunTargetMismatchError,
    cancel_sweep_run,
    cancel_workflow_run,
    verify_run_target,
)
from srunx.runtime.workflow.control import RunControl
from srunx.runtime.workflow.run_context import RunTarget, record_run_target


@pytest.fixture(autouse=True)
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    from srunx.observability.storage.connection import init_db

    yield init_db()


def _conn():
    from srunx.observability.storage.connection import open_connection

    return open_connection()


def _run(status: str = "running", sweep_run_id: int | None = None) -> int:
    from srunx.observability.storage.repositories.workflow_runs import (
        WorkflowRunRepository,
    )

    conn = _conn()
    try:
        repo = WorkflowRunRepository(conn)
        run_id = repo.create(
            workflow_name="w",
            yaml_path=None,
            args=None,
            triggered_by="mcp",
            sweep_run_id=sweep_run_id,
        )
        if status != "pending":
            repo.update_status(run_id, status)
        conn.commit()
    finally:
        conn.close()
    return run_id


def _job(
    job_id: str,
    run_id: int,
    *,
    name: str = "j",
    key: str = "ssh:pyxis",
    status: str = "RUNNING",
) -> None:
    from srunx.observability.storage.repositories.jobs import JobRepository

    conn = _conn()
    try:
        JobRepository(conn).record_submission(
            job_id=job_id,
            name=name,
            status=status,
            submission_source="mcp",
            workflow_run_id=run_id,
            transport_type="ssh" if key.startswith("ssh:") else "local",
            profile_name=key.split(":", 1)[1] if key.startswith("ssh:") else None,
            scheduler_key=key,
        )
        conn.commit()
    finally:
        conn.close()


def _membership(run_id: int, name: str, job_id: str) -> None:
    from srunx.observability.storage.repositories.workflow_run_jobs import (
        WorkflowRunJobRepository,
    )

    conn = _conn()
    try:
        WorkflowRunJobRepository(conn).create(run_id, name, job_id=job_id)
        conn.commit()
    finally:
        conn.close()


def _status(run_id: int, table: str = "workflow_runs") -> str:
    conn = _conn()
    try:
        return conn.execute(
            f"SELECT status FROM {table} WHERE id = ?", (run_id,)
        ).fetchone()[0]
    finally:
        conn.close()


def _sweep(cells: list[str]) -> tuple[int, list[int]]:
    """A sweep with one cell per entry of *cells* (initial cell statuses)."""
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
        conn.commit()
    finally:
        conn.close()
    ids = []
    for status in cells:
        cell = _run("pending", sweep_run_id=sweep_id)
        if status == "running":
            _transition(cell, "pending", "running")
        ids.append(cell)
    return sweep_id, ids


def _transition(run_id: int, from_status: str, to_status: str) -> None:
    from srunx.observability.storage.connection import transaction
    from srunx.runtime.sweep.state_service import WorkflowRunStateService

    conn = _conn()
    try:
        with transaction(conn, "IMMEDIATE"):
            assert WorkflowRunStateService.update(
                conn=conn,
                workflow_run_id=run_id,
                from_status=from_status,
                to_status=to_status,
            )
    finally:
        conn.close()


class _Scheduler:
    def __init__(self, fail: set[str] | None = None) -> None:
        self.cancelled: list[str] = []
        self.fail = fail or set()

    def __call__(self, job_id: str) -> None:
        if job_id in self.fail:
            raise RuntimeError("scancel: invalid job id")
        self.cancelled.append(job_id)


class TestVerifyRunTarget:
    def test_recorded_target_matches(self) -> None:
        run_id = _run()
        record_run_target(run_id, RunTarget("pyxis", "ssh:pyxis", None))
        verify_run_target(
            "workflow", run_id, cluster="pyxis", scheduler_key="ssh:pyxis"
        )

    def test_recorded_target_mismatch_raises_and_changes_nothing(self) -> None:
        run_id = _run()
        _job("1", run_id)
        record_run_target(run_id, RunTarget("pyxis", "ssh:pyxis", None))
        with pytest.raises(RunTargetMismatchError) as info:
            verify_run_target(
                "workflow", run_id, cluster="other", scheduler_key="ssh:other"
            )
        assert info.value.expected == "other"
        assert info.value.recorded == "pyxis"
        assert _status(run_id) == "running"

    def test_run_without_jobs_is_checked_against_the_record(self) -> None:
        run_id = _run("pending")
        record_run_target(run_id, RunTarget("pyxis", "ssh:pyxis", None))
        with pytest.raises(RunTargetMismatchError):
            verify_run_target(
                "workflow", run_id, cluster="local", scheduler_key="local"
            )

    def test_falls_back_to_the_jobs_scheduler_keys(self) -> None:
        run_id = _run()
        _job("1", run_id, key="ssh:pyxis")
        verify_run_target(
            "workflow", run_id, cluster="pyxis", scheduler_key="ssh:pyxis"
        )
        with pytest.raises(RunTargetMismatchError):
            verify_run_target(
                "workflow", run_id, cluster="gmo", scheduler_key="ssh:gmo"
            )

    def test_no_record_and_no_jobs_is_refused(self) -> None:
        run_id = _run()
        with pytest.raises(RunTargetMismatchError) as info:
            verify_run_target(
                "workflow", run_id, cluster="pyxis", scheduler_key="ssh:pyxis"
            )
        assert info.value.recorded is None

    def test_sweep_target(self) -> None:
        from srunx.common.config import SrunxConfig, activate_config
        from srunx.runtime.sweep.context import record_sweep_context

        sweep_id, _ = _sweep(["pending"])
        config = SrunxConfig()
        config.cluster = "pyxis"
        with activate_config(config):
            record_sweep_context(sweep_id, scheduler_key="ssh:pyxis")
        verify_run_target("sweep", sweep_id, cluster="pyxis", scheduler_key="ssh:pyxis")
        with pytest.raises(RunTargetMismatchError):
            verify_run_target(
                "sweep", sweep_id, cluster="other", scheduler_key="ssh:other"
            )

    def test_unknown_run(self) -> None:
        with pytest.raises(RunNotFoundError):
            verify_run_target(
                "workflow", 4242, cluster="pyxis", scheduler_key="ssh:pyxis"
            )


class TestCancelWorkflowRun:
    def test_cancels_every_known_job_and_marks_the_run(self) -> None:
        run_id = _run()
        _job("10", run_id, name="a")
        _membership(run_id, "a", "10")
        _job("11", run_id, name="b")  # jobs.workflow_run_id only
        control = RunControl(kind="workflow", run_id=run_id)
        control.record_submitted("12")  # submitted, not yet in the DB
        scheduler = _Scheduler()

        result = cancel_workflow_run(run_id, cancel_job=scheduler, control=control)

        assert scheduler.cancelled == ["10", "11", "12"]
        assert result.cancelled_job_ids == ("10", "11", "12")
        assert result.status == "cancelled"
        assert _status(run_id) == "cancelled"
        assert control.is_cancelled()

    def test_scancel_failure_is_a_warning(self) -> None:
        run_id = _run()
        _job("10", run_id, name="a")
        result = cancel_workflow_run(run_id, cancel_job=_Scheduler(fail={"10"}))
        assert result.warnings == ("a: scancel: invalid job id",)
        assert _status(run_id) == "cancelled"

    def test_jobs_that_already_ended_do_not_fail_the_cancel(self) -> None:
        """#283: with ``scancel -v`` an ended job is reported, not cancelled.

        A job recorded as finished that the controller has forgotten
        (``Invalid job id``) and one that is completing or completed are
        neither cancelled nor warnings; the run still ends ``cancelled`` and
        the running job is cancelled.
        """
        import subprocess
        from unittest.mock import patch

        from srunx.slurm.clients.local import LocalClient

        run_id = _run()
        _job("10", run_id, name="a", key="local", status="COMPLETED")
        _job("11", run_id, name="b", key="local")
        _job("12", run_id, name="c", key="local")
        ended = {
            "10": "Invalid job id specified",
            "11": "Job/step already completing or completed",
        }

        def scancel(argv: list[str], **_kw: Any) -> subprocess.CompletedProcess:
            job_id = argv[-1]
            stderr = f"scancel: Terminating job {job_id}\n"
            if job_id in ended:
                stderr += (
                    f"scancel: error: Kill job error on job id {job_id}: "
                    f"{ended[job_id]}\n"
                )
            return subprocess.CompletedProcess(argv, 0, "", stderr)

        with patch(
            "srunx.slurm.clients.local.subprocess.run", side_effect=scancel
        ) as run:
            result = cancel_workflow_run(run_id, cancel_job=LocalClient().cancel)

        assert run.call_count == 3
        assert result.cancelled_job_ids == ("12",)
        assert result.warnings == ()
        assert result.status == "cancelled"
        assert _status(run_id) == "cancelled"

    @pytest.mark.parametrize("end_state", ["BOOT_FAIL", "DEADLINE"])
    def test_unknown_job_recorded_ended_is_no_warning(self, end_state: str) -> None:
        """#298: every recorded end state counts as ended, not only those
        JobStatus or the old terminal set had."""
        from srunx.common.exceptions import JobNotFoundError

        run_id = _run()
        _job("10", run_id, name="a", status=end_state)

        def forgotten(job_id: str) -> None:
            raise JobNotFoundError(f"Job {job_id} not found")

        result = cancel_workflow_run(run_id, cancel_job=forgotten)

        assert result.cancelled_job_ids == ()
        assert result.warnings == ()
        assert _status(run_id) == "cancelled"

    def test_unknown_job_last_recorded_running_is_a_warning(self) -> None:
        """scancel may be asking another cluster than sbatch used, so an id it
        does not know only counts as ended when the run recorded it ended."""
        import subprocess
        from unittest.mock import patch

        from srunx.slurm.clients.local import LocalClient

        run_id = _run()
        _job("10", run_id, name="a", key="local", status="RUNNING")
        answer = subprocess.CompletedProcess(
            ["scancel"],
            0,
            "",
            "scancel: Terminating job 10\n"
            "scancel: error: Kill job error on job id 10: Invalid job id specified\n",
        )
        with patch("srunx.slurm.clients.local.subprocess.run", return_value=answer):
            result = cancel_workflow_run(run_id, cancel_job=LocalClient().cancel)
        assert result.cancelled_job_ids == ()
        assert len(result.warnings) == 1
        warning = result.warnings[0]
        assert warning.startswith("a: ") and "10" in warning
        assert "RUNNING" in warning and "does not know" in warning
        assert _status(run_id) == "cancelled"

    def test_an_unconfirmed_cancel_is_a_warning(self) -> None:
        """scancel confirmed nothing for the job: not counted as cancelled."""
        import subprocess
        from unittest.mock import patch

        from srunx.slurm.clients.local import LocalClient

        run_id = _run()
        _job("10", run_id, name="a", key="local")
        answer = subprocess.CompletedProcess(["scancel"], 0, "", "")
        with patch("srunx.slurm.clients.local.subprocess.run", return_value=answer):
            result = cancel_workflow_run(run_id, cancel_job=LocalClient().cancel)
        assert result.cancelled_job_ids == ()
        assert len(result.warnings) == 1 and result.warnings[0].startswith("a: ")
        assert _status(run_id) == "cancelled"

    def test_emits_status_event_and_closes_watches(self) -> None:
        from srunx.observability.storage.repositories.watches import WatchRepository

        run_id = _run()
        conn = _conn()
        try:
            watch_id = WatchRepository(conn).create(
                kind="workflow_run", target_ref=f"workflow_run:{run_id}"
            )
            conn.commit()
        finally:
            conn.close()

        cancel_workflow_run(run_id, cancel_job=_Scheduler())

        conn = _conn()
        try:
            events = conn.execute(
                "SELECT payload FROM events WHERE source_ref = ?",
                (f"workflow_run:{run_id}",),
            ).fetchall()
            closed = conn.execute(
                "SELECT closed_at FROM watches WHERE id = ?", (watch_id,)
            ).fetchone()[0]
        finally:
            conn.close()
        assert len(events) == 1
        assert closed is not None

    def test_retries_once_when_the_status_moved(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from srunx.runtime.workflow import cancel as cancel_mod

        run_id = _run("running")
        _job("10", run_id)
        real = cancel_mod._run_status
        reads: list[str | None] = []

        def stale_first(conn, kind, rid):  # read "pending"; the runner moved on
            value = "pending" if not reads else real(conn, kind, rid)
            reads.append(value)
            return value

        monkeypatch.setattr(cancel_mod, "_run_status", stale_first)
        result = cancel_workflow_run(run_id, cancel_job=_Scheduler())
        assert result.status == "cancelled"
        assert _status(run_id) == "cancelled"

    def test_run_is_cancelled_before_any_scancel(self) -> None:
        run_id = _run()
        _job("10", run_id)
        seen: list[str] = []

        cancel_workflow_run(run_id, cancel_job=lambda jid: seen.append(_status(run_id)))
        assert seen == ["cancelled"]

    def test_not_found_and_terminal(self) -> None:
        with pytest.raises(RunNotFoundError):
            cancel_workflow_run(999, cancel_job=_Scheduler())
        run_id = _run("completed")
        scheduler = _Scheduler()
        with pytest.raises(RunAlreadyTerminalError) as info:
            cancel_workflow_run(run_id, cancel_job=scheduler)
        assert info.value.status == "completed"
        assert scheduler.cancelled == []


class TestCancelSweepRun:
    def test_live_orchestrator_is_asked_to_cancel(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from srunx.runtime.sweep import orchestrator as orch_mod

        sweep_id, (running, _pending) = _sweep(["running", "pending"])
        _job("50", running)
        calls: list[str] = []

        class _Live:
            def request_cancel_all(self) -> None:
                calls.append("request_cancel_all")
                orch_mod.drain_sweep_pending_cells(sweep_id)

        monkeypatch.setattr(
            orch_mod,
            "get_active_orchestrator",
            lambda i: _Live() if i == sweep_id else None,
        )
        scheduler = _Scheduler()
        result = cancel_sweep_run(sweep_id, cancel_job=scheduler)

        assert calls == ["request_cancel_all"]
        assert scheduler.cancelled == ["50"]
        assert result.cancelled_job_ids == ("50",)
        # The live runner owns the running cell's final transition.
        assert _status(running) == "running"

    def test_cell_that_stops_at_once_still_has_its_jobs_scancelled(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from srunx.runtime.sweep import orchestrator as orch_mod

        sweep_id, (running,) = _sweep(["running"])
        _job("51", running)

        class _Live:
            def request_cancel_all(self) -> None:
                # The cell's runner reacts before the service collects ids.
                _transition(running, "running", "cancelled")

        monkeypatch.setattr(
            orch_mod,
            "get_active_orchestrator",
            lambda i: _Live() if i == sweep_id else None,
        )
        scheduler = _Scheduler()
        result = cancel_sweep_run(sweep_id, cancel_job=scheduler)
        assert scheduler.cancelled == ["51"]
        assert result.cancelled_job_ids == ("51",)

    def test_without_orchestrator_drains_and_scancels_running_cells(self) -> None:
        sweep_id, (running, pending) = _sweep(["running", "pending"])
        _job("60", running)
        scheduler = _Scheduler()

        result = cancel_sweep_run(sweep_id, cancel_job=scheduler)

        assert scheduler.cancelled == ["60"]
        assert _status(pending) == "cancelled"
        conn = _conn()
        try:
            stamped = conn.execute(
                "SELECT cancel_requested_at FROM sweep_runs WHERE id = ?", (sweep_id,)
            ).fetchone()[0]
        finally:
            conn.close()
        assert stamped is not None
        assert result.kind == "sweep"

    def test_running_cells_of_a_live_owner_are_cancelled_before_scancel(
        self,
    ) -> None:
        """Owner in another process: its runners must see the cancel in the DB.

        A cell row still ``running`` when its job ends ``CANCELLED`` would be
        recorded as a failure by the owner's runner.
        """
        from srunx.runtime.workflow.run_lock import acquire_run_lock

        sweep_id, (running,) = _sweep(["running"])
        _job("61", running)
        owner = acquire_run_lock("sweep", sweep_id)  # alive elsewhere
        seen: list[str] = []
        try:
            cancel_sweep_run(
                sweep_id, cancel_job=lambda jid: seen.append(_status(running))
            )
        finally:
            owner.release()
        assert seen == ["cancelled"]
        assert _status(running) == "cancelled"

    def test_orphaned_sweep_cells_are_finalized(self) -> None:
        from srunx.runtime.workflow.run_lock import try_acquire_run_lock

        sweep_id, (running,) = _sweep(["running"])
        lock = try_acquire_run_lock("sweep", sweep_id)  # leaves the lock file
        assert lock is not None
        lock.release()  # owner died

        result = cancel_sweep_run(sweep_id, cancel_job=_Scheduler())

        assert _status(running) == "cancelled"
        assert result.status == "cancelled"
        assert _status(sweep_id, "sweep_runs") == "cancelled"

    def test_not_found_and_terminal(self) -> None:
        with pytest.raises(RunNotFoundError):
            cancel_sweep_run(999, cancel_job=_Scheduler())
        sweep_id, _ = _sweep(["pending"])
        conn = _conn()
        try:
            conn.execute(
                "UPDATE sweep_runs SET status='completed' WHERE id = ?", (sweep_id,)
            )
            conn.commit()
        finally:
            conn.close()
        with pytest.raises(RunAlreadyTerminalError):
            cancel_sweep_run(sweep_id, cancel_job=_Scheduler())


class TestCancelRace:
    def test_job_submitted_during_cancel_is_cancelled(self) -> None:
        """Worker past the cancel check, cancel arrives, then sbatch returns."""
        run_id = _run()
        event = threading.Event()
        control = RunControl(kind="workflow", run_id=run_id, cancel_event=event)
        barrier = threading.Barrier(2)
        scheduler = _Scheduler()
        result: dict[str, Any] = {}

        def worker() -> None:
            with control.submission():  # the cancel check has passed
                barrier.wait(5)
                # Hold "sbatch" open until the cancel has been requested.
                assert event.wait(5)
                _job("777", run_id)
                control.record_submitted("777")

        def canceller() -> None:
            barrier.wait(5)
            result["r"] = cancel_workflow_run(
                run_id, cancel_job=scheduler, control=control
            )

        threads = [threading.Thread(target=worker), threading.Thread(target=canceller)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)

        assert scheduler.cancelled == ["777"]
        assert result["r"].cancelled_job_ids == ("777",)
        assert _status(run_id) == "cancelled"


class TestCancelJobsSchedulerFilter:
    def test_only_jobs_on_the_given_scheduler_are_cancelled(self) -> None:
        from srunx.runtime.workflow.cancel import _cancel_jobs

        calls: list[str] = []
        cancelled, warnings = _cancel_jobs(
            [("1", "a", "ssh:a"), ("2", "b", "ssh:b"), ("3", "c", "")],
            calls.append,
            "ssh:a",
        )
        assert calls == ["1", "3"]
        assert cancelled == ["1", "3"]
        assert len(warnings) == 1 and "ssh:b" in warnings[0]

    def test_no_scheduler_key_cancels_every_job(self) -> None:
        from srunx.runtime.workflow.cancel import _cancel_jobs

        calls: list[str] = []
        _cancel_jobs([("1", "a", "ssh:a"), ("2", "b", "ssh:b")], calls.append)
        assert calls == ["1", "2"]


class TestCancelJobsPerScheduler:
    def test_each_job_goes_to_the_canceller_of_its_scheduler(self) -> None:
        from srunx.runtime.workflow.cancel import _cancel_jobs

        calls: list[tuple[str, str]] = []

        def cancel_for(key: str):
            return lambda job_id: calls.append((key, job_id))

        fallback: list[str] = []
        cancelled, warnings = _cancel_jobs(
            [("1", "a", "ssh:a"), ("2", "b", "ssh:b"), ("3", "c", "")],
            fallback.append,
            cancel_for=cancel_for,
        )
        assert calls == [("ssh:a", "1"), ("ssh:b", "2")]
        assert fallback == ["3"]  # no recorded scheduler: the default canceller
        assert cancelled == ["1", "2", "3"]
        assert warnings == []

    def test_an_unroutable_scheduler_is_a_warning(self) -> None:
        from srunx.runtime.workflow.cancel import _cancel_jobs

        def cancel_for(key: str):
            raise RuntimeError(f"cluster for {key} is not configured")

        cancelled, warnings = _cancel_jobs(
            [("1", "a", "ssh:gone")], lambda _j: None, cancel_for=cancel_for
        )
        assert cancelled == []
        assert len(warnings) == 1 and "ssh:gone" in warnings[0]

    def test_unknown_job_counts_as_ended_only_when_recorded_ended(self) -> None:
        from srunx.common.exceptions import JobNotFoundError
        from srunx.runtime.workflow.cancel import _cancel_jobs

        def unknown(job_id: str) -> None:
            raise JobNotFoundError(f"Job {job_id} not found")

        cancelled, warnings = _cancel_jobs(
            [("1", "a", "ssh:a"), ("2", "b", "ssh:a"), ("3", "c", "")],
            unknown,
            recorded={"1": "COMPLETED", "2": "RUNNING"},
        )
        assert cancelled == []
        assert len(warnings) == 2
        assert warnings[0].startswith("b: ") and "job 2" in warnings[0]
        assert warnings[1].startswith("c: ") and "job 3" in warnings[1]

    def test_an_unreachable_scheduler_is_tried_once(self) -> None:
        from srunx.common.exceptions import TransportConnectionError
        from srunx.runtime.workflow.cancel import _cancel_jobs

        calls: list[str] = []

        def down(job_id: str) -> None:
            calls.append(job_id)
            raise TransportConnectionError("connect timed out")

        ok: list[str] = []
        cancelled, warnings = _cancel_jobs(
            [("1", "a", "ssh:down"), ("2", "b", "ssh:down"), ("3", "c", "ssh:up")],
            lambda _j: None,
            cancel_for=lambda key: down if key == "ssh:down" else ok.append,
        )
        assert calls == ["1"]
        assert cancelled == ["3"] and ok == ["3"]
        assert len(warnings) == 2 and "skipped" in warnings[1]
