"""Tests for :mod:`srunx.runtime.workflow.control`."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from pathlib import Path

import pytest

from srunx.runtime.workflow.control import RunControl, WorkflowCancelled


@pytest.fixture
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    from srunx.observability.storage.connection import init_db

    yield init_db()


def _create_run(sweep_run_id: int | None = None) -> int:
    from srunx.observability.storage.connection import (
        initialized_connection,
        transaction,
    )
    from srunx.observability.storage.repositories.workflow_runs import (
        WorkflowRunRepository,
    )

    with initialized_connection() as conn, transaction(conn, "IMMEDIATE"):
        return WorkflowRunRepository(conn).create(
            workflow_name="w",
            yaml_path=None,
            args=None,
            triggered_by="mcp",
            sweep_run_id=sweep_run_id,
        )


def _create_sweep() -> int:
    from srunx.observability.storage.connection import (
        initialized_connection,
        transaction,
    )
    from srunx.observability.storage.repositories.sweep_runs import (
        SweepRunRepository,
    )

    with initialized_connection() as conn, transaction(conn, "IMMEDIATE"):
        return SweepRunRepository(conn).create(
            name="s",
            matrix={"x": [1]},
            args=None,
            fail_fast=False,
            max_parallel=1,
            cell_count=1,
            submission_source="mcp",
        )


def _set_run_status(run_id: int, status: str) -> None:
    from srunx.observability.storage.connection import open_connection

    conn = open_connection()
    try:
        conn.execute(
            "UPDATE workflow_runs SET status = ? WHERE id = ?", (status, run_id)
        )
        conn.commit()
    finally:
        conn.close()


def _stamp_sweep_cancel(sweep_run_id: int) -> None:
    from srunx.observability.storage.connection import open_connection
    from srunx.observability.storage.repositories.sweep_runs import (
        SweepRunRepository,
    )

    conn = open_connection()
    try:
        SweepRunRepository(conn).request_cancel(sweep_run_id)
        conn.commit()
    finally:
        conn.close()


class TestRunControl:
    def test_not_cancelled_initially(self, db: Path) -> None:
        control = RunControl(kind="workflow", run_id=_create_run())
        assert control.is_cancelled() is False
        control.raise_if_cancelled()  # no error

    def test_event_cancels(self, db: Path) -> None:
        event = threading.Event()
        control = RunControl(kind="workflow", run_id=_create_run(), cancel_event=event)
        event.set()
        assert control.is_cancelled() is True
        with pytest.raises(WorkflowCancelled):
            control.raise_if_cancelled()

    def test_db_row_cancelled_by_another_connection(self, db: Path) -> None:
        run_id = _create_run()
        control = RunControl(kind="workflow", run_id=run_id, db_poll_seconds=0)
        assert control.is_cancelled() is False
        _set_run_status(run_id, "cancelled")
        assert control.is_cancelled() is True

    def test_db_read_is_throttled(self, db: Path) -> None:
        run_id = _create_run()
        now = [100.0]
        control = RunControl(
            kind="workflow", run_id=run_id, db_poll_seconds=5.0, clock=lambda: now[0]
        )
        assert control.is_cancelled() is False
        _set_run_status(run_id, "cancelled")
        now[0] += 1.0
        assert control.is_cancelled() is False  # within the throttle window
        now[0] += 5.0
        assert control.is_cancelled() is True

    def test_fresh_read_bypasses_the_throttle(self, db: Path) -> None:
        run_id = _create_run()
        control = RunControl(
            kind="workflow", run_id=run_id, db_poll_seconds=5.0, clock=lambda: 0.0
        )
        assert control.is_cancelled() is False
        _set_run_status(run_id, "cancelled")
        assert control.is_cancelled() is False  # cached
        assert control.is_cancelled(fresh=True) is True
        assert control.is_cancelled() is True  # remembered afterwards

    def test_sweep_drain_request_does_not_stop_a_running_cell(self, db: Path) -> None:
        """``cancel_requested_at`` only drains pending cells (CLI Ctrl+C)."""
        sweep_id = _create_sweep()
        cell_id = _create_run(sweep_run_id=sweep_id)
        control = RunControl(kind="workflow", run_id=cell_id, db_poll_seconds=0)
        _stamp_sweep_cancel(sweep_id)
        assert control.is_cancelled() is False
        _set_run_status(cell_id, "cancelled")  # a cancel of the running cell
        assert control.is_cancelled() is True

    def test_sweep_kind_sees_cancel_request(self, db: Path) -> None:
        sweep_id = _create_sweep()
        control = RunControl(kind="sweep", run_id=sweep_id, db_poll_seconds=0)
        assert control.is_cancelled() is False
        _stamp_sweep_cancel(sweep_id)
        assert control.is_cancelled() is True

    def test_db_cancel_of_a_cell_does_not_set_the_shared_event(self, db: Path) -> None:
        """A cell cancelled on its own must not stop the sibling cells."""
        sweep_id = _create_sweep()
        cell_id = _create_run(sweep_run_id=sweep_id)
        shared = threading.Event()
        control = RunControl(
            kind="workflow", run_id=cell_id, cancel_event=shared, db_poll_seconds=0
        )
        _set_run_status(cell_id, "cancelled")
        assert control.is_cancelled() is True
        assert not shared.is_set()

    def test_submission_raises_when_cancelled(self, db: Path) -> None:
        control = RunControl(kind="workflow", run_id=_create_run())
        control.request_cancel()
        with pytest.raises(WorkflowCancelled):
            with control.submission():
                pytest.fail("body must not run after a cancel")

    def test_submitted_ids_recorded_in_order(self, db: Path) -> None:
        control = RunControl(kind="workflow", run_id=_create_run())
        with control.submission():
            control.record_submitted("10")
        with control.submission():
            control.record_submitted("11_2")
            control.record_submitted("10")  # duplicates kept once
        assert control.submitted_ids == ("10", "11_2")

    def test_request_cancel_waits_for_an_inflight_submission(self, db: Path) -> None:
        """Cancel returns only after the submission it raced with is recorded."""
        control = RunControl(kind="workflow", run_id=_create_run())
        inside = threading.Event()
        release = threading.Event()
        cancel_returned = threading.Event()
        observed: list[tuple[str, ...]] = []

        def submitter() -> None:
            with control.submission():
                inside.set()
                release.wait(5)
                control.record_submitted("99")

        def canceller() -> None:
            control.request_cancel()
            observed.append(control.submitted_ids)
            cancel_returned.set()

        t1 = threading.Thread(target=submitter)
        t1.start()
        assert inside.wait(5)
        t2 = threading.Thread(target=canceller)
        t2.start()
        # The event is set at once, but the cancel blocks on the lock.
        assert control._event.wait(5)  # noqa: SLF001
        assert not cancel_returned.is_set()
        release.set()
        t1.join(5)
        t2.join(5)
        assert cancel_returned.is_set()
        assert observed == [("99",)]

    def test_wait_returns_early_on_cancel(self, db: Path) -> None:
        control = RunControl(kind="workflow", run_id=_create_run())
        control.request_cancel()
        assert control.wait(30) is True

    def test_wait_times_out_without_cancel(self, db: Path) -> None:
        control = RunControl(kind="workflow", run_id=_create_run())
        assert control.wait(0) is False

    def test_missing_db_is_not_a_cancel(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "none"))
        control = RunControl(kind="workflow", run_id=12345, db_poll_seconds=0)
        assert control.is_cancelled() is False
