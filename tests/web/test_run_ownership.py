"""Tests for :mod:`srunx.web.run_ownership`."""

from __future__ import annotations

import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from srunx.runtime.workflow.run_lock import (
    acquire_run_lock,
    is_run_lock_held,
    run_lock_path,
)
from srunx.web.run_ownership import RunLockKeeper, adopt_open_web_runs


@pytest.fixture(autouse=True)
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    from srunx.observability.storage.connection import init_db

    yield init_db()


def _run(
    status: str = "pending",
    *,
    triggered_by: str = "web",
    watch: str | None = "open",
    sweep_run_id: int | None = None,
) -> int:
    from srunx.observability.storage.connection import open_connection
    from srunx.observability.storage.repositories.watches import WatchRepository
    from srunx.observability.storage.repositories.workflow_runs import (
        WorkflowRunRepository,
    )

    conn = open_connection()
    try:
        repo = WorkflowRunRepository(conn)
        run_id = repo.create(
            workflow_name="w",
            yaml_path=None,
            args=None,
            triggered_by=triggered_by,  # type: ignore[arg-type]
            sweep_run_id=sweep_run_id,
        )
        if status != "pending":
            repo.update_status(run_id, status)
        if watch is not None:
            watch_id = WatchRepository(conn).create(
                kind="workflow_run", target_ref=f"workflow_run:{run_id}"
            )
            if watch == "closed":
                WatchRepository(conn).close(watch_id)
    finally:
        conn.close()
    return run_id


def _set_status(run_id: int, status: str) -> None:
    from srunx.observability.storage.connection import open_connection

    conn = open_connection()
    try:
        conn.execute(
            "UPDATE workflow_runs SET status = ? WHERE id = ?", (status, run_id)
        )
    finally:
        conn.close()


class TestRunLockKeeper:
    def test_keeps_a_lock_until_the_row_is_final(self) -> None:
        keeper = RunLockKeeper(poll_seconds=60)
        run_id = _run("running")
        keeper.keep(acquire_run_lock("workflow", run_id))
        try:
            assert keeper.release_finished() == 0
            assert is_run_lock_held("workflow", run_id) is True
            _set_status(run_id, "completed")
            assert keeper.release_finished() == 1
            assert is_run_lock_held("workflow", run_id) is False
            assert not keeper.is_keeping("workflow", run_id)
        finally:
            keeper.release_all()

    def test_background_thread_releases_final_runs(self) -> None:
        keeper = RunLockKeeper(poll_seconds=0.05)
        run_id = _run("running")
        keeper.keep(acquire_run_lock("workflow", run_id))
        try:
            _set_status(run_id, "failed")
            deadline = time.monotonic() + 5
            while is_run_lock_held("workflow", run_id) and time.monotonic() < deadline:
                time.sleep(0.05)
            assert is_run_lock_held("workflow", run_id) is False
        finally:
            keeper.release_all()

    def test_release_all_leaves_unfinished_runs_orphaned(self) -> None:
        from srunx.mcp.tools.workflow_runs import _orphaned
        from srunx.observability.storage.connection import open_connection

        keeper = RunLockKeeper(poll_seconds=60)
        run_id = _run("running")
        keeper.keep(acquire_run_lock("workflow", run_id))
        keeper.release_all()
        conn = open_connection()
        try:
            assert _orphaned(conn, "workflow", run_id) is True
        finally:
            conn.close()


class TestAdoptOpenWebRuns:
    def test_adopts_an_unowned_web_run_with_an_open_watch(self) -> None:
        keeper = RunLockKeeper(poll_seconds=60)
        run_id = _run("running")
        acquire_run_lock("workflow", run_id).release()  # its Web process died
        try:
            assert adopt_open_web_runs(keeper) == [run_id]
            assert is_run_lock_held("workflow", run_id) is True
            _set_status(run_id, "completed")
            keeper.release_finished()
            assert is_run_lock_held("workflow", run_id) is False  # file kept
        finally:
            keeper.release_all()

    def test_skips_a_run_another_process_owns(self) -> None:
        keeper = RunLockKeeper(poll_seconds=60)
        run_id = _run("running")
        owner = acquire_run_lock("workflow", run_id)
        try:
            assert adopt_open_web_runs(keeper) == []
        finally:
            owner.release()
            keeper.release_all()

    def test_skips_runs_its_poller_does_not_drive(self) -> None:
        keeper = RunLockKeeper(poll_seconds=60)
        skipped = [
            _run("completed"),
            _run("running", watch=None),
            _run("running", watch="closed"),
            _run("running", triggered_by="cli"),
        ]
        try:
            assert adopt_open_web_runs(keeper) == []
            for run_id in skipped:
                assert not run_lock_path("workflow", run_id).exists()
        finally:
            keeper.release_all()

    def test_a_lockless_run_stays_lockless_after_adoption(self) -> None:
        """A run created before run locks gets no lasting lock file."""
        keeper = RunLockKeeper(poll_seconds=60)
        run_id = _run("running")
        try:
            assert adopt_open_web_runs(keeper) == [run_id]
            _set_status(run_id, "completed")
            keeper.release_finished()
            assert is_run_lock_held("workflow", run_id) is None
        finally:
            keeper.release_all()
