"""Tests for :mod:`srunx.runtime.workflow.ownership`."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from srunx.runtime.workflow.control import WorkflowCancelled
from srunx.runtime.workflow.ownership import create_owned_run, release_when_final
from srunx.runtime.workflow.run_lock import is_run_lock_held, try_acquire_run_lock


@pytest.fixture(autouse=True)
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    from srunx.observability.storage.connection import init_db

    yield init_db()


def _create_row() -> int:
    from srunx.observability.storage.connection import open_connection
    from srunx.observability.storage.repositories.workflow_runs import (
        WorkflowRunRepository,
    )

    conn = open_connection()
    try:
        run_id = WorkflowRunRepository(conn).create(
            workflow_name="w", yaml_path=None, args=None, triggered_by="cli"
        )
        WorkflowRunRepository(conn).update_status(run_id, "running")
        return run_id
    finally:
        conn.close()


def _status(run_id: int) -> str:
    from srunx.observability.storage.connection import open_connection

    conn = open_connection()
    try:
        row = conn.execute(
            "SELECT status FROM workflow_runs WHERE id = ?", (run_id,)
        ).fetchone()
    finally:
        conn.close()
    return str(row[0])


def _orphaned(run_id: int) -> bool | None:
    from srunx.mcp.tools.workflow_runs import _orphaned as probe
    from srunx.observability.storage.connection import open_connection

    conn = open_connection()
    try:
        return probe(conn, "workflow", run_id)
    finally:
        conn.close()


class TestCreateOwnedRun:
    def test_lock_is_held_when_the_rows_are_returned(self) -> None:
        run_id, lock = create_owned_run("workflow", _create_row)
        try:
            assert is_run_lock_held("workflow", run_id) is True
            assert try_acquire_run_lock("workflow", run_id) is None
        finally:
            lock.release()
        assert is_run_lock_held("workflow", run_id) is False

    def test_rows_are_created_under_the_creation_lock(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from srunx.runtime.workflow import run_lock as run_lock_mod

        def create() -> int:
            # The creation lock is held: a second taker times out.
            with pytest.raises(run_lock_mod.RunCreationLockTimeout):
                with run_lock_mod.run_creation_lock(timeout=0.05):
                    pass
            return _create_row()

        _run_id, lock = create_owned_run("workflow", create)
        lock.release()


class TestReleaseWhenFinal:
    def test_return_leaves_the_status_and_frees_the_lock(self) -> None:
        run_id, lock = create_owned_run("workflow", _create_row)
        with release_when_final("workflow", run_id, lock):
            assert is_run_lock_held("workflow", run_id) is True
        assert _status(run_id) == "running"
        assert is_run_lock_held("workflow", run_id) is False

    def test_exception_finalizes_failed_before_release(self) -> None:
        run_id, lock = create_owned_run("workflow", _create_row)
        with pytest.raises(RuntimeError, match="boom"):
            with release_when_final("workflow", run_id, lock):
                raise RuntimeError("boom")
        assert _status(run_id) == "failed"
        assert is_run_lock_held("workflow", run_id) is False
        assert _orphaned(run_id) is False

    def test_cancel_finalizes_cancelled(self) -> None:
        run_id, lock = create_owned_run("workflow", _create_row)
        with pytest.raises(WorkflowCancelled):
            with release_when_final("workflow", run_id, lock):
                raise WorkflowCancelled("stop")
        assert _status(run_id) == "cancelled"
        assert _orphaned(run_id) is False

    def test_interrupt_leaves_the_run_orphaned(self) -> None:
        """A teardown is not a failure: the run reads like a killed process."""
        run_id, lock = create_owned_run("workflow", _create_row)
        with pytest.raises(KeyboardInterrupt):
            with release_when_final("workflow", run_id, lock):
                raise KeyboardInterrupt
        assert _status(run_id) == "running"
        assert _orphaned(run_id) is True


class TestLockFailureAtCreation:
    """Taking the run lock is part of creating the run (review finding 1)."""

    def test_rows_are_marked_failed_and_the_error_raised(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from srunx.runtime.workflow import ownership

        def cannot_lock(*_a: object, **_kw: object) -> object:
            raise OSError("cannot create lock file")

        monkeypatch.setattr(ownership, "acquire_run_lock", cannot_lock)
        created: list[int] = []

        def create() -> int:
            created.append(_create_row())
            return created[0]

        with pytest.raises(OSError, match="cannot create lock file"):
            create_owned_run("workflow", create)
        assert _status(created[0]) == "failed"


class TestFinalStatusRetries:
    """A transient final-status write failure is retried (review finding 4)."""

    @pytest.fixture(autouse=True)
    def _no_backoff(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from srunx.runtime.workflow import ownership

        monkeypatch.setattr(ownership, "FINALIZE_BACKOFF_SECONDS", 0.0)

    def test_locked_database_is_retried_before_release(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import sqlite3

        from srunx.runtime.workflow import background

        real = background.finalize_failed
        calls: list[int] = []

        def flaky(*a: object, **kw: object) -> None:
            calls.append(1)
            if len(calls) < 3:
                raise sqlite3.OperationalError("database is locked")
            real(*a, **kw)  # type: ignore[arg-type]

        monkeypatch.setattr(background, "finalize_failed", flaky)
        run_id, lock = create_owned_run("workflow", _create_row)
        with pytest.raises(RuntimeError):
            with release_when_final("workflow", run_id, lock):
                raise RuntimeError("boom")
        assert len(calls) == 3
        assert _status(run_id) == "failed"
        assert _orphaned(run_id) is False

    def test_release_happens_even_when_every_try_fails(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import sqlite3

        from srunx.runtime.workflow import background

        calls: list[int] = []

        def broken(*_a: object, **_kw: object) -> None:
            calls.append(1)
            raise sqlite3.OperationalError("database is locked")

        monkeypatch.setattr(background, "finalize_failed", broken)
        run_id, lock = create_owned_run("workflow", _create_row)
        with pytest.raises(RuntimeError):
            with release_when_final("workflow", run_id, lock):
                raise RuntimeError("boom")
        assert len(calls) == 3
        assert is_run_lock_held("workflow", run_id) is False
        assert _orphaned(run_id) is True  # honestly ownerless
