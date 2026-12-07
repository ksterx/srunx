"""Tests for :mod:`srunx.web.services.sweep_submission`."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import anyio
import pytest

from srunx.runtime.workflow.run_lock import RunLock, acquire_run_lock, is_run_lock_held
from srunx.web.services.sweep_submission import run_sweep_background


@pytest.fixture(autouse=True)
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    from srunx.observability.storage.connection import init_db

    yield init_db()


def _sweep() -> int:
    from srunx.observability.storage.connection import open_connection
    from srunx.observability.storage.repositories.sweep_runs import (
        SweepRunRepository,
    )

    conn = open_connection()
    try:
        return SweepRunRepository(conn).create(
            name="s",
            matrix={"lr": [0.1, 0.01]},
            args=None,
            fail_fast=False,
            max_parallel=2,
            cell_count=2,
            submission_source="web",
            status="running",
        )
    finally:
        conn.close()


def _status(sweep_id: int) -> str:
    from srunx.observability.storage.connection import open_connection

    conn = open_connection()
    try:
        row = conn.execute(
            "SELECT status FROM sweep_runs WHERE id = ?", (sweep_id,)
        ).fetchone()
    finally:
        conn.close()
    return str(row[0])


def _orphaned(sweep_id: int) -> bool | None:
    from srunx.mcp.tools.workflow_runs import _orphaned as probe
    from srunx.observability.storage.connection import open_connection

    conn = open_connection()
    try:
        return probe(conn, "sweep", sweep_id)
    finally:
        conn.close()


class _Orchestrator:
    def __init__(self, body: Any) -> None:
        self._body = body

    async def arun_from_materialized(self, sweep_run_id: int) -> None:
        await self._body(sweep_run_id)


class TestRunSweepBackgroundOwnership:
    def test_lock_held_while_running_and_freed_once_final(self) -> None:
        sweep_id = _sweep()
        lock = acquire_run_lock("sweep", sweep_id)
        during: list[bool | None] = []

        async def body(sid: int) -> None:
            during.append(is_run_lock_held("sweep", sid))
            from srunx.observability.storage.connection import open_connection

            conn = open_connection()
            try:
                conn.execute(
                    "UPDATE sweep_runs SET status = 'completed' WHERE id = ?", (sid,)
                )
            finally:
                conn.close()

        anyio.run(run_sweep_background, _Orchestrator(body), sweep_id, None, lock)

        assert during == [True]
        assert _status(sweep_id) == "completed"
        assert is_run_lock_held("sweep", sweep_id) is False
        assert _orphaned(sweep_id) is False

    def test_crash_is_finalized_failed_before_release(self) -> None:
        sweep_id = _sweep()
        lock = acquire_run_lock("sweep", sweep_id)

        async def body(_sid: int) -> None:
            raise RuntimeError("orchestrator crashed")

        anyio.run(run_sweep_background, _Orchestrator(body), sweep_id, None, lock)

        assert _status(sweep_id) == "failed"
        assert is_run_lock_held("sweep", sweep_id) is False
        assert _orphaned(sweep_id) is False

    def test_shutdown_leaves_the_sweep_resumable(self) -> None:
        """Cancelled at app shutdown: released as is, read as orphaned."""
        sweep_id = _sweep()
        lock: RunLock = acquire_run_lock("sweep", sweep_id)
        started = anyio.Event()

        async def body(_sid: int) -> None:
            started.set()
            await anyio.sleep_forever()

        async def main() -> None:
            async with anyio.create_task_group() as tg:
                tg.start_soon(
                    run_sweep_background, _Orchestrator(body), sweep_id, None, lock
                )
                await started.wait()
                tg.cancel_scope.cancel()

        anyio.run(main)

        assert _status(sweep_id) == "running"
        assert _orphaned(sweep_id) is True
