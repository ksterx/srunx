"""Tests for :mod:`srunx.runtime.workflow.background`."""

from __future__ import annotations

import contextlib
import contextvars
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from srunx.runtime.workflow.background import (
    BackgroundRunRegistry,
    MountOwner,
    finalize_cancelled,
    finalize_failed,
)
from srunx.runtime.workflow.control import RunControl, RunKind, WorkflowCancelled

_probe: contextvars.ContextVar[str] = contextvars.ContextVar("_probe", default="unset")


@pytest.fixture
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
        conn.commit()
    finally:
        conn.close()
    if status != "pending":
        _transition(run_id, "pending", status)
    return run_id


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


def _row(table: str, row_id: int) -> dict[str, Any]:
    conn = _conn()
    try:
        return dict(
            conn.execute(f"SELECT * FROM {table} WHERE id = ?", (row_id,)).fetchone()
        )
    finally:
        conn.close()


def _sweep(cells: list[str]) -> tuple[int, list[int]]:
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
    return sweep_id, [_run(s, sweep_run_id=sweep_id) for s in cells]


def _start(
    registry: BackgroundRunRegistry,
    target: Any,
    *,
    order: list[str],
    run_id: int = 1,
    kind: RunKind = "workflow",
    on_failure: Any = None,
    on_cancelled: Any = None,
    context: contextvars.Context | None = None,
):
    stack = contextlib.ExitStack()
    stack.callback(order.append, "resources closed")
    return registry.start(
        kind=kind,
        run_id=run_id,
        cluster="pyxis",
        held_mounts=(("pyxis", "ml"),),
        control=RunControl(kind="workflow", run_id=run_id, db_poll_seconds=3600),
        resources=stack,
        target=target,
        on_failure=on_failure or (lambda exc: order.append(f"failure:{exc}")),
        on_cancelled=on_cancelled or (lambda: order.append("cancelled")),
        context=context or contextvars.copy_context(),
    )


class TestBackgroundRunRegistry:
    def test_target_runs_in_the_given_context(self) -> None:
        token = _probe.set("call")
        try:
            ctx = contextvars.copy_context()
        finally:
            _probe.reset(token)
        seen: list[str] = []

        def target(control: RunControl) -> dict[str, Any]:
            seen.append(_probe.get())
            return {"ok": True}

        registry = BackgroundRunRegistry()
        run = _start(registry, target, order=[], context=ctx)
        assert run.done.wait(5)
        assert seen == ["call"]
        assert _probe.get() == "unset"

    def test_result_recorded_and_resources_closed_on_return(self) -> None:
        order: list[str] = []
        registry = BackgroundRunRegistry()
        run = _start(registry, lambda control: {"value": 1}, order=order)
        assert run.done.wait(5)
        assert run.result == {"value": 1}
        assert run.error is None
        assert order == ["resources closed"]
        assert registry.get("workflow", 1) is run

    def test_target_receives_the_control(self) -> None:
        got: list[RunControl] = []

        def target(control: RunControl) -> dict[str, Any]:
            got.append(control)
            return {}

        registry = BackgroundRunRegistry()
        run = _start(registry, target, order=[])
        assert run.done.wait(5)
        assert got == [run.control]

    def test_worker_is_a_daemon_thread(self) -> None:
        release = threading.Event()
        registry = BackgroundRunRegistry()
        run = _start(registry, lambda control: release.wait(5) and {}, order=[])
        assert run.thread is not None and run.thread.daemon
        assert run.is_alive()
        release.set()
        assert run.done.wait(5)
        assert not run.is_alive()

    def test_get_unknown(self) -> None:
        assert BackgroundRunRegistry().get("sweep", 5) is None


class TestFinishedRunsAreReleased:
    def test_failure_keeps_type_and_message_but_not_the_traceback(self) -> None:
        import gc
        import weakref

        class Heavy:  # stands in for a runner / SSH pool held by a frame
            pass

        refs: list[weakref.ref[Heavy]] = []

        def boom(control: RunControl) -> dict[str, Any]:
            heavy = Heavy()
            refs.append(weakref.ref(heavy))
            try:
                raise KeyError("inner")
            except KeyError as exc:
                raise RuntimeError("runner exploded") from exc

        run = _start(BackgroundRunRegistry(), boom, order=[])
        assert run.done.wait(5)
        assert run.thread is not None
        run.thread.join(5)
        gc.collect()
        assert isinstance(run.exception, RuntimeError)
        assert str(run.exception) == "runner exploded"
        assert run.error == "runner exploded"
        assert run.exception.__traceback__ is None
        assert run.exception.__cause__ is None
        assert run.exception.__context__ is None
        assert refs[0]() is None

    def test_finished_run_evicted_after_ttl_running_one_kept(self) -> None:
        now = [0.0]
        registry = BackgroundRunRegistry(
            finished_ttl_seconds=60.0, clock=lambda: now[0]
        )
        release = threading.Event()
        running = _start(
            registry, lambda control: release.wait(5) and {}, order=[], run_id=1
        )
        finished = _start(registry, lambda control: {}, order=[], run_id=2)
        assert finished.done.wait(5)
        now[0] = 59.0
        assert registry.get("workflow", 2) is finished
        now[0] = 61.0
        assert registry.get("workflow", 2) is None
        running_done = running.done
        assert registry.get("workflow", 1) is running  # never evicted
        release.set()
        assert running_done.wait(5)

    def test_finished_runs_beyond_the_cap_evicted_oldest_first(self) -> None:
        now = [0.0]
        registry = BackgroundRunRegistry(max_finished=2, clock=lambda: now[0])
        runs = []
        for run_id in (1, 2, 3):
            now[0] += 1.0
            run = _start(registry, lambda control: {}, order=[], run_id=run_id)
            assert run.done.wait(5)
            runs.append(run)
        assert registry.get("workflow", 1) is None
        assert registry.get("workflow", 2) is runs[1]
        assert registry.get("workflow", 3) is runs[2]


class TestWorkerFailureFinalizes:
    def test_on_failure_runs_before_resources_close(self) -> None:
        order: list[str] = []

        def boom(control: RunControl) -> dict[str, Any]:
            raise RuntimeError("runner exploded")

        run = _start(BackgroundRunRegistry(), boom, order=order)
        assert run.done.wait(5)
        assert order == ["failure:runner exploded", "resources closed"]
        assert run.error == "runner exploded"
        assert isinstance(run.exception, RuntimeError)

    def test_failing_finalizer_still_closes_resources(self) -> None:
        order: list[str] = []

        def bad_finalizer(exc: BaseException) -> None:
            raise RuntimeError("db down")

        def boom(control: RunControl) -> dict[str, Any]:
            raise RuntimeError("x")

        run = _start(
            BackgroundRunRegistry(), boom, order=order, on_failure=bad_finalizer
        )
        assert run.done.wait(5)
        assert order == ["resources closed"]

    def test_workflow_cancelled_is_not_a_failure(self, db: Path) -> None:
        for already_cancelled in (False, True):
            run_id = _run("running")
            if already_cancelled:
                _transition(run_id, "running", "cancelled")  # the cancel service did
            order: list[str] = []

            def stop(control: RunControl) -> dict[str, Any]:
                raise WorkflowCancelled("stopped")

            run = _start(
                BackgroundRunRegistry(),
                stop,
                order=order,
                run_id=run_id,
                on_failure=lambda exc, rid=run_id: finalize_failed(
                    "workflow", rid, str(exc)
                ),
                on_cancelled=lambda rid=run_id: finalize_cancelled("workflow", rid),
            )
            assert run.done.wait(5)
            assert run.error is None
            assert order == ["resources closed"]
            assert _row("workflow_runs", run_id)["status"] == "cancelled"

    def test_plain_failure_marks_the_run_failed(self, db: Path) -> None:
        for status in ("pending", "running"):
            run_id = _run(status)
            finalize_failed("workflow", run_id, "boom")
            row = _row("workflow_runs", run_id)
            assert row["status"] == "failed"
            assert row["error"] == "boom"

    def test_failure_never_overwrites_a_terminal_run(self, db: Path) -> None:
        run_id = _run("running")
        _transition(run_id, "running", "cancelled")
        finalize_failed("workflow", run_id, "late")
        assert _row("workflow_runs", run_id)["status"] == "cancelled"

    def test_sweep_failure_drains_and_marks_failed(self, db: Path) -> None:
        sweep_id, (running, pending) = _sweep(["running", "pending"])
        finalize_failed("sweep", sweep_id, "orchestrator crashed")
        sweep = _row("sweep_runs", sweep_id)
        assert sweep["status"] == "failed"
        assert sweep["error"] == "orchestrator crashed"
        assert sweep["cells_pending"] == 0
        assert sweep["cells_running"] == 0
        assert _row("workflow_runs", pending)["status"] == "cancelled"
        assert _row("workflow_runs", running)["status"] == "failed"


class TestMountClaims:
    def test_claim_is_visible_at_once_and_released(self) -> None:
        registry = BackgroundRunRegistry()
        owner = MountOwner(tool="run_workflow")
        release = registry.claim_mount("pyxis", "ml", owner=owner)
        assert registry.holder_of("pyxis", "ml") is owner
        assert registry.holder_of("pyxis", "other") is None
        assert registry.holder_of("gmo", "ml") is None
        release()
        assert registry.holder_of("pyxis", "ml") is None
        release()  # idempotent

    def test_owner_details_filled_in_later(self) -> None:
        registry = BackgroundRunRegistry()
        owner = MountOwner(tool="run_workflow")
        registry.claim_mount("pyxis", "ml", owner=owner)
        held = registry.holder_of("pyxis", "ml")
        assert held is not None and held.run_id is None
        owner.kind = "sweep"
        owner.run_id = 12
        held = registry.holder_of("pyxis", "ml")
        assert held is not None and (held.kind, held.run_id) == ("sweep", 12)

    def test_stale_release_keeps_a_newer_claim(self) -> None:
        registry = BackgroundRunRegistry()
        first = registry.claim_mount("pyxis", "ml", owner=MountOwner(tool="a"))
        first()
        newer = MountOwner(tool="b")
        registry.claim_mount("pyxis", "ml", owner=newer)
        first()
        assert registry.holder_of("pyxis", "ml") is newer
