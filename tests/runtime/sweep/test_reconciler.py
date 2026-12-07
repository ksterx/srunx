"""Unit tests for :class:`srunx.runtime.sweep.reconciler.SweepReconciler`.

Uses the ``isolated_db`` fixture to redirect ``XDG_CONFIG_HOME`` to a
tmp dir so the reconciler's fresh connections see an empty DB.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import anyio
import pytest
import yaml  # type: ignore

from srunx.observability.storage.connection import open_connection, transaction
from srunx.observability.storage.repositories.base import now_iso
from srunx.observability.storage.repositories.workflow_runs import WorkflowRunRepository
from srunx.runtime.sweep import CellSpec
from srunx.runtime.sweep.orchestrator import SweepOrchestrator
from srunx.runtime.sweep.reconciler import SweepReconciler

# ---------------------------------------------------------------------------
# Test helpers
# ---------------------------------------------------------------------------


def _write_yaml(tmp_path: Path) -> Path:
    path = tmp_path / "wf.yaml"
    path.write_text(
        yaml.dump(
            {
                "name": "resume_test",
                "args": {"lr": 0.1},
                "jobs": [
                    {
                        "name": "train",
                        "command": ["train.py"],
                        "environment": {"conda": "env"},
                    }
                ],
            }
        )
    )
    return path


def _seed_sweep(
    *,
    yaml_path: str,
    status: str,
    cell_count: int,
    cells_pending: int,
    cells_running: int,
    cells_completed: int = 0,
    cells_failed: int = 0,
    cells_cancelled: int = 0,
    max_parallel: int = 2,
    fail_fast: bool = False,
    submission_source: str = "cli",
) -> int:
    conn = open_connection()
    try:
        cur = conn.execute(
            """
            INSERT INTO sweep_runs (
                name, workflow_yaml_path, status, matrix, args,
                fail_fast, max_parallel, cell_count,
                cells_pending, cells_running, cells_completed,
                cells_failed, cells_cancelled,
                submission_source, started_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "resume_test",
                yaml_path,
                status,
                '{"lr":[0.1,0.01]}',
                "{}",
                1 if fail_fast else 0,
                max_parallel,
                cell_count,
                cells_pending,
                cells_running,
                cells_completed,
                cells_failed,
                cells_cancelled,
                submission_source,
                now_iso(),
            ),
        )
        sweep_id = int(cur.lastrowid or 0)
    finally:
        conn.close()
    return sweep_id


def _seed_cells(
    sweep_id: int,
    statuses: list[str],
) -> list[int]:
    """Create ``len(statuses)`` cells with the given statuses, return ids."""
    conn = open_connection()
    try:
        ids: list[int] = []
        repo = WorkflowRunRepository(conn)
        for idx, status in enumerate(statuses):
            wf_id = repo.create(
                workflow_name="resume_test",
                yaml_path=None,
                args={"idx": idx},
                triggered_by="cli",
                sweep_run_id=sweep_id,
            )
            # Override status directly (the repo always starts at 'pending').
            if status != "pending":
                conn.execute(
                    "UPDATE workflow_runs SET status = ? WHERE id = ?",
                    (status, wf_id),
                )
            ids.append(wf_id)
    finally:
        conn.close()
    return ids


def _read_sweep_status(sweep_id: int) -> str:
    conn = open_connection()
    try:
        row = conn.execute(
            "SELECT status FROM sweep_runs WHERE id = ?", (sweep_id,)
        ).fetchone()
    finally:
        conn.close()
    assert row is not None
    return str(row["status"])


# ---------------------------------------------------------------------------
# Reconciler tests
# ---------------------------------------------------------------------------


class TestReconciler:
    def test_draining_sweep_is_skipped(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A ``draining`` sweep is left alone — reconciler never spawns resumes."""
        yaml_path = _write_yaml(tmp_path)
        sweep_id = _seed_sweep(
            yaml_path=str(yaml_path),
            status="draining",
            cell_count=3,
            cells_pending=2,
            cells_running=1,
        )
        _seed_cells(sweep_id, ["pending", "pending", "running"])

        spawn_calls: list[int] = []

        def fake_spawn(
            cls: type,
            sweep_run_id: int,
            sweep_row: Any,
            pending_cells: list[CellSpec],
            **_kwargs: Any,
        ) -> None:
            spawn_calls.append(sweep_run_id)

        monkeypatch.setattr(
            SweepReconciler,
            "_spawn_resume",
            classmethod(fake_spawn),
        )

        SweepReconciler.scan_and_resume()

        assert spawn_calls == []
        assert _read_sweep_status(sweep_id) == "draining"

    def test_all_cells_terminal_forces_evaluate(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Sweep stuck with every cell terminal → aggregator finalizes it."""
        yaml_path = _write_yaml(tmp_path)
        sweep_id = _seed_sweep(
            yaml_path=str(yaml_path),
            status="running",
            cell_count=2,
            cells_pending=0,
            cells_running=0,
            cells_completed=2,
        )
        _seed_cells(sweep_id, ["completed", "completed"])

        # Drive each cell through running→completed so counters stay
        # consistent with the seeded aggregate counts.
        # (The seed already put the aggregate counts where they should be.)

        spawn_calls: list[int] = []

        def fake_spawn(
            cls: type,
            sweep_run_id: int,
            sweep_row: Any,
            pending_cells: list[CellSpec],
            **_kwargs: Any,
        ) -> None:
            spawn_calls.append(sweep_run_id)

        monkeypatch.setattr(
            SweepReconciler,
            "_spawn_resume",
            classmethod(fake_spawn),
        )

        SweepReconciler.scan_and_resume()

        # No resume needed; everything already done.
        assert spawn_calls == []
        assert _read_sweep_status(sweep_id) == "completed"

    def test_running_sweep_with_pending_cells_triggers_resume(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """status=running + pending cells + headroom → orchestrator resume is spawned."""
        yaml_path = _write_yaml(tmp_path)
        sweep_id = _seed_sweep(
            yaml_path=str(yaml_path),
            status="running",
            cell_count=3,
            cells_pending=2,
            cells_running=0,
            cells_completed=1,
            max_parallel=2,
        )
        cell_ids = _seed_cells(sweep_id, ["completed", "pending", "pending"])

        spawn_calls: list[tuple[int, list[int]]] = []

        def fake_spawn(
            cls: type,
            sweep_run_id: int,
            sweep_row: Any,
            pending_cells: list[CellSpec],
            **_kwargs: Any,
        ) -> None:
            spawn_calls.append(
                (sweep_run_id, [c.workflow_run_id for c in pending_cells])
            )

        monkeypatch.setattr(
            SweepReconciler,
            "_spawn_resume",
            classmethod(fake_spawn),
        )

        SweepReconciler.scan_and_resume()

        assert len(spawn_calls) == 1
        resumed_sweep_id, resumed_cell_ids = spawn_calls[0]
        assert resumed_sweep_id == sweep_id
        # The two pending cells were passed through.
        assert sorted(resumed_cell_ids) == sorted(cell_ids[1:])

    def test_no_headroom_skips_resume(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """max_parallel=1 with 1 running cell → headroom=0, reconciler waits."""
        yaml_path = _write_yaml(tmp_path)
        sweep_id = _seed_sweep(
            yaml_path=str(yaml_path),
            status="running",
            cell_count=3,
            cells_pending=2,
            cells_running=1,
            max_parallel=1,
        )
        _seed_cells(sweep_id, ["running", "pending", "pending"])

        spawn_calls: list[int] = []

        def fake_spawn(
            cls: type,
            sweep_run_id: int,
            sweep_row: Any,
            pending_cells: list[CellSpec],
            **_kwargs: Any,
        ) -> None:
            spawn_calls.append(sweep_run_id)

        monkeypatch.setattr(
            SweepReconciler,
            "_spawn_resume",
            classmethod(fake_spawn),
        )

        SweepReconciler.scan_and_resume()

        assert spawn_calls == []
        # Sweep remains in running — pollers will drive completion.
        assert _read_sweep_status(sweep_id) == "running"

    def test_resume_drives_pending_cells_to_completion(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """End-to-end resume: orchestrator.resume_from_db actually finishes the cells."""
        yaml_path = _write_yaml(tmp_path)
        sweep_id = _seed_sweep(
            yaml_path=str(yaml_path),
            status="running",
            cell_count=3,
            cells_pending=2,
            cells_running=0,
            cells_completed=1,
            max_parallel=2,
        )
        cell_ids = _seed_cells(sweep_id, ["completed", "pending", "pending"])

        # Fake the cell execution path by simulating the DB transitions.
        from srunx.runtime.sweep.state_service import WorkflowRunStateService

        def _simulate(cell: CellSpec) -> None:
            conn = open_connection()
            try:
                with transaction(conn, "IMMEDIATE"):
                    WorkflowRunStateService.update(
                        conn=conn,
                        workflow_run_id=cell.workflow_run_id,
                        from_status="pending",
                        to_status="running",
                    )
                with transaction(conn, "IMMEDIATE"):
                    WorkflowRunStateService.update(
                        conn=conn,
                        workflow_run_id=cell.workflow_run_id,
                        from_status="running",
                        to_status="completed",
                        completed_at=now_iso(),
                    )
            finally:
                conn.close()

        monkeypatch.setattr(
            SweepOrchestrator,
            "_run_cell_sync",
            lambda self, cell: _simulate(cell),
        )

        SweepReconciler.scan_and_resume()

        # All cells now completed, sweep aggregated to completed.
        conn = open_connection()
        try:
            row = conn.execute(
                "SELECT cells_completed, cells_pending, status "
                "FROM sweep_runs WHERE id = ?",
                (sweep_id,),
            ).fetchone()
            cell_rows = conn.execute(
                "SELECT status FROM workflow_runs WHERE sweep_run_id = ?",
                (sweep_id,),
            ).fetchall()
        finally:
            conn.close()

        assert row["cells_completed"] == 3
        assert row["cells_pending"] == 0
        assert row["status"] == "completed"
        assert {r["status"] for r in cell_rows} == {"completed"}
        # The previously-completed cell stayed completed.
        conn = open_connection()
        try:
            pre_completed = conn.execute(
                "SELECT status FROM workflow_runs WHERE id = ?",
                (cell_ids[0],),
            ).fetchone()
        finally:
            conn.close()
        assert pre_completed["status"] == "completed"


# ---------------------------------------------------------------------------
# C4: executor_factory_provider + submission_source restoration
# ---------------------------------------------------------------------------


class TestReconcilerExecutorFactoryProvider:
    """C4: the reconciler must restore the SSH executor factory + submission
    context for Web / MCP sweeps on resume, and must keep the original
    ``submission_source`` verbatim instead of hard-coding ``'cli'``.
    """

    def test_uses_provided_executor_factory_for_web_sweeps(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Web-originated sweep → provider's factory reaches the orchestrator
        and is forwarded verbatim to the per-cell ``WorkflowRunner``.
        """
        from srunx.runtime.sweep.reconciler import ExecutorFactoryBundle

        yaml_path = _write_yaml(tmp_path)
        sweep_id = _seed_sweep(
            yaml_path=str(yaml_path),
            status="running",
            cell_count=2,
            cells_pending=1,
            cells_running=0,
            cells_completed=1,
            max_parallel=2,
            submission_source="web",
        )
        _seed_cells(sweep_id, ["completed", "pending"])

        sentinel_factory = MagicMock(name="sentinel_factory")
        provider_calls: list[Any] = []

        def provider(sweep: Any) -> ExecutorFactoryBundle:
            provider_calls.append(sweep)
            return ExecutorFactoryBundle(factory=sentinel_factory)

        captured_kwargs: dict[str, Any] = {}

        def fake_init(self: Any, **kwargs: Any) -> None:
            captured_kwargs.update(kwargs)
            # Raise so _reconcile_one returns early without running cells —
            # we only need to verify the wiring at construction time.
            raise RuntimeError("abort after construction")

        monkeypatch.setattr(SweepOrchestrator, "__init__", fake_init)

        SweepReconciler.scan_and_resume(executor_factory_provider=provider)

        assert len(provider_calls) == 1
        assert provider_calls[0].id == sweep_id
        assert provider_calls[0].submission_source == "web"
        # Factory was forwarded verbatim.
        assert captured_kwargs.get("executor_factory") is sentinel_factory

    def test_preserves_submission_source_from_db(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The orchestrator's ``submission_source`` must equal the DB value,
        not the old hard-coded ``'cli'``.
        """
        yaml_path = _write_yaml(tmp_path)
        sweep_id = _seed_sweep(
            yaml_path=str(yaml_path),
            status="running",
            cell_count=2,
            cells_pending=1,
            cells_running=0,
            cells_completed=1,
            max_parallel=2,
            submission_source="web",
        )
        _seed_cells(sweep_id, ["completed", "pending"])

        captured_kwargs: dict[str, Any] = {}

        def fake_init(self: Any, **kwargs: Any) -> None:
            captured_kwargs.update(kwargs)
            raise RuntimeError("abort after construction")

        monkeypatch.setattr(SweepOrchestrator, "__init__", fake_init)

        SweepReconciler.scan_and_resume()

        assert captured_kwargs.get("submission_source") == "web"

    def test_falls_back_to_local_slurm_when_provider_returns_none(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Provider returning ``None`` → orchestrator gets ``None`` factory
        (legacy local-``Slurm`` behaviour preserved for CLI sweeps).
        """
        yaml_path = _write_yaml(tmp_path)
        sweep_id = _seed_sweep(
            yaml_path=str(yaml_path),
            status="running",
            cell_count=2,
            cells_pending=1,
            cells_running=0,
            cells_completed=1,
            max_parallel=2,
            submission_source="cli",
        )
        _seed_cells(sweep_id, ["completed", "pending"])

        provider_calls: list[Any] = []

        def provider(sweep: Any) -> None:
            provider_calls.append(sweep)
            return None

        captured_kwargs: dict[str, Any] = {}

        def fake_init(self: Any, **kwargs: Any) -> None:
            captured_kwargs.update(kwargs)
            raise RuntimeError("abort after construction")

        monkeypatch.setattr(SweepOrchestrator, "__init__", fake_init)

        SweepReconciler.scan_and_resume(executor_factory_provider=provider)

        assert len(provider_calls) == 1
        assert captured_kwargs.get("executor_factory") is None
        assert captured_kwargs.get("submission_context") is None
        # Audit trail intact: ``submission_source`` still ``cli``.
        assert captured_kwargs.get("submission_source") == "cli"

    def test_closes_pool_after_resume_completes(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """``bundle.cleanup`` MUST run after resume returns (success or crash)."""
        from srunx.runtime.sweep.reconciler import ExecutorFactoryBundle

        yaml_path = _write_yaml(tmp_path)
        sweep_id = _seed_sweep(
            yaml_path=str(yaml_path),
            status="running",
            cell_count=2,
            cells_pending=1,
            cells_running=0,
            cells_completed=1,
            max_parallel=2,
            submission_source="web",
        )
        _seed_cells(sweep_id, ["completed", "pending"])

        # Drive cells to completion via the same trick used in
        # test_resume_drives_pending_cells_to_completion.
        from srunx.runtime.sweep.state_service import WorkflowRunStateService

        def _simulate(cell: CellSpec) -> None:
            conn = open_connection()
            try:
                with transaction(conn, "IMMEDIATE"):
                    WorkflowRunStateService.update(
                        conn=conn,
                        workflow_run_id=cell.workflow_run_id,
                        from_status="pending",
                        to_status="running",
                    )
                with transaction(conn, "IMMEDIATE"):
                    WorkflowRunStateService.update(
                        conn=conn,
                        workflow_run_id=cell.workflow_run_id,
                        from_status="running",
                        to_status="completed",
                        completed_at=now_iso(),
                    )
            finally:
                conn.close()

        monkeypatch.setattr(
            SweepOrchestrator,
            "_run_cell_sync",
            lambda self, cell: _simulate(cell),
        )

        cleanup_calls: list[int] = []
        sentinel_factory = MagicMock(name="sentinel_factory")

        def provider(sweep: Any) -> ExecutorFactoryBundle:
            return ExecutorFactoryBundle(
                factory=sentinel_factory,
                cleanup=lambda: cleanup_calls.append(1),
            )

        SweepReconciler.scan_and_resume(executor_factory_provider=provider)

        assert cleanup_calls == [1], "bundle.cleanup must run exactly once"

    def test_provider_exception_falls_back_to_none(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A provider that raises MUST NOT abort the startup pass —
        the reconciler falls back to ``None`` and continues.
        """
        yaml_path = _write_yaml(tmp_path)
        sweep_id = _seed_sweep(
            yaml_path=str(yaml_path),
            status="running",
            cell_count=2,
            cells_pending=1,
            cells_running=0,
            cells_completed=1,
            max_parallel=2,
            submission_source="web",
        )
        _seed_cells(sweep_id, ["completed", "pending"])

        def provider(sweep: Any) -> Any:
            raise RuntimeError("provider boom")

        captured_kwargs: dict[str, Any] = {}

        def fake_init(self: Any, **kwargs: Any) -> None:
            captured_kwargs.update(kwargs)
            raise RuntimeError("abort after construction")

        monkeypatch.setattr(SweepOrchestrator, "__init__", fake_init)

        SweepReconciler.scan_and_resume(executor_factory_provider=provider)

        # Orchestrator still instantiated — with ``None`` factory.
        assert captured_kwargs.get("executor_factory") is None
        assert captured_kwargs.get("submission_source") == "web"


# ---------------------------------------------------------------------------
# Run lock (Phase 7): resume only sweeps whose lock this pass holds
# ---------------------------------------------------------------------------


def _run_scan(mode: str) -> None:
    if mode == "sync":
        SweepReconciler.scan_and_resume()
    else:
        anyio.run(SweepReconciler.scan_and_resume_async)


def _resumable_sweep(tmp_path: Path) -> int:
    sweep_id = _seed_sweep(
        yaml_path=str(_write_yaml(tmp_path)),
        status="running",
        cell_count=2,
        cells_pending=2,
        cells_running=0,
        max_parallel=2,
    )
    _seed_cells(sweep_id, ["pending", "pending"])
    return sweep_id


@pytest.mark.parametrize("mode", ["sync", "async"])
class TestReconcilerRunLock:
    def test_skips_sweep_whose_run_lock_is_held(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        from srunx.runtime.workflow.run_lock import acquire_run_lock

        sweep_id = _resumable_sweep(tmp_path)
        resumed: list[int] = []

        async def fake_resume(
            self: SweepOrchestrator, sweep_run_id: int, cells: list[CellSpec]
        ) -> None:
            resumed.append(sweep_run_id)

        monkeypatch.setattr(SweepOrchestrator, "resume_from_db", fake_resume)
        owner = acquire_run_lock("sweep", sweep_id)  # another live run owns it
        try:
            _run_scan(mode)
        finally:
            owner.release()
        assert resumed == []

    @pytest.mark.parametrize("fails", [False, True])
    def test_holds_lock_for_the_resumed_run_lifetime(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
        fails: bool,
    ) -> None:
        from srunx.runtime.workflow.run_lock import (
            is_run_lock_held,
            try_acquire_run_lock,
        )

        sweep_id = _resumable_sweep(tmp_path)
        during: list[bool | None] = []

        async def fake_resume(
            self: SweepOrchestrator, sweep_run_id: int, cells: list[CellSpec]
        ) -> None:
            during.append(is_run_lock_held("sweep", sweep_run_id))
            # Nobody else can claim the sweep while it resumes.
            assert try_acquire_run_lock("sweep", sweep_run_id) is None
            if fails:
                raise RuntimeError("resume crashed")

        monkeypatch.setattr(SweepOrchestrator, "resume_from_db", fake_resume)
        _run_scan(mode)
        assert during == [True]
        # The seeded sweep predates run locks: the claim's file is gone.
        assert is_run_lock_held("sweep", sweep_id) is None

    def test_resumed_orphan_keeps_its_lock_file(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        from srunx.runtime.workflow.run_lock import acquire_run_lock, is_run_lock_held

        sweep_id = _resumable_sweep(tmp_path)
        acquire_run_lock("sweep", sweep_id).release()  # its owner died
        resumed: list[int] = []

        async def fake_resume(
            self: SweepOrchestrator, sweep_run_id: int, cells: list[CellSpec]
        ) -> None:
            resumed.append(sweep_run_id)

        monkeypatch.setattr(SweepOrchestrator, "resume_from_db", fake_resume)
        _run_scan(mode)
        assert resumed == [sweep_id]
        assert is_run_lock_held("sweep", sweep_id) is False

    def test_live_lockless_sweep_is_not_made_orphaned(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        """A lockless sweep (created before run locks) running elsewhere.

        Not resumed (no headroom).

        Afterwards it must still look lockless: a free lock file would make
        status report it orphaned and a cancel treat it as ownerless.
        """
        from srunx.runtime.workflow.run_lock import is_run_lock_held, run_lock_path

        sweep_id = _seed_sweep(
            yaml_path=str(_write_yaml(tmp_path)),
            status="running",
            cell_count=2,
            cells_pending=1,
            cells_running=1,
            max_parallel=1,
        )
        _seed_cells(sweep_id, ["running", "pending"])
        resumed: list[int] = []

        async def fake_resume(
            self: SweepOrchestrator, sweep_run_id: int, cells: list[CellSpec]
        ) -> None:
            resumed.append(sweep_run_id)

        monkeypatch.setattr(SweepOrchestrator, "resume_from_db", fake_resume)
        _run_scan(mode)
        assert resumed == []
        assert not run_lock_path("sweep", sweep_id).exists()
        assert is_run_lock_held("sweep", sweep_id) is None

    def test_acquires_under_creation_lock(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        """A sweep a creator is still setting up is never picked up."""
        import contextlib
        import threading
        from collections.abc import Iterator

        from srunx.runtime.sweep import reconciler as reconciler_mod
        from srunx.runtime.workflow import run_lock as run_lock_mod

        real_creation_lock = run_lock_mod.run_creation_lock
        reconciler_waiting = threading.Event()

        @contextlib.contextmanager
        def spying_creation_lock(*a: Any, **kw: Any) -> Iterator[None]:
            reconciler_waiting.set()
            with real_creation_lock(*a, **kw):
                yield

        resumed: list[int] = []

        async def fake_resume(
            self: SweepOrchestrator, sweep_run_id: int, cells: list[CellSpec]
        ) -> None:
            resumed.append(sweep_run_id)

        monkeypatch.setattr(SweepOrchestrator, "resume_from_db", fake_resume)
        monkeypatch.setattr(reconciler_mod, "run_creation_lock", spying_creation_lock)

        errors: list[BaseException] = []

        def scan() -> None:
            try:
                _run_scan(mode)
            except BaseException as exc:  # noqa: BLE001 — surfaced below
                errors.append(exc)

        with real_creation_lock():
            # The creator's rows are already committed (visible) but its run
            # lock is not taken yet: the window the creation lock covers.
            sweep_id = _resumable_sweep(tmp_path)
            thread = threading.Thread(target=scan)
            thread.start()
            assert reconciler_waiting.wait(5), "reconciler never took the lock"
            owner = run_lock_mod.acquire_run_lock("sweep", sweep_id)
        try:
            thread.join(10)
            assert not thread.is_alive()
        finally:
            owner.release()
        assert errors == []
        assert resumed == []

    def test_draining_sweep_takes_no_lock(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        from srunx.runtime.workflow.run_lock import is_run_lock_held

        sweep_id = _seed_sweep(
            yaml_path=str(_write_yaml(tmp_path)),
            status="draining",
            cell_count=2,
            cells_pending=2,
            cells_running=0,
        )
        _seed_cells(sweep_id, ["pending", "pending"])
        resumed: list[int] = []

        async def fake_resume(
            self: SweepOrchestrator, sweep_run_id: int, cells: list[CellSpec]
        ) -> None:
            resumed.append(sweep_run_id)

        monkeypatch.setattr(SweepOrchestrator, "resume_from_db", fake_resume)
        _run_scan(mode)
        assert resumed == []
        assert is_run_lock_held("sweep", sweep_id) is None


@pytest.mark.parametrize("mode", ["sync", "async"])
class TestReconcilerOwnedSweeps:
    """Sweeps owned from creation (CLI / Web / MCP alike, issue #271)."""

    @staticmethod
    def _owned_sweep(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
        from srunx.runtime.sweep import SweepSpec

        resumed: list[int] = []

        async def fake_resume(
            self: SweepOrchestrator, sweep_run_id: int, cells: list[CellSpec]
        ) -> None:
            resumed.append(sweep_run_id)

        monkeypatch.setattr(SweepOrchestrator, "resume_from_db", fake_resume)
        orch = SweepOrchestrator(
            workflow_yaml_path=_write_yaml(tmp_path),
            workflow_data={"name": "resume_test", "args": {"lr": 0.1}},
            args_override=None,
            sweep_spec=SweepSpec(matrix={"lr": [0.1, 0.01]}, max_parallel=2),
            submission_source="web",
        )
        sweep_id, lock = orch.materialize_owned()
        return sweep_id, lock, resumed

    def test_live_owned_sweep_is_not_resumed(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        sweep_id, lock, resumed = self._owned_sweep(tmp_path, monkeypatch)
        try:
            _run_scan(mode)
        finally:
            lock.release()
        assert resumed == []

    def test_dead_owned_sweep_is_resumed(
        self,
        isolated_db: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
    ) -> None:
        from srunx.runtime.workflow.run_lock import is_run_lock_held

        sweep_id, lock, resumed = self._owned_sweep(tmp_path, monkeypatch)
        lock.release()  # its process died
        _run_scan(mode)
        assert resumed == [sweep_id]
        assert is_run_lock_held("sweep", sweep_id) is False  # file kept
