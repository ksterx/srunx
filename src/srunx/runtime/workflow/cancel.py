"""Cancel a workflow run or sweep: shared by the Web API and the MCP server.

The recipe for a plain run: move the row to ``cancelled`` through
:class:`WorkflowRunStateService` and close its open watches, then collect
every job id the run is known to have (``workflow_run_jobs`` memberships,
``jobs.workflow_run_id`` and, when the run executes in this process,
``RunControl.submitted_ids``) and ``scancel`` each (failures become
warnings). The row is written first so a runner in another process that
sees a job end ``CANCELLED`` finds the cancel when it re-reads the row.

A sweep: stop new cells and the running ones (the live orchestrator's
``request_cancel_all`` when it runs in this process; otherwise the DB stamp,
the drain of pending cells and ``cancelled`` written on the running cells),
then ``scancel`` the jobs of the cells still running. Their runners notice
the cancel through their ``RunControl`` (event or their row) and stop.

:func:`verify_run_target` is the read-only pre-check MCP runs before any of
this, so a cancel aimed at the wrong cluster changes nothing.
"""

from __future__ import annotations

import contextlib
import sqlite3
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass

from srunx.common.logging import get_logger
from srunx.runtime.workflow.control import RunControl, RunKind

logger = get_logger(__name__)

TERMINAL_STATUSES: frozenset[str] = frozenset({"completed", "failed", "cancelled"})


class RunNotFoundError(Exception):
    """No workflow run / sweep with that id."""


class RunAlreadyTerminalError(Exception):
    """The run already ended; ``status`` is its final status."""

    def __init__(self, message: str, *, status: str) -> None:
        super().__init__(message)
        self.status = status


class RunTargetMismatchError(Exception):
    """The caller's cluster is not the run's target, or the target is unknown.

    ``recorded`` is ``None`` when no target could be established at all.
    """

    def __init__(self, message: str, *, expected: str, recorded: str | None) -> None:
        super().__init__(message)
        self.expected = expected
        self.recorded = recorded


@dataclass(frozen=True)
class CancelResult:
    run_id: int
    kind: RunKind
    status: str
    cancelled_job_ids: tuple[str, ...]
    warnings: tuple[str, ...]


@contextlib.contextmanager
def _connection(conn: sqlite3.Connection | None) -> Iterator[sqlite3.Connection]:
    if conn is not None:
        yield conn
        return
    from srunx.observability.storage.connection import initialized_connection

    with initialized_connection() as own:
        yield own


def _run_status(conn: sqlite3.Connection, kind: RunKind, run_id: int) -> str | None:
    table = "sweep_runs" if kind == "sweep" else "workflow_runs"
    row = conn.execute(f"SELECT status FROM {table} WHERE id = ?", (run_id,)).fetchone()
    return None if row is None else str(row[0])


def _cell_ids(
    conn: sqlite3.Connection, sweep_run_id: int, status: str | None
) -> list[int]:
    if status is None:
        rows = conn.execute(
            "SELECT id FROM workflow_runs WHERE sweep_run_id = ? ORDER BY id",
            (sweep_run_id,),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT id FROM workflow_runs WHERE sweep_run_id = ? AND status = ? "
            "ORDER BY id",
            (sweep_run_id, status),
        ).fetchall()
    return [int(r[0]) for r in rows]


def _run_job_rows(
    conn: sqlite3.Connection, run_ids: Iterable[int]
) -> list[tuple[str, str, str, str]]:
    """``(job_id, label, scheduler_key, recorded status)`` of every job the runs
    are known to have.

    Memberships first (their job names label warnings), then
    ``jobs.workflow_run_id`` rows; each job id once.
    """
    found: dict[str, tuple[str, str, str]] = {}
    for run_id in run_ids:
        rows = conn.execute(
            "SELECT j.job_id, wrj.job_name, j.scheduler_key, j.status "
            "FROM workflow_run_jobs wrj JOIN jobs j ON j.id = wrj.jobs_row_id "
            "WHERE wrj.workflow_run_id = ? ORDER BY wrj.id",
            (run_id,),
        ).fetchall()
        rows += conn.execute(
            "SELECT job_id, name, scheduler_key, status FROM jobs "
            "WHERE workflow_run_id = ? ORDER BY id",
            (run_id,),
        ).fetchall()
        for job_id, label, key, status in rows:
            if job_id is not None and str(job_id) not in found:
                found[str(job_id)] = (
                    str(label or job_id),
                    str(key or ""),
                    str(status or ""),
                )
    return [(jid, label, key, status) for jid, (label, key, status) in found.items()]


def _run_jobs(
    conn: sqlite3.Connection, run_ids: Iterable[int]
) -> list[tuple[str, str, str]]:
    """``(job_id, label, scheduler_key)`` of :func:`_run_job_rows`."""
    return [(jid, label, key) for jid, label, key, _ in _run_job_rows(conn, run_ids)]


def verify_run_target(
    kind: RunKind,
    run_id: int,
    *,
    cluster: str,
    scheduler_key: str,
    conn: sqlite3.Connection | None = None,
) -> None:
    """Refuse a cancel unless *cluster* is the run's target. Read-only.

    The recorded target (:mod:`run_context` / sweep context) decides. Without
    one, the scheduler keys of the run's jobs must all equal
    *scheduler_key*. With neither, the target cannot be established and the
    cancel is refused too.

    Raises:
        RunNotFoundError: no such run.
        RunTargetMismatchError: different or unknown target.
    """
    from srunx.runtime.workflow.run_context import load_run_target

    with _connection(conn) as c:
        if _run_status(c, kind, run_id) is None:
            raise RunNotFoundError(f"{kind} run {run_id} not found")
        recorded = load_run_target(kind, run_id)
        if recorded is not None:
            if recorded.cluster != cluster:
                raise RunTargetMismatchError(
                    f"{kind} run {run_id} targets cluster {recorded.cluster!r}, "
                    f"not {cluster!r}",
                    expected=cluster,
                    recorded=recorded.cluster,
                )
            return
        run_ids = _cell_ids(c, run_id, None) if kind == "sweep" else [run_id]
        keys = {key for _, _, key in _run_jobs(c, run_ids)}
    if not keys:
        raise RunTargetMismatchError(
            f"cannot tell which cluster {kind} run {run_id} targets "
            "(no recorded target and no jobs)",
            expected=cluster,
            recorded=None,
        )
    if keys != {scheduler_key}:
        raise RunTargetMismatchError(
            f"{kind} run {run_id} has jobs on {sorted(keys)}, not {scheduler_key!r}",
            expected=cluster,
            recorded=", ".join(sorted(keys)),
        )


CancelFor = Callable[[str], Callable[[str], None]]
"""Scheduler key (``local`` / ``ssh:<cluster>``) → the canceller of that scheduler."""


def _cancel_jobs(
    jobs: list[tuple[str, str, str]],
    cancel_job: Callable[[str], None],
    scheduler_key: str | None = None,
    *,
    cancel_for: CancelFor | None = None,
    recorded: Mapping[str, str] | None = None,
) -> tuple[list[str], list[str]]:
    """Cancel each job on the scheduler it was recorded on.

    With *cancel_for*, a job with a recorded scheduler key goes to
    ``cancel_for(key)``; a job without one (an id known only to an in-process
    run control) goes to *cancel_job*. Without it, *cancel_job* cancels every
    job, and with *scheduler_key* a job recorded on another scheduler is
    skipped with a warning: the same id on the cluster ``cancel_job`` talks to
    may be an unrelated job.

    A job that had already ended is neither cancelled nor a warning: scancel
    reports it as completing / completed, or as an unknown id once the
    controller has forgotten it. An unknown id counts as ended only when
    *recorded* (job id -> last recorded status) says the job ended; otherwise
    it is a warning, since scancel may be asking another cluster than the one
    the job was submitted to.
    """
    from srunx.common.exceptions import (
        JobAlreadyTerminalError,
        JobNotFoundError,
        TransportAuthError,
        TransportConnectionError,
        TransportTimeoutError,
    )
    from srunx.slurm.states import SLURM_TERMINAL_JOB_STATES

    unreachable = (TransportConnectionError, TransportAuthError, TransportTimeoutError)
    cancelled: list[str] = []
    warnings: list[str] = []
    # A scheduler that could not be reached is not retried for every
    # remaining job (each retry would wait out its own connect timeout).
    down: dict[str, str] = {}
    for job_id, label, key in jobs:
        if key in down:
            warnings.append(f"{label}: job {job_id} on {key} skipped: {down[key]}")
            continue
        canceller = cancel_job
        if cancel_for is not None and key:
            try:
                canceller = cancel_for(key)
            except Exception as exc:  # noqa: BLE001 — reported, the rest go on
                warnings.append(f"{label}: job {job_id} on {key}: {exc}")
                continue
        elif scheduler_key is not None and key and key != scheduler_key:
            warnings.append(
                f"{label}: job {job_id} was submitted to {key}, not "
                f"{scheduler_key}; not cancelled"
            )
            continue
        try:
            canceller(job_id)
            cancelled.append(job_id)
        except JobAlreadyTerminalError as exc:
            logger.info("{}: job {} had already ended: {}", label, job_id, exc)
        except JobNotFoundError as exc:
            status = (recorded or {}).get(job_id, "")
            if status.upper() in SLURM_TERMINAL_JOB_STATES:
                logger.info("{}: job {} had already ended: {}", label, job_id, exc)
            else:
                last = f"last recorded {status}" if status else "no recorded status"
                warnings.append(
                    f"{label}: the scheduler does not know job {job_id} ({last}); "
                    "it was not cancelled"
                )
        except unreachable as exc:
            if key:
                down[key] = str(exc)
            warnings.append(f"{label}: {exc}")
        except Exception as exc:  # noqa: BLE001 — one failure must not stop the rest
            warnings.append(f"{label}: {exc}")
    return cancelled, warnings


def _finalize_cancelled(
    conn: sqlite3.Connection,
    run_id: int,
    from_status: str,
    terminal: frozenset[str],
) -> None:
    """``cancelled`` via the state service (one re-read retry) + close watches."""
    from srunx.observability.storage.connection import transaction
    from srunx.observability.storage.repositories.base import now_iso
    from srunx.observability.storage.repositories.watches import WatchRepository
    from srunx.runtime.sweep.state_service import WorkflowRunStateService

    watch_repo = WatchRepository(conn)
    with transaction(conn, "IMMEDIATE"):
        transitioned = WorkflowRunStateService.update(
            conn=conn,
            workflow_run_id=run_id,
            from_status=from_status,
            to_status="cancelled",
            completed_at=now_iso(),
        )
        if not transitioned:
            # Raced with the runner or the poller: retry once from the
            # latest status unless the run ended in the meantime.
            latest = _run_status(conn, "workflow", run_id)
            if latest is not None and latest not in terminal:
                WorkflowRunStateService.update(
                    conn=conn,
                    workflow_run_id=run_id,
                    from_status=latest,
                    to_status="cancelled",
                    completed_at=now_iso(),
                )
        for watch in watch_repo.list_by_target(
            kind="workflow_run",
            target_ref=f"workflow_run:{run_id}",
            only_open=True,
        ):
            if watch.id is not None:
                watch_repo.close(watch.id)


def cancel_workflow_run(
    run_id: int,
    *,
    cancel_job: Callable[[str], None],
    control: RunControl | None = None,
    conn: sqlite3.Connection | None = None,
    terminal_statuses: frozenset[str] = TERMINAL_STATUSES,
    scheduler_key: str | None = None,
    cancel_for: CancelFor | None = None,
) -> CancelResult:
    """Cancel a plain workflow run.

    With a ``control`` (the run executes in this process) its submission
    lock is taken before the job ids are collected, so a job whose
    submission was under way is included. With *scheduler_key* (the
    scheduler ``cancel_job`` talks to) a job recorded on another one is
    skipped and reported in ``warnings``. With *cancel_for* each job is
    cancelled on the scheduler it was recorded on instead.

    Raises:
        RunNotFoundError, RunAlreadyTerminalError.
    """
    with _connection(conn) as c:
        status = _run_status(c, "workflow", run_id)
        if status is None:
            raise RunNotFoundError(f"Run {run_id} not found")
        if status in terminal_statuses:
            raise RunAlreadyTerminalError(f"Run is already {status}", status=status)

        # Persist the cancel before any scancel: a runner in another process
        # that sees one of its jobs end CANCELLED re-reads the row and must
        # find the cancel there, or it would record a job failure.
        _finalize_cancelled(c, run_id, status, terminal_statuses)
        if control is not None:
            control.request_cancel()  # waits out an in-flight submission
        rows = _run_job_rows(c, [run_id])
        jobs = [(jid, label, key) for jid, label, key, _ in rows]
        if control is not None:
            known = {jid for jid, _, _ in jobs}
            jobs += [
                (jid, jid, "") for jid in control.submitted_ids if jid not in known
            ]
        cancelled, warnings = _cancel_jobs(
            jobs,
            cancel_job,
            scheduler_key,
            cancel_for=cancel_for,
            recorded={jid: status for jid, _, _, status in rows},
        )
        final = _run_status(c, "workflow", run_id) or "cancelled"
    return CancelResult(
        run_id=run_id,
        kind="workflow",
        status=final,
        cancelled_job_ids=tuple(cancelled),
        warnings=tuple(warnings),
    )


def cancel_sweep_run(
    sweep_run_id: int,
    *,
    cancel_job: Callable[[str], None],
    conn: sqlite3.Connection | None = None,
    scheduler_key: str | None = None,
    cancel_for: CancelFor | None = None,
) -> CancelResult:
    """Cancel a sweep: no new cells, running cells stopped, their jobs scancelled.

    *scheduler_key* and *cancel_for* work as in :func:`cancel_workflow_run`.

    When the sweep does not run in this process, its running cells are moved
    to ``cancelled`` here before any ``scancel``: an owner in another process
    then reads the cancel from each cell's row when the job ends
    ``CANCELLED`` (instead of recording a failure), and a sweep with no owner
    left gets its cells finalized.

    Raises:
        RunNotFoundError, RunAlreadyTerminalError.
    """
    from srunx.observability.storage.connection import transaction
    from srunx.observability.storage.repositories.sweep_runs import (
        SweepRunRepository,
    )
    from srunx.runtime.sweep.orchestrator import (
        drain_sweep_pending_cells,
        get_active_orchestrator,
    )

    with _connection(conn) as c:
        status = _run_status(c, "sweep", sweep_run_id)
        if status is None:
            raise RunNotFoundError(f"Sweep {sweep_run_id} not found")
        if status in TERMINAL_STATUSES:
            raise RunAlreadyTerminalError(f"Sweep is already {status}", status=status)

        # Cells running now may already be ``cancelled`` once the signal
        # below has reached them; their jobs are scancelled all the same.
        running_before = _cell_ids(c, sweep_run_id, "running")
        orchestrator = get_active_orchestrator(sweep_run_id)
        if orchestrator is not None:
            orchestrator.request_cancel_all()
        else:
            with transaction(c, "IMMEDIATE"):
                SweepRunRepository(c).request_cancel(sweep_run_id)
            drain_sweep_pending_cells(sweep_run_id)

        running = _cell_ids(c, sweep_run_id, "running")
        if orchestrator is None:
            # The drain left no pending cell, so no cell starts after this.
            for cell_id in running:
                _finalize_cancelled(c, cell_id, "running", TERMINAL_STATUSES)
        signalled = sorted(set(running_before) | set(running))
        rows = _run_job_rows(c, signalled)
        cancelled, warnings = _cancel_jobs(
            [(jid, label, key) for jid, label, key, _ in rows],
            cancel_job,
            scheduler_key,
            cancel_for=cancel_for,
            recorded={jid: status for jid, _, _, status in rows},
        )
        final = _run_status(c, "sweep", sweep_run_id) or status
    return CancelResult(
        run_id=sweep_run_id,
        kind="sweep",
        status=final,
        cancelled_job_ids=tuple(cancelled),
        warnings=tuple(warnings),
    )


__all__ = [
    "TERMINAL_STATUSES",
    "CancelResult",
    "RunAlreadyTerminalError",
    "RunNotFoundError",
    "RunTargetMismatchError",
    "cancel_sweep_run",
    "cancel_workflow_run",
    "verify_run_target",
]
