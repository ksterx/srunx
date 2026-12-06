"""MCP tools: follow and stop workflow runs and sweeps started by ``run_workflow``.

``get_workflow_run`` / ``list_workflow_runs`` read srunx's own SQLite (every
run srunx recorded, whichever surface started it). ``orphaned`` comes from
the run lock: a non-terminal run whose lock nobody holds has no live owner
(its process died); runs started outside MCP have no lock file and report
``orphaned: null``.
"""

from __future__ import annotations

import sqlite3
from typing import Any

from srunx.mcp.app import blocking_tool
from srunx.mcp.helpers import err, error_from_exception, ok
from srunx.runtime.workflow.control import RunKind

_KINDS: tuple[RunKind, ...] = ("workflow", "sweep")
_STATUSES = frozenset(
    {"pending", "running", "draining", "completed", "failed", "cancelled"}
)
_TERMINAL = frozenset({"completed", "failed", "cancelled"})


def _kind(kind: str) -> RunKind | None:
    for known in _KINDS:
        if kind == known:
            return known
    return None


def _jobs(conn: sqlite3.Connection, run_id: int) -> list[dict[str, Any]]:
    """Jobs of one run: memberships first (named), then other ``jobs`` rows."""
    jobs: dict[str, dict[str, Any]] = {}
    rows = conn.execute(
        "SELECT wrj.job_name, j.job_id, j.status "
        "FROM workflow_run_jobs wrj LEFT JOIN jobs j ON j.id = wrj.jobs_row_id "
        "WHERE wrj.workflow_run_id = ? ORDER BY wrj.id",
        (run_id,),
    ).fetchall()
    rows += conn.execute(
        "SELECT name, job_id, status FROM jobs WHERE workflow_run_id = ? ORDER BY id",
        (run_id,),
    ).fetchall()
    for name, job_id, status in rows:
        if job_id is None or str(job_id) in jobs:
            continue
        jobs[str(job_id)] = {"name": name, "job_id": str(job_id), "status": status}
    return list(jobs.values())


def _orphaned(conn: sqlite3.Connection, kind: RunKind, run_id: int) -> bool | None:
    """``None`` without a lock file; else whether nobody owns a non-terminal run.

    The lock is probed before the status is read: an owner finalizes the row
    before it releases the lock, so a free lock followed by a non-terminal
    status really is an orphan, not a run that just finished.
    """
    from srunx.runtime.workflow.run_lock import is_run_lock_held

    held = is_run_lock_held(kind, run_id)
    if held is None:
        return None
    if held:
        return False
    table = "sweep_runs" if kind == "sweep" else "workflow_runs"
    row = conn.execute(f"SELECT status FROM {table} WHERE id = ?", (run_id,)).fetchone()
    return row is not None and row[0] not in _TERMINAL


def _common(kind: RunKind, run_id: int) -> dict[str, Any]:
    from srunx.runtime.workflow.background import REGISTRY
    from srunx.runtime.workflow.run_context import load_run_target

    target = load_run_target(kind, run_id)
    run = REGISTRY.get(kind, run_id)
    return {
        "cluster": target.cluster if target is not None else None,
        "in_process": run is not None and not run.done.is_set(),
    }


def _workflow_run(conn: sqlite3.Connection, run_id: int) -> dict[str, Any] | None:
    from srunx.observability.storage.repositories.workflow_runs import (
        WorkflowRunRepository,
    )

    run = WorkflowRunRepository(conn).get(run_id)
    if run is None:
        return None
    return {
        "kind": "workflow",
        "run_id": run_id,
        "workflow": run.workflow_name,
        "status": run.status,
        "triggered_by": run.triggered_by,
        "started_at": run.started_at.isoformat(),
        "completed_at": run.completed_at.isoformat() if run.completed_at else None,
        "error": run.error,
        "sweep_run_id": run.sweep_run_id,
        "jobs": _jobs(conn, run_id),
    }


def _sweep_run(conn: sqlite3.Connection, sweep_run_id: int) -> dict[str, Any] | None:
    from srunx.observability.storage.repositories.sweep_runs import (
        SweepRunRepository,
    )
    from srunx.observability.storage.repositories.workflow_runs import (
        WorkflowRunRepository,
    )

    sweep = SweepRunRepository(conn).get(sweep_run_id)
    if sweep is None:
        return None
    repo = WorkflowRunRepository(conn)
    cell_ids = [
        int(r[0])
        for r in conn.execute(
            "SELECT id FROM workflow_runs WHERE sweep_run_id = ? ORDER BY id",
            (sweep_run_id,),
        ).fetchall()
    ]
    cells = []
    for cell_id in cell_ids:
        cell = repo.get(cell_id)
        if cell is None:
            continue
        cells.append(
            {
                "run_id": cell_id,
                "status": cell.status,
                "args": cell.args,
                "error": cell.error,
                "jobs": _jobs(conn, cell_id),
            }
        )
    return {
        "kind": "sweep",
        "run_id": sweep_run_id,
        "workflow": sweep.name,
        "status": sweep.status,
        "triggered_by": sweep.submission_source,
        "started_at": sweep.started_at.isoformat(),
        "completed_at": sweep.completed_at.isoformat() if sweep.completed_at else None,
        "error": sweep.error,
        "cell_count": sweep.cell_count,
        "cells_pending": sweep.cells_pending,
        "cells_running": sweep.cells_running,
        "cells_completed": sweep.cells_completed,
        "cells_failed": sweep.cells_failed,
        "cells_cancelled": sweep.cells_cancelled,
        "cells": cells,
    }


@blocking_tool()
def get_workflow_run(run_id: int, kind: str = "workflow") -> dict[str, Any]:
    """Status of a workflow run or sweep started by ``run_workflow`` (or any surface).

    Args:
        run_id: The ``run_id`` (plain run) or ``sweep_run_id`` (sweep) that
            ``run_workflow`` returned.
        kind: ``workflow`` (default) or ``sweep``.

    Returns ``kind``, ``run_id``, ``workflow``, ``status``, ``triggered_by``,
    ``cluster`` (the target recorded at start, ``null`` when unknown),
    ``started_at``, ``completed_at``, ``error``; a plain run adds ``jobs``
    (``name``, ``job_id``, ``status``), a sweep adds ``cells`` (each with its
    own ``jobs``) and the ``cell_count`` / ``cells_*`` counters.
    ``orphaned`` is ``true`` when the run is not finished but no process
    owns it any more (it died; jobs already submitted may still run on the
    cluster, see ``jobs``, and nothing resumes it), ``false`` when owned or
    finished, ``null`` when the run never had an owner lock (started from
    the CLI or Web UI). ``in_process`` is ``true`` while this server is
    executing the run.
    """
    try:
        resolved = _kind(kind)
        if resolved is None:
            return err(
                f"kind must be one of {list(_KINDS)}", code="usage_error", param="kind"
            )
        from srunx.observability.storage.connection import initialized_connection

        with initialized_connection() as conn:
            if resolved == "sweep":
                payload = _sweep_run(conn, run_id)
            else:
                payload = _workflow_run(conn, run_id)
            if payload is None:
                return err(f"{resolved} run {run_id} not found", code="not_found")
            payload["orphaned"] = _orphaned(conn, resolved, run_id)
        return ok(**payload, **_common(resolved, run_id))
    except Exception as exc:
        return error_from_exception(exc)


@blocking_tool()
def list_workflow_runs(
    kind: str = "all", status: str | None = None, limit: int = 20
) -> dict[str, Any]:
    """List recent workflow runs and sweeps, newest first.

    Sweep cells are not listed separately; see ``get_workflow_run`` with
    ``kind="sweep"``.

    Args:
        kind: ``all`` (default), ``workflow`` or ``sweep``.
        status: Only runs in this status (``pending``, ``running``,
            ``draining`` (sweeps), ``completed``, ``failed``, ``cancelled``).
        limit: Maximum number of entries (default 20).

    Returns ``runs`` (``kind``, ``run_id``, ``workflow``, ``status``,
    ``triggered_by``, ``started_at``, ``completed_at``) and ``count``.
    """
    try:
        if kind != "all" and _kind(kind) is None:
            return err(
                "kind must be one of ['all', 'workflow', 'sweep']",
                code="usage_error",
                param="kind",
            )
        if limit <= 0:
            return err("limit must be positive", code="usage_error", param="limit")
        if status is not None and status not in _STATUSES:
            return err(
                f"status must be one of {sorted(_STATUSES)}",
                code="usage_error",
                param="status",
            )
        from srunx.observability.storage.connection import initialized_connection

        where = " AND status = ?" if status is not None else ""
        params: tuple[Any, ...] = (status, limit) if status is not None else (limit,)
        entries: list[dict[str, Any]] = []
        with initialized_connection() as conn:
            if kind in ("all", "workflow"):
                rows = conn.execute(
                    "SELECT id, workflow_name, status, triggered_by, started_at, "
                    "completed_at FROM workflow_runs WHERE sweep_run_id IS NULL"
                    f"{where} ORDER BY started_at DESC, id DESC LIMIT ?",
                    params,
                ).fetchall()
                entries += [_entry("workflow", r) for r in rows]
            if kind in ("all", "sweep"):
                rows = conn.execute(
                    "SELECT id, name, status, submission_source, started_at, "
                    f"completed_at FROM sweep_runs WHERE 1 = 1{where} "
                    "ORDER BY started_at DESC, id DESC LIMIT ?",
                    params,
                ).fetchall()
                entries += [_entry("sweep", r) for r in rows]
        entries.sort(key=lambda e: e["started_at"] or "", reverse=True)
        runs = entries[:limit]
        return ok(runs=runs, count=len(runs))
    except Exception as exc:
        return error_from_exception(exc)


def _entry(kind: RunKind, row: sqlite3.Row) -> dict[str, Any]:
    run_id, name, status, triggered_by, started_at, completed_at = tuple(row)
    return {
        "kind": kind,
        "run_id": int(run_id),
        "workflow": name,
        "status": status,
        "triggered_by": triggered_by,
        "started_at": started_at,
        "completed_at": completed_at,
    }
