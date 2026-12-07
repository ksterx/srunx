"""Sweep runs read + cancel endpoints: ``/api/sweep_runs/*``.

Phase G exposes just enough surface for the Web UI Phase I work:
list, detail, cell list, and cancel.
"""

from __future__ import annotations

import sqlite3
from functools import partial
from typing import Any

import anyio
from fastapi import APIRouter, Depends, HTTPException

from srunx.observability.storage.repositories.sweep_runs import SweepRunRepository
from srunx.runtime.workflow.cancel import (
    RunAlreadyTerminalError,
    RunNotFoundError,
)
from srunx.runtime.workflow.cancel import (
    cancel_sweep_run as cancel_sweep_run_service,
)
from srunx.slurm.clients.ssh import SlurmSSHClient

from ..deps import get_adapter_or_none, get_db_conn

router = APIRouter(prefix="/api/sweep_runs", tags=["sweep_runs"])


def _serialize_sweep(row: Any) -> dict[str, Any]:
    """Convert a :class:`~srunx.observability.storage.models.SweepRun` into a JSON-friendly dict."""
    return {
        "id": row.id,
        "name": row.name,
        "workflow_yaml_path": row.workflow_yaml_path,
        "status": row.status,
        "matrix": row.matrix,
        "args": row.args,
        "fail_fast": row.fail_fast,
        "max_parallel": row.max_parallel,
        "cell_count": row.cell_count,
        "cells_pending": row.cells_pending,
        "cells_running": row.cells_running,
        "cells_completed": row.cells_completed,
        "cells_failed": row.cells_failed,
        "cells_cancelled": row.cells_cancelled,
        "submission_source": row.submission_source,
        "started_at": row.started_at.isoformat() if row.started_at else None,
        "completed_at": (row.completed_at.isoformat() if row.completed_at else None),
        "cancel_requested_at": (
            row.cancel_requested_at.isoformat() if row.cancel_requested_at else None
        ),
        "error": row.error,
    }


@router.get("")
async def list_sweep_runs(
    conn: sqlite3.Connection = Depends(get_db_conn),
) -> list[dict[str, Any]]:
    def _load() -> list[dict[str, Any]]:
        rows = SweepRunRepository(conn).list_all(limit=200)
        return [_serialize_sweep(r) for r in rows]

    return await anyio.to_thread.run_sync(_load)


@router.get("/{sweep_run_id}")
async def get_sweep_run(
    sweep_run_id: int,
    conn: sqlite3.Connection = Depends(get_db_conn),
) -> dict[str, Any]:
    def _load() -> dict[str, Any]:
        row = SweepRunRepository(conn).get(sweep_run_id)
        if row is None:
            raise HTTPException(
                status_code=404, detail=f"Sweep run {sweep_run_id} not found"
            )
        return _serialize_sweep(row)

    return await anyio.to_thread.run_sync(_load)


@router.get("/{sweep_run_id}/cells")
async def list_sweep_cells(
    sweep_run_id: int,
    conn: sqlite3.Connection = Depends(get_db_conn),
) -> list[dict[str, Any]]:
    """Return all workflow_runs rows linked to the sweep.

    Order: (status, started_at ASC) so callers see a stable progression
    through the sweep's cells.
    """

    def _load() -> list[dict[str, Any]]:
        if SweepRunRepository(conn).get(sweep_run_id) is None:
            raise HTTPException(
                status_code=404, detail=f"Sweep run {sweep_run_id} not found"
            )
        rows = conn.execute(
            """
            SELECT id, workflow_name, status, started_at, completed_at,
                   args, error, triggered_by
            FROM workflow_runs
            WHERE sweep_run_id = ?
            ORDER BY status, started_at ASC, id ASC
            """,
            (sweep_run_id,),
        ).fetchall()
        result: list[dict[str, Any]] = []
        for r in rows:
            result.append(
                {
                    "id": r["id"],
                    "workflow_name": r["workflow_name"],
                    "status": r["status"],
                    "started_at": r["started_at"],
                    "completed_at": r["completed_at"],
                    "args": _loads_json(r["args"]),
                    "error": r["error"],
                    "triggered_by": r["triggered_by"],
                }
            )
        return result

    return await anyio.to_thread.run_sync(_load)


def _loads_json(raw: Any) -> Any:
    if raw is None:
        return None
    if isinstance(raw, (dict, list)):
        return raw
    try:
        import json as _json

        return _json.loads(raw)
    except (TypeError, ValueError):
        return None


@router.post("/{sweep_run_id}/cancel", status_code=202)
async def cancel_sweep_run(
    sweep_run_id: int,
    adapter: SlurmSSHClient | None = Depends(get_adapter_or_none),
    conn: sqlite3.Connection = Depends(get_db_conn),
) -> dict[str, Any]:
    """Cancel a sweep through the shared cancel service.

    Pending cells are drained and running cells stopped (their jobs
    ``scancel``led), whether the sweep runs in this process or another one.
    Only jobs recorded on the selected cluster are ``scancel``led there; any
    other job (or every job, with no cluster selected) is reported in
    ``warnings``.
    """

    def _cancel_job(job_id: str) -> None:
        if adapter is None:
            raise RuntimeError("no cluster selected; job was not cancelled")
        adapter.cancel_job(job_id)

    try:
        result = await anyio.to_thread.run_sync(
            partial(
                cancel_sweep_run_service,
                sweep_run_id,
                cancel_job=_cancel_job,
                conn=conn,
                scheduler_key=adapter.scheduler_key if adapter else None,
            )
        )
    except RunNotFoundError as exc:
        raise HTTPException(
            status_code=404, detail=f"Sweep run {sweep_run_id} not found"
        ) from exc
    except RunAlreadyTerminalError as exc:
        raise HTTPException(
            status_code=422, detail=f"Sweep run is already {exc.status}"
        ) from exc

    def _reload() -> Any:
        return SweepRunRepository(conn).get(sweep_run_id)

    final = await anyio.to_thread.run_sync(_reload)
    if final is None:
        raise HTTPException(
            status_code=404, detail=f"Sweep run {sweep_run_id} not found"
        )
    body = _serialize_sweep(final)
    if result.warnings:
        body["warnings"] = list(result.warnings)
    return body
