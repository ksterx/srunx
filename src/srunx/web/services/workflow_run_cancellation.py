"""Workflow run cancellation.

Wraps ``POST /api/workflows/runs/{run_id}/cancel`` around the shared
runtime service (:func:`srunx.runtime.workflow.cancel.cancel_workflow_run`):
a single atomic terminal transition via ``WorkflowRunStateService``, then a
best-effort ``scancel`` of every job the run is known to have. This module only
maps the outcome to HTTP and hops to a worker thread.
"""

from __future__ import annotations

import sqlite3
from functools import partial
from typing import Any

import anyio
from fastapi import HTTPException

from srunx.runtime.workflow.cancel import (
    RunAlreadyTerminalError,
    RunNotFoundError,
    cancel_workflow_run,
)
from srunx.slurm.clients.ssh import SlurmSSHClient

from ..deps import job_canceller
from .workflow_run_query import parse_run_id


class WorkflowRunCancellationService:
    """Cancel a running workflow (scancel its live children + mark the run)."""

    def __init__(self, terminal_statuses: frozenset[str]) -> None:
        self._terminal = terminal_statuses

    async def cancel(
        self,
        *,
        run_id: str,
        conn: sqlite3.Connection,
        adapter: SlurmSSHClient,
    ) -> dict[str, Any]:
        rid = parse_run_id(run_id)
        # No RunControl: a run executing in another process notices the
        # cancel through its DB row.
        try:
            result = await anyio.to_thread.run_sync(
                partial(
                    cancel_workflow_run,
                    rid,
                    cancel_job=adapter.cancel_job,
                    conn=conn,
                    terminal_statuses=self._terminal,
                    # Each job is cancelled on the cluster it was recorded on,
                    # not necessarily the UI's selected one.
                    cancel_for=job_canceller(adapter),
                )
            )
        except RunNotFoundError as exc:
            raise HTTPException(404, f"Run '{run_id}' not found") from exc
        except RunAlreadyTerminalError as exc:
            raise HTTPException(422, f"Run is already {exc.status}") from exc

        response: dict[str, Any] = {"status": "cancelled", "run_id": str(rid)}
        if result.warnings:
            response["warnings"] = list(result.warnings)
        return response
