"""MCP tools: srunx submission history and SLURM accounting (sacct).

``job_history`` reads srunx's own SQLite (only jobs srunx submitted) scoped to
the explicit cluster's scheduler key and, unless ``refresh=False``, refreshes
non-terminal states from that cluster only (``squeue`` first, ``sacct`` for
the jobs no longer queued; 500 ids per call); a state it cannot learn is
``UNKNOWN`` with a warning. ``sacct`` asks the cluster's
accounting database; when that cannot answer (denied, no slurmdbd, non-zero
exit) the result is an ``unavailable`` error, never an empty success.
"""

from __future__ import annotations

import subprocess
from typing import Any, cast

from srunx.domain.job_ids import normalize_job_id
from srunx.mcp.app import blocking_tool
from srunx.mcp.helpers import err, error_from_exception, ok, unavailable
from srunx.mcp.transport import MCP_POLICY, mcp_transport
from srunx.observability.history_refresh import (
    query_states_via_transport,
    refresh_history_rows,
)
from srunx.observability.storage.cli_helpers import list_recent_jobs
from srunx.slurm.accounting import (
    SacctRow,
    build_sacct_filter_args,
    fetch_sacct_rows_local,
    fetch_sacct_rows_ssh,
    filter_out_steps,
)
from srunx.slurm.state_query import JobStates
from srunx.transport.registry import peek_scheduler_key


def _normalize_ids(job_ids: list[str] | None) -> list[str] | None:
    if not job_ids:
        return None
    try:
        return [normalize_job_id(j) for j in job_ids]
    except ValueError as exc:
        raise ValueError(
            f"Invalid job id in job_ids: {exc}. Use e.g. '12345' or '12345_4'."
        ) from None


@blocking_tool()
def job_history(
    cluster: str | None = None,
    limit: int = 50,
    job_ids: list[str] | None = None,
    refresh: bool = True,
) -> dict[str, Any]:
    """List jobs srunx submitted to a cluster (srunx's own history).

    Reads srunx's local SQLite; jobs submitted outside srunx (a manual
    ``sbatch`` on the cluster) are not listed, use ``sacct`` for those.

    With ``refresh`` (default) the jobs whose recorded status is not
    terminal are looked up on ``cluster``: ``squeue`` first (the controller's
    current view), then ``sacct`` for the jobs it does not list as active
    (finished or gone from the queue), 500 ids per call, each call bounded
    by the cluster's SSH timeouts. The result is stored, except for a row
    that changed meanwhile (the stored row is shown) or a job with an open
    watch (shown refreshed, stored by the poller). A row whose state could
    not be learned (cluster unreachable, ``squeue`` failed, ``sacct``
    needed but unavailable, job reported by neither, or gone from
    ``squeue`` while ``sacct`` has not recorded its end yet) has ``status:
    "UNKNOWN"`` (not stored) and the reason is in ``warnings``; when only
    ``sacct`` failed, the jobs ``squeue`` lists are still answered. Every
    row carries ``state_source``: ``"history"`` (recorded value),
    ``"squeue"`` or ``"sacct"`` (refreshed now, by that command),
    ``"unavailable"``, ``"accounting_behind"`` or ``"not_found"``. With
    ``refresh=False`` the tool is a pure database read.

    Times are the stored ISO 8601 strings: UTC (``Z``) for submission times
    and for times this refresh wrote; an end time written by the Web poller
    may be the cluster's local time without an offset.

    Args:
        cluster: Cluster name (required; see ``list_clusters``). Results are
            scoped to that cluster's scheduler key; only this cluster is
            contacted when refreshing.
        limit: Maximum number of jobs (most recent first).
        job_ids: Restrict to these job ids (strings; array ids such as
            ``"123_4"`` are allowed). Not limited by ``limit``.
        refresh: Ask the cluster for non-terminal jobs' current state.
    """
    try:
        if limit <= 0:
            raise ValueError("limit must be positive")
        wanted = _normalize_ids(job_ids)
        scheduler_key = peek_scheduler_key(cluster=cluster, policy=MCP_POLICY)
        jobs = list_recent_jobs(
            limit=limit, job_ids=wanted, scheduler_key=scheduler_key
        )
        warnings: list[str] = []
        if refresh:

            def query(key: str, ids: list[str]) -> JobStates:
                if key != scheduler_key:
                    raise ValueError(f"row from {key!r}, not {scheduler_key!r}")
                with mcp_transport(cluster) as rt:
                    return query_states_via_transport(rt, ids)

            result = refresh_history_rows(jobs, query)
            jobs, warnings = result.rows, result.warnings
        else:
            jobs = [{**job, "state_source": "history"} for job in jobs]
        return ok(
            jobs=jobs,
            count=len(jobs),
            scheduler_key=scheduler_key,
            refreshed=refresh,
            warnings=warnings,
        )
    except Exception as e:
        return error_from_exception(e)


_ACCOUNTING_ERRORS = (
    RuntimeError,
    OSError,  # includes FileNotFoundError (no sacct binary)
    subprocess.CalledProcessError,
    subprocess.TimeoutExpired,
)


@blocking_tool()
def sacct(
    cluster: str | None = None,
    job_ids: list[str] | None = None,
    user: str | None = None,
    all_users: bool = False,
    start: str | None = None,
    end: str | None = None,
    states: list[str] | None = None,
    partition: str | None = None,
    show_steps: bool = False,
) -> dict[str, Any]:
    """Query the cluster's SLURM accounting database via ``sacct``.

    Sees every job SLURM accounted for, including manual ``sbatch`` runs.
    Needs ``slurmdbd``; if accounting cannot answer the call fails with
    ``error_code: "unavailable"`` (an empty ``rows`` list always means "no
    matching records").

    Args:
        cluster: Cluster name (required; see ``list_clusters``).
        job_ids: Job ids (strings; ``"123_4"`` allowed).
        user: Filter to one user (default: sacct's current-user default).
        all_users: Show every user's jobs.
        start: ``--starttime`` (e.g. ``"now-1day"``, ``"2026-04-20"``).
        end: ``--endtime``.
        states: States such as ``["FAILED", "TIMEOUT"]``.
        partition: Filter to one partition.
        show_steps: Include ``.batch`` / ``.extern`` / ``.N`` step rows.
    """
    try:
        wanted = _normalize_ids(job_ids)
        state = ",".join(states) if states else None
        # Validates user / partition / ids up front so a bad argument is a
        # usage error, not mistaken for an accounting outage.
        build_sacct_filter_args(
            job_ids=wanted,
            user=user,
            all_users=all_users,
            start_time=start,
            end_time=end,
            state=state,
            partition=partition,
        )
    except ValueError as e:
        return err(str(e), code="usage_error")

    try:
        with mcp_transport(cluster) as rt:
            filters: dict[str, Any] = {
                "job_ids": wanted,
                "user": user,
                "all_users": all_users,
                "start_time": start,
                "end_time": end,
                "state": state,
                "partition": partition,
            }
            try:
                rows: list[SacctRow]
                if rt.transport_type == "ssh":
                    from srunx.slurm.clients.ssh import SlurmSSHClient

                    rows = fetch_sacct_rows_ssh(
                        cast(SlurmSSHClient, rt.job_ops), **filters
                    )
                else:
                    rows = fetch_sacct_rows_local(**filters)
            except _ACCOUNTING_ERRORS as exc:
                detail = str(getattr(exc, "stderr", "") or exc).strip()
                return unavailable("SLURM accounting (sacct) is unavailable", detail)
        if not show_steps:
            rows = filter_out_steps(rows)
        return ok(rows=[r.to_dict() for r in rows], count=len(rows))
    except Exception as e:
        return error_from_exception(e)
