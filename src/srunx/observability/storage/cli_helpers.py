"""Helper functions used by the CLI submit + monitor paths.

These wrap the per-call ``init_db`` + ``open_connection`` dance that
every CLI-side write to the state DB needs. Failures are best-effort —
they log at debug and never propagate, so a state-DB outage can never
break the caller's primary flow (submit / monitor).

This replaces the dual-write helpers that lived inside
``srunx.history`` before the history cutover (P2-4 #A).
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

from srunx.common.logging import get_logger

if TYPE_CHECKING:
    from srunx.domain import JobStatus, JobType
    from srunx.observability.storage.models import (
        SubmissionSource,
        TransportType,
        WorkflowRunTriggeredBy,
    )
    from srunx.slurm.protocols import JobSnapshot

logger = get_logger(__name__)


def record_submission_from_job(
    job: JobType,
    *,
    workflow_name: str | None = None,
    workflow_run_id: int | None = None,
    transport_type: TransportType = "local",
    profile_name: str | None = None,
    scheduler_key: str = "local",
    submission_source: SubmissionSource | None = None,
    metadata: dict[str, Any] | None = None,
) -> None:
    """Insert a ``jobs`` row + seed a ``PENDING`` transition for ``job``.

    ``workflow_name`` picks the default ``submission_source`` ("workflow"
    vs "cli") when the caller does not pass ``submission_source``
    explicitly. ``workflow_run_id`` — when provided — links the job back
    to its ``workflow_runs`` row.

    ``transport_type`` / ``profile_name`` / ``scheduler_key`` describe
    where the job was submitted to. Defaults are the local-SLURM triple
    so existing callers (CLI ``srunx submit``, local ``Slurm.submit``)
    record exactly what they did before. SSH callers (``SlurmSSHClient``
    on the Web / MCP / future CLI paths) must pass the matching triple;
    :func:`srunx.observability.storage.repositories.jobs._validate_transport_triple` rejects
    mismatches before they reach the DB.

    Fails closed — any exception is logged at debug and silently
    swallowed. The caller must NOT depend on a non-None return.
    """
    try:
        if job.job_id is None:
            return

        from srunx.domain import Job
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.job_state_transitions import (
            JobStateTransitionRepository,
        )
        from srunx.observability.storage.repositories.jobs import JobRepository

        # ``submission_source`` falls back to the original workflow/cli
        # heuristic when the caller does not set it explicitly. The
        # Literal cast keeps mypy happy under ``from __future__ import
        # annotations``.
        effective_source: Literal["cli", "web", "workflow"]
        if submission_source is not None:
            effective_source = submission_source  # type: ignore[assignment]
        else:
            effective_source = "workflow" if workflow_name else "cli"

        with initialized_connection() as conn:
            resources = getattr(job, "resources", None)
            environment = getattr(job, "environment", None)
            command_val: list[str] | None = None
            if isinstance(job, Job) and job.command is not None:
                command_val = (
                    job.command if isinstance(job.command, list) else [str(job.command)]
                )

            job_repo = JobRepository(conn)
            row_id = job_repo.record_submission(
                job_id=job.job_id,
                name=job.name,
                status=(job._status.value if hasattr(job, "_status") else "PENDING"),
                submission_source=effective_source,
                transport_type=transport_type,
                profile_name=profile_name,
                scheduler_key=scheduler_key,
                command=command_val,
                nodes=getattr(resources, "nodes", None) if resources else None,
                gpus_per_node=(
                    getattr(resources, "gpus_per_node", None) if resources else None
                ),
                memory_per_node=(
                    getattr(resources, "memory_per_node", None) if resources else None
                ),
                time_limit=(
                    getattr(resources, "time_limit", None) if resources else None
                ),
                partition=(
                    getattr(resources, "partition", None) if resources else None
                ),
                nodelist=(getattr(resources, "nodelist", None) if resources else None),
                conda=(getattr(environment, "conda", None) if environment else None),
                venv=(getattr(environment, "venv", None) if environment else None),
                env_vars=(
                    getattr(environment, "env_vars", None) if environment else None
                ),
                workflow_run_id=workflow_run_id,
                metadata=metadata,
            )
            # Seed a baseline transition only when we actually inserted
            # the row. INSERT OR IGNORE returns 0 when the row already
            # exists; seeding again would be harmless but produces
            # noise in the transitions table.
            if row_id > 0:
                JobStateTransitionRepository(conn).insert(
                    job_id=job.job_id,
                    from_status=None,
                    to_status="PENDING",
                    source="webhook",
                    scheduler_key=scheduler_key,
                )
    except Exception as exc:  # noqa: BLE001 — best-effort
        logger.debug(f"record_submission_from_job failed: {exc}")


def create_cli_workflow_run(
    workflow_name: str,
    *,
    yaml_path: str | None = None,
    args: dict[str, Any] | None = None,
    triggered_by: WorkflowRunTriggeredBy = "cli",
) -> int | None:
    """Insert a ``workflow_runs`` row for a runner-launched workflow.

    ``triggered_by`` records the origin (``"cli"`` unless the caller is MCP etc.).

    Called at the start of :meth:`srunx.runtime.workflow.runner.WorkflowRunner.run` so
    CLI workflow submissions carry the same ``workflow_run_id`` that
    the Web UI path creates. Without this row, ``compute_workflow_stats``
    (``JOIN workflow_runs ON workflow_run_id``) reports zero CLI jobs
    per workflow even though they're in ``jobs``.

    Returns the new row id, or ``None`` on any error so the caller
    treats the link as best-effort and keeps submitting.
    """
    try:
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.workflow_runs import (
            WorkflowRunRepository,
        )

        with initialized_connection() as conn:
            return WorkflowRunRepository(conn).create(
                workflow_name=workflow_name,
                yaml_path=yaml_path,
                args=args,
                triggered_by=triggered_by,
            )
    except Exception as exc:  # noqa: BLE001 — best-effort
        logger.debug(f"create_cli_workflow_run failed: {exc}")
        return None


def record_completion(
    job_id: str,
    status: JobStatus,
    *,
    scheduler_key: str = "local",
) -> None:
    """Mark ``job_id`` terminal in ``jobs`` + append a cli_monitor transition.

    No-ops if the job row doesn't exist in the state DB yet (e.g. the
    poller hasn't observed it, or it pre-dates the cutover). The
    read-modify-write of ``job_state_transitions`` runs inside a
    ``BEGIN IMMEDIATE`` so two racing observers (e.g. CLI monitor +
    poller) can't both append the same terminal state.

    ``scheduler_key`` defaults to ``'local'`` so the CLI monitor path
    (which only observes local SLURM) behaves identically to pre-V5.
    """
    try:
        from srunx.observability.storage.connection import (
            initialized_connection,
            transaction,
        )
        from srunx.observability.storage.repositories.job_state_transitions import (
            JobStateTransitionRepository,
        )
        from srunx.observability.storage.repositories.jobs import JobRepository

        with initialized_connection() as conn:
            repo = JobRepository(conn)
            if repo.get(job_id, scheduler_key=scheduler_key) is None:
                return
            transition_repo = JobStateTransitionRepository(conn)
            with transaction(conn, "IMMEDIATE"):
                latest = transition_repo.latest_for_job(
                    job_id, scheduler_key=scheduler_key
                )
                latest_status = latest.to_status if latest is not None else None
                if latest_status != status.value:
                    transition_repo.insert(
                        job_id=job_id,
                        from_status=latest_status,
                        to_status=status.value,
                        source="cli_monitor",
                        scheduler_key=scheduler_key,
                    )
                repo.update_completion(
                    job_id, status.value, scheduler_key=scheduler_key
                )
    except Exception as exc:  # noqa: BLE001 — best-effort
        logger.debug(f"record_completion failed: {exc}")


def record_refreshed_states(
    scheduler_key: str, updates: dict[str, tuple[str, JobSnapshot]]
) -> dict[str, dict[str, Any]]:
    """Store states that a history refresh read from the scheduler.

    *updates* maps a job id to ``(status the row was read with, snapshot)``.
    Inside one ``BEGIN IMMEDIATE`` transaction each row is re-read and written
    only when its status still equals the one it was read with and is not
    terminal (compare-and-set). Otherwise another observer (the poller, a CLI
    monitor) wrote after the read, its value may be newer than this ``sacct``
    answer, and it is kept.

    A job with an open watch is not written at all: the ActiveWatchPoller
    owns it. A status stored here without a transition would be put back by
    the poller's own older observation, and a transition stored here would
    stop the poller from emitting the watch's notification.

    When the status is unchanged a stored duration is never made smaller
    (two refreshes that read the same row can finish in either order).

    A write updates the ``jobs`` row (status, start / end, duration) and
    appends a ``poller`` transition when the status changed: the refresh is a
    one-shot poll of the scheduler, the same kind of observation the
    ActiveWatchPoller records. ``UNKNOWN`` is never stored.

    Returns, for each row left alone because it changed since the read, the
    stored ``status`` / ``completed_at`` / ``duration_seconds`` (the
    :meth:`JobRepository.list_recent_as_dict` names) so the caller can show
    the stored row as a whole. Best-effort like the other recorders: errors
    are logged at debug and an empty dict is returned.
    """
    try:
        from srunx.domain.job_ids import normalize_job_id
        from srunx.observability.history_refresh import TERMINAL_STATES
        from srunx.observability.storage.connection import (
            initialized_connection,
            transaction,
        )
        from srunx.observability.storage.repositories.job_state_transitions import (
            JobStateTransitionRepository,
        )
        from srunx.observability.storage.repositories.jobs import JobRepository
        from srunx.observability.storage.repositories.watches import WatchRepository

        kept: dict[str, dict[str, Any]] = {}
        with initialized_connection() as conn:
            jobs = JobRepository(conn)
            transitions = JobStateTransitionRepository(conn)
            watches = WatchRepository(conn)
            with transaction(conn, "IMMEDIATE"):
                for job_id, (read_status, snap) in updates.items():
                    if snap.status == "UNKNOWN":
                        continue
                    if watches.list_by_target("job", f"job:{scheduler_key}:{job_id}"):
                        continue
                    row = conn.execute(
                        "SELECT status, completed_at, duration_secs FROM jobs "
                        "WHERE scheduler_key = ? AND job_id = ?",
                        (scheduler_key, normalize_job_id(job_id)),
                    ).fetchone()
                    if row is None:
                        continue
                    stored = str(row["status"])
                    if stored != read_status or stored in TERMINAL_STATES:
                        kept[job_id] = {
                            "status": stored,
                            "completed_at": row["completed_at"],
                            "duration_seconds": row["duration_secs"],
                        }
                        continue
                    duration = snap.duration_secs
                    stored_duration = row["duration_secs"]
                    if (
                        snap.status == stored
                        and duration is not None
                        and stored_duration is not None
                        and duration < stored_duration
                    ):
                        # Same status, smaller duration: an older answer
                        # written after a newer one. Keep the larger value.
                        duration = None
                    latest = transitions.latest_for_job(
                        job_id, scheduler_key=scheduler_key
                    )
                    latest_status = latest.to_status if latest is not None else None
                    if latest_status != snap.status:
                        transitions.insert(
                            job_id=job_id,
                            from_status=latest_status,
                            to_status=snap.status,
                            source="poller",
                            scheduler_key=scheduler_key,
                        )
                    jobs.update_status(
                        job_id,
                        snap.status,
                        scheduler_key=scheduler_key,
                        started_at=utc_iso(snap.started_at),
                        completed_at=utc_iso(snap.completed_at),
                        duration_secs=duration,
                    )
        return kept
    except Exception as exc:  # noqa: BLE001 — best-effort
        logger.debug(f"record_refreshed_states failed: {exc}")
        return {}


def utc_iso(value: datetime | None) -> str | None:
    """``now_iso``'s format (UTC, ``Z``); a naive value is taken as UTC."""
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return (
        value.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    )


def record_job_metadata(
    job_id: str, patch: dict[str, Any], *, scheduler_key: str
) -> None:
    """Merge ``patch`` into an already-recorded job's ``metadata``.

    Best-effort like the other recorders: a missing row or any DB problem is
    logged at debug and ignored, so it never fails a submission that already
    succeeded.
    """
    try:
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.jobs import JobRepository

        with initialized_connection() as conn:
            if not JobRepository(conn).merge_metadata(
                job_id, patch, scheduler_key=scheduler_key
            ):
                logger.debug(
                    f"record_job_metadata: no row for {scheduler_key}/{job_id}"
                )
    except Exception as exc:  # noqa: BLE001 — best-effort
        logger.debug(f"record_job_metadata failed: {exc}")


def recorded_array_ids(job_ids: list[str], *, scheduler_key: str) -> set[str]:
    """Return the subset of ``job_ids`` srunx recorded as ``--array`` submissions.

    Reads ``metadata.array`` written at submission time. Best-effort: any DB
    problem yields an empty set, in which case array parents are recognised
    only from the scheduler's own task rows.
    """
    try:
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.jobs import JobRepository

        found: set[str] = set()
        with initialized_connection() as conn:
            repo = JobRepository(conn)
            for jid in job_ids:
                row = repo.get(jid, scheduler_key=scheduler_key)
                if row is not None and (row.metadata or {}).get("array") is True:
                    found.add(jid)
        return found
    except Exception as exc:  # noqa: BLE001 — best-effort
        logger.debug(f"recorded_array_ids failed: {exc}")
        return set()


def list_recent_jobs(
    limit: int = 100,
    *,
    job_ids: list[str] | None = None,
    scheduler_key: str | None = None,
) -> list[dict[str, Any]]:
    """Return the N most recent jobs as legacy-shaped dicts.

    Thin wrapper around :meth:`JobRepository.list_recent_as_dict`.
    When ``job_ids`` is supplied, the SQL filter pushes the IDs down
    and bypasses the ``LIMIT`` so the CLI's ``srunx history -j <id>``
    finds rows that fell outside the most recent ``limit`` page.

    ``scheduler_key`` (``"local"`` / ``"ssh:<profile>"``) scopes to
    a single transport — passed through to the SQL ``WHERE`` so
    ``srunx history --cluster X`` only sees that cluster's jobs.
    """
    from srunx.observability.storage.connection import initialized_connection
    from srunx.observability.storage.repositories.jobs import JobRepository

    with initialized_connection() as conn:
        return JobRepository(conn).list_recent_as_dict(
            limit=limit, job_ids=job_ids, scheduler_key=scheduler_key
        )
