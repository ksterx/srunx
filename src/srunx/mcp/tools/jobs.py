"""MCP tools for SLURM job lifecycle: submit / list / status / cancel / logs.

Every tool takes an explicit ``cluster`` name (see
:mod:`srunx.mcp.transport`); there is no implicit default. All clusters run
through the shared
``resolve_transport`` handle, so local and SSH share one code path
(``rt.job_ops``) instead of forking into hand-rolled ``squeue`` / ``scancel``
shell calls.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

from srunx.common.config import SrunxConfig, load_settings
from srunx.common.exceptions import TransportError
from srunx.common.logging import get_logger
from srunx.common.slurm_env import QUERY_ENV_PREFIXES
from srunx.domain import Job
from srunx.domain.jobs import validate_env_var_key
from srunx.mcp.app import blocking_tool, mcp
from srunx.mcp.helpers import (
    err,
    error_from_exception,
    job_to_dict,
    mount_busy,
    ok,
    require_approved,
    unavailable,
    validate_job_id,
)
from srunx.mcp.tools.notifications import attach_by_endpoint_name, resolve_endpoint
from srunx.mcp.transport import mcp_transport, open_mcp_transport
from srunx.runtime.sbatch.errors import SbatchUsageError
from srunx.runtime.sbatch.plan import (
    load_sbatch_config,
    plan_sbatch,
    render_plan_script,
)
from srunx.runtime.sbatch.request import SbatchPlan, SbatchRequest
from srunx.runtime.sbatch.submit import submit_sbatch
from srunx.slurm.logs import (
    LogNotFoundError,
    default_search_dirs,
    read_log,
    resolve_log_paths,
)
from srunx.slurm.protocols import JobSnapshot
from srunx.slurm.queue_filters import (
    compile_patterns,
    filter_by_job_ids,
    filter_queue_jobs,
)
from srunx.slurm.scancel import validate_scancel_job_id
from srunx.slurm.waits import MAX_WAIT_SECONDS, wait_for_terminal
from srunx.sync import approval
from srunx.transport import slurm_runner_for

logger = get_logger(__name__)


@blocking_tool()
def submit_job(
    command: str | None = None,
    script_path: str | None = None,
    script_args: list[str] | None = None,
    name: str | None = None,
    nodes: int | None = None,
    gpus_per_node: int | None = None,
    gres: str | None = None,
    ntasks_per_node: int | None = None,
    cpus_per_task: int | None = None,
    memory_per_node: str | None = None,
    time_limit: str | None = None,
    partition: str | None = None,
    nodelist: str | None = None,
    conda: str | None = None,
    venv: str | None = None,
    container: str | None = None,
    container_runtime: str | None = None,
    no_container: bool = False,
    env_vars: dict[str, str] | None = None,
    template: str | None = None,
    unset: list[str] | None = None,
    sbatch_args: list[str] | None = None,
    sync: bool | None = None,
    force_sync: bool = False,
    approve_new_target: bool = False,
    snapshot: bool = False,
    snapshot_rev: str | None = None,
    dry_run: bool = False,
    endpoint: str | None = None,
    preset: str | None = None,
    log_dir: str | None = None,
    work_dir: str | None = None,
    cluster: str | None = None,
    project: str | None = None,
) -> dict[str, Any]:
    """Submit a SLURM job, exactly as ``srunx sbatch`` would.

    Runs through the same service as the CLI. Omitted arguments come from the
    cluster's configured defaults (user config, and the project's when
    ``project`` is given); only arguments you pass are forwarded to
    ``sbatch``. Environment variable values are never echoed back.

    Args:
        command: Shell command, run as ``bash -c <command>`` on the compute
            node. Exclusive with ``script_path``.
        script_path: Sbatch script to submit (absolute, or relative to
            ``project``). Over SSH, a script under one of the project's mounts
            is synced and run in place on the cluster.
        script_args: Arguments passed to the script (``script_path`` only).
        name: Job name (default: ``job``).
        nodes: Number of compute nodes to allocate
        gpus_per_node: Number of GPUs per node (0 for CPU-only)
        gres: Generic resource passed through verbatim (e.g. "gpu:4")
        ntasks_per_node: Number of tasks per node
        cpus_per_task: Number of CPUs per task
        memory_per_node: Memory per node (e.g. "32GB", "64G")
        time_limit: Wall time limit (e.g. "4:00:00", "1-00:00:00")
        partition: SLURM partition name (e.g. "gpu", "cpu")
        nodelist: Specific nodes to use (e.g. "node001,node002")
        conda: Conda environment name to activate before running
        venv: Path to Python virtual environment to activate
        container: Container image or ``key=value,...`` spec
        container_runtime: ``pyxis`` or ``apptainer``
        no_container: Ignore a configured default container
        env_vars: Environment variables, merged over the configured ones
        template: Template name or path to render the job script with
        unset: Config defaults to drop for this submission (e.g. ["partition"])
        sbatch_args: Extra raw ``sbatch`` tokens (e.g. ["--array=1-4",
            "--exclude=n1"]); they win over configured defaults.
            ``--parsable``, ``--wrap``, ``--clusters``/``-M`` etc. are rejected.
        sync: Sync the script's mount before submitting (default: the
            configured ``sync.auto``); ``False`` skips the rsync.
        force_sync: Take over a mount another workstation synced last.
        approve_new_target: Approve the first sync to a new remote path. Without
            it an unapproved target returns ``error_code="needs_approval"`` and
            nothing is transferred; ask the user, then call again with this set.
        snapshot: Run from a read-only per-commit snapshot of the project's git
            repo (SSH only; needs ``project``).
        snapshot_rev: Snapshot this revision instead of HEAD (implies ``snapshot``).
        dry_run: Plan only: return the resolved values, the final ``sbatch``
            arguments, the script (or its ``#SBATCH`` directives) and whether a
            sync would run. Nothing is synced, approved, snapshotted, locked or
            submitted.
        endpoint: Notification endpoint name; attaches a watch to the new job.
            A failure to attach is reported under ``notification`` and does not
            fail the submission. Deliveries are sent by the web server's poller.
        preset: Notification preset (default: the configured ``default_preset``).
        log_dir: Directory for stdout/stderr log files
        work_dir: Working directory for the job. Over SSH it falls back to the
            configured ``work_dir``; with neither the call fails.
        cluster: Cluster name (required; see ``list_clusters``).
        project: Project root whose ``.srunx/config.toml`` applies.
    """
    try:
        with mcp_transport(cluster, project=project) as rt:
            if (snapshot or snapshot_rev is not None) and not project:
                raise SbatchUsageError(
                    "snapshot submission needs `project` (the git repository "
                    "to snapshot).",
                    param_hint="project",
                )
            request = SbatchRequest(
                script=_resolve_script(script_path, project),
                wrap=command,
                script_args=tuple(script_args or ()),
                name=name,
                nodes=nodes,
                gpus_per_node=gpus_per_node,
                gres=gres,
                ntasks_per_node=ntasks_per_node,
                cpus_per_task=cpus_per_task,
                memory_per_node=memory_per_node,
                time_limit=time_limit,
                partition=partition,
                nodelist=nodelist,
                log_dir=log_dir,
                work_dir=work_dir,
                conda=conda,
                venv=venv,
                container=container,
                container_runtime=container_runtime,
                no_container=no_container,
                env_vars=_validated_env(env_vars),
                template=template,
                sbatch_args=tuple(sbatch_args or ()),
                sync=sync,
                force_sync=force_sync,
                snapshot=snapshot,
                snapshot_rev=snapshot_rev,
            )
            plan, config = _plan_request(request, rt, cluster=cluster, unset=unset)
            effective = preset or config.notifications.default_preset
            if endpoint:
                # Before anything moves: a bad endpoint or preset must not
                # surface only after the job has been submitted.
                resolve_endpoint(endpoint, effective)
            if dry_run:
                return _dry_run_response(plan, rt)
            busy = _held_mount(plan, rt)
            if busy is not None:
                return busy
            _require_sync_approval(plan, rt, approve_new_target=approve_new_target)
            result = submit_sbatch(plan, rt, assume_yes=approve_new_target)
            response = ok(
                job_id=result.job_id,
                name=result.name,
                status=job_to_dict(result.job)["status"],
                route=result.route,
                synced_mount=result.synced_mount,
                sbatch_args=list(plan.extra_sbatch_args),
                warnings=[*plan.warnings, *result.warnings],
            )
            if endpoint:
                # Only an explicit ``endpoint`` opts in; the web UI's
                # default-endpoint setting is never consulted here.
                response["notification"] = _attach_notification(
                    result.job_id,
                    endpoint,
                    effective,
                    scheduler_key=rt.scheduler_key,
                )
            return response
    except subprocess.CalledProcessError as e:
        # sbatch ran and refused the job: a rejected submission, not a
        # scheduler that cannot be asked.
        detail = e.stderr.strip() if isinstance(e.stderr, str) else ""
        return err(
            f"sbatch rejected the job (exit {e.returncode})",
            code="submit_failed",
            detail=detail[:500] or None,
        )
    except Exception as e:
        return error_from_exception(e)


def _resolve_script(script_path: str | None, project: str | None) -> Path | None:
    """Absolute script path; a relative one is taken from the project root."""
    if script_path is None:
        return None
    path = Path(script_path).expanduser()
    if path.is_absolute():
        return path
    if not project:
        raise SbatchUsageError(
            "script_path must be absolute unless `project` is given.",
            param_hint="script_path",
        )
    return Path(project).expanduser().resolve() / path


def _require_sync_approval(
    plan: SbatchPlan, rt: Any, *, approve_new_target: bool
) -> None:
    """Refuse a first sync to an unapproved target unless the caller approved it.

    ``submit_sbatch`` would otherwise ask interactively (``typer.confirm``)
    when stdin is a terminal. Checking first keeps that branch unreachable
    from MCP: the agent gets a structured ``needs_approval`` and nothing is
    transferred.
    """
    mount = plan.in_place_mount
    if mount is None or not plan.sync_required:
        return
    require_approved(
        rt.profile_name or plan.cluster_name,
        mount.local,
        mount.remote,
        approve_new_target=approve_new_target,
    )


def _validated_env(env_vars: dict[str, str] | None) -> dict[str, str] | None:
    if env_vars is None:
        return None
    # Same rule as JobEnvironment, applied up front: pydantic's own error
    # would echo the whole mapping (values included) as ``input_value``.
    for key in env_vars:
        validate_env_var_key(key)
    return dict(env_vars)


def _plan_request(
    request: SbatchRequest,
    rt: Any,
    *,
    cluster: str | None,
    unset: list[str] | None,
) -> tuple[SbatchPlan, SrunxConfig]:
    """Plan *request* against the effective config of the explicit *cluster*."""
    assert cluster is not None  # mcp_transport rejected a missing cluster
    settings = load_settings(reload=True)
    config = load_sbatch_config(cluster, unset or [], settings=settings)
    _, origin = settings.cluster_source(cluster)
    plan = plan_sbatch(
        request,
        config=config,
        cluster_name=cluster,
        cluster_origin=origin,
        cwd=Path(config.project_root) if config.project_root else Path.cwd(),
    )
    context = rt.submission_context
    if (
        rt.transport_type == "ssh"
        and isinstance(plan.job, Job)
        and not plan.job.work_dir
        and not (context is not None and context.default_work_dir)
    ):
        raise SbatchUsageError(
            "work_dir is required for SSH job submission (the local cwd does "
            "not exist on the remote cluster): pass work_dir or configure "
            "defaults.work_dir.",
            param_hint="work_dir",
        )
    return plan, config


def _held_mount(plan: SbatchPlan, rt: Any) -> dict[str, Any] | None:
    """``mount_busy`` when the in-place mount is held by a background run."""
    mount = plan.in_place_mount
    if plan.route != "in_place" or mount is None:
        return None
    return mount_busy(rt.profile_name or plan.cluster_name, mount.name)


def _dry_run_response(plan: SbatchPlan, rt: Any) -> dict[str, Any]:
    """The plan as a response; reads state, changes none."""
    data = plan.to_dict()
    response = ok(
        dry_run=True,
        cluster=data["cluster"],
        mode=data["mode"],
        route=plan.route,
        job=data["job"],
        sbatch_args=data["sbatch_args"],
        resolved=data["resolved"],
        resolved_env_var_names=data["job"]["environment"]["env_var_names"],
        forwarded=data["forwarded"],
        script=render_plan_script(plan),
        directives=data["directives"],
        snapshot=data["snapshot"],
        would_sync=plan.sync_required,
        warnings=data["warnings"],
    )
    mount = plan.in_place_mount
    if mount is not None and plan.sync_required:
        profile_name = rt.profile_name or plan.cluster_name
        response["sync_target"] = {
            "cluster": profile_name,
            "local": mount.local,
            "remote": mount.remote,
            "approved": approval.is_approved(profile_name, mount.remote),
        }
    return response


def _attach_notification(
    job_id: str, endpoint_name: str, preset: str, *, scheduler_key: str
) -> dict[str, Any]:
    """Attach a watch to the submitted job; failures are returned, not raised.

    The endpoint and preset were validated before submitting, so a failure here
    is a race (the endpoint vanished) or a storage error: reported under
    ``notification`` without failing the job that already exists.
    """
    try:
        attached = attach_by_endpoint_name(
            job_id=job_id,
            endpoint_name=endpoint_name,
            preset=preset,
            scheduler_key=scheduler_key,
        )
        return {
            "attached": True,
            "subscription_id": attached.subscription_id,
            "created": attached.created,
            "preset": preset,
        }
    except Exception as exc:  # noqa: BLE001 — never fail a submitted job
        failure = error_from_exception(exc)
        logger.warning("Failed to attach notification to job {}: {}", job_id, exc)
        code = failure["error_code"]
        return {
            "attached": False,
            "error_code": "attach_failed" if code == "internal_error" else code,
            "error": str(exc),
        }


@blocking_tool()
def list_jobs(
    cluster: str | None = None,
    user: str | None = None,
    me: bool = False,
    job_ids: list[str] | None = None,
    include: list[str] | None = None,
    exclude: list[str] | None = None,
) -> dict[str, Any]:
    """List SLURM jobs in the queue (all users by default, like ``squeue``).

    Filters are the same as ``srunx squeue``.

    Args:
        cluster: Cluster name (required; see ``list_clusters``).
        user: Only this user's jobs.
        me: Only your own jobs (cannot be combined with ``user``).
        job_ids: Only these job ids (strings; ``"123_4"`` allowed).
        include: Keep jobs whose name, partition or nodelist matches any of
            these regexes.
        exclude: Drop jobs whose name, partition or nodelist matches any of
            these regexes.
    """
    try:
        if me and user:
            raise ValueError("'me' cannot be combined with 'user'")
        wanted = [validate_job_id(j) for j in job_ids] if job_ids else None
        include_patterns = compile_patterns(include)
        exclude_patterns = compile_patterns(exclude)
        with mcp_transport(cluster) as rt:
            queued = rt.job_ops.queue(user=user, me=me)
            queued = filter_by_job_ids(queued, wanted)
            queued = filter_queue_jobs(queued, include_patterns, exclude_patterns)
            return ok(
                jobs=[job_to_dict(j) for j in queued],
                count=len(queued),
            )
    except Exception as e:
        return error_from_exception(e)


def _format_duration(seconds: int | None) -> str | None:
    if seconds is None:
        return None
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)
    prefix = f"{days}-" if days else ""
    return f"{prefix}{hours:02d}:{minutes:02d}:{secs:02d}"


def _status_snapshot(rt: Any, job_id: str) -> JobSnapshot | None:
    """Exit code / reason / times for *job_id*; ``None`` when unavailable."""
    try:
        snap = rt.job_ops.queue_by_ids([job_id]).get(job_id)
    except Exception as exc:  # noqa: BLE001 - extras are best effort
        logger.debug("status details unavailable for {}: {}", job_id, exc)
        return None
    return snap if isinstance(snap, JobSnapshot) else None


@blocking_tool()
def get_job_status(job_id: str, cluster: str | None = None) -> dict[str, Any]:
    """Get the status of a specific SLURM job.

    Returns ``name``, ``status``, ``exit_code``, ``reason``, ``started_at``,
    ``completed_at`` (ISO timestamps), ``elapsed``, ``nodelist``,
    ``partition`` and ``user``; a field SLURM does not know is ``null``.

    Args:
        job_id: SLURM job ID to check (array task ids like ``123_4`` allowed)
        cluster: Cluster name (required; see ``list_clusters``).
    """
    try:
        job_id = validate_job_id(job_id)
        with mcp_transport(cluster) as rt:
            job = rt.job_ops.status(job_id)
            data = job_to_dict(job)
            snap = _status_snapshot(rt, job_id)
            data["exit_code"] = snap.exit_code if snap else None
            data["reason"] = snap.reason if snap else None
            data["started_at"] = (
                snap.started_at.isoformat() if snap and snap.started_at else None
            )
            data["completed_at"] = (
                snap.completed_at.isoformat() if snap and snap.completed_at else None
            )
            data["elapsed"] = data.get("elapsed_time") or (
                _format_duration(snap.duration_secs) if snap else None
            )
            if snap and snap.name:
                data["name"] = snap.name
            # job_to_dict already carries job_id; don't double-pass it.
            return ok(**data)
    except Exception as e:
        return error_from_exception(e)


@mcp.tool()
async def wait_for_job(
    job_id: str,
    cluster: str | None = None,
    timeout_seconds: float = 60,
    interval_seconds: float = 10,
) -> dict[str, Any]:
    """Wait (bounded) until a job reaches a terminal state.

    Returns as soon as the job is COMPLETED / FAILED / CANCELLED / TIMEOUT /
    NODE_FAIL / PREEMPTED / OUT_OF_MEMORY / BOOT_FAIL / DEADLINE. At
    ``timeout_seconds`` it returns
    the last observed status with ``timed_out: true`` (call again to keep
    waiting). ``UNKNOWN`` and a job SLURM cannot see yet are not terminal.
    The server keeps answering other tool calls while this waits.

    Args:
        job_id: SLURM job ID (array task ids like ``123_4`` allowed).
        cluster: Cluster name (required; see ``list_clusters``).
        timeout_seconds: How long to wait, 0 to 1800 (default 60).
        interval_seconds: Seconds between polls, at least 1 (default 10).
    """
    import anyio
    import anyio.to_thread

    try:
        job_id = validate_job_id(job_id)
        if not 0 <= timeout_seconds <= MAX_WAIT_SECONDS:
            raise ValueError(
                f"timeout_seconds must be between 0 and {MAX_WAIT_SECONDS}"
            )
        if interval_seconds < 1:
            raise ValueError("interval_seconds must be at least 1")

        # Connecting blocks, so it happens in a worker thread; the transport
        # then stays open for the whole wait (no ContextVar scope involved).
        rt, close = await anyio.to_thread.run_sync(open_mcp_transport, cluster)
        try:
            job_ops: Any = rt.job_ops  # queue_by_ids is on Client, not the Protocol

            def query() -> JobSnapshot | None:
                snap = job_ops.queue_by_ids([job_id], strict=True).get(job_id)
                return snap if isinstance(snap, JobSnapshot) else None

            outcome = await wait_for_terminal(
                query,
                job_id,
                timeout=timeout_seconds,
                interval=interval_seconds,
            )
        finally:
            with anyio.CancelScope(shield=True):
                await anyio.to_thread.run_sync(close)
        return ok(
            job_id=outcome.job_id,
            status=outcome.status,
            terminal=outcome.terminal,
            timed_out=outcome.timed_out,
            elapsed_seconds=round(outcome.elapsed_seconds, 1),
        )
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def cancel_job(job_id: str, cluster: str | None = None) -> dict[str, Any]:
    """Cancel a running or pending SLURM job.

    Runs ``scancel -v`` and succeeds only when scancel confirmed the cancel.
    Errors: ``not_found`` (scancel does not know the id), ``already_terminal``
    (already completing or completed), ``submit_failed`` (scancel refused,
    e.g. another user's job, or the cluster's ``SLURM_CLUSTERS`` lists
    several clusters so the job's cluster is unknown), ``unavailable`` (nothing confirmed, e.g. the
    cluster could not be reached; the job may still run), ``usage_error``
    (an id scancel cannot take, checked before the cluster is contacted).

    Args:
        job_id: SLURM job ID to cancel: ``123``, array task ``123_4`` or
            range ``123_[1-3]``.
        cluster: Cluster name (required; see ``list_clusters``).
    """
    try:
        job_id = validate_job_id(job_id)
        validate_scancel_job_id(job_id)
        with mcp_transport(cluster) as rt:
            rt.job_ops.cancel(job_id)
            return ok(job_id=job_id, message="Job cancelled")
    except TransportError as e:
        # Nothing reached scancel or its answer was lost: retrying is safe.
        return unavailable(f"Could not cancel job {job_id}", str(e))
    except Exception as e:
        return error_from_exception(e)


_LOG_STREAMS = ("stdout", "stderr", "both")
_MAX_LOG_BYTES = 1_048_576


def _log_usage_error(message: str, param: str) -> dict[str, Any]:
    return err(message, code="usage_error", param=param)


def _check_log_args(
    stream: str,
    tail_lines: int | None,
    max_bytes: int,
    offset: int,
    stderr_offset: int,
) -> dict[str, Any] | None:
    if stream not in _LOG_STREAMS:
        return _log_usage_error(
            f"stream must be one of {', '.join(_LOG_STREAMS)}, got {stream!r}",
            "stream",
        )
    if tail_lines is not None and tail_lines <= 0:
        return _log_usage_error("tail_lines must be positive", "tail_lines")
    if not 0 < max_bytes <= _MAX_LOG_BYTES:
        return _log_usage_error(
            f"max_bytes must be between 1 and {_MAX_LOG_BYTES}", "max_bytes"
        )
    if offset < 0:
        return _log_usage_error("offset must not be negative", "offset")
    if stderr_offset < 0:
        return _log_usage_error("stderr_offset must not be negative", "stderr_offset")
    return None


@blocking_tool()
def get_job_logs(
    job_id: str,
    job_name: str | None = None,
    cluster: str | None = None,
    stream: str = "both",
    tail_lines: int | None = 200,
    max_bytes: int = 65536,
    offset: int = 0,
    stderr_offset: int = 0,
) -> dict[str, Any]:
    """Get stdout/stderr logs for a SLURM job (bounded, with real paths).

    Log paths come from SLURM itself (scontrol, then squeue, then sacct),
    falling back to a search under the job's working directory and common
    filename patterns. Array task ids (``123_4``) are supported, including
    ``%A`` / ``%a`` in ``--output``.

    By default the last ``tail_lines`` lines of each stream are returned.
    To follow a log, pass the returned ``next_offset`` back as ``offset``
    (stdout) / ``stderr_offset`` (stderr); an offset above 0 reads forward
    from that byte, up to ``max_bytes``. When the offsets of the streams
    read are all 0 a new read starts: the last ``tail_lines`` lines of each
    stream, or with ``tail_lines=None`` each log from its start. With
    ``stream="both"``, a stream at offset 0 while the other offset is above
    0 is read from its start. To read a log from its start or keep
    following it, pass ``tail_lines=None`` on every call whose offsets are
    all 0, in particular after answers with
    ``next_offset`` 0 (``restarted: true`` or ``empty: true``); with the
    default the lines written in between can be skipped.
    ``truncated`` tells you more data exists (forward read) or older data
    was left out (tail read). A log shorter than its offset, or one that
    became shorter while it was read, was rewritten (e.g. a requeued job):
    the stream has ``restarted: true`` and holds the new log's start
    (forward read) or its last lines (tail read).

    Errors: ``log_not_found`` (with ``tried``, the sources consulted),
    ``log_unreadable`` (with ``path``), ``usage_error``. An empty log file is
    a success with ``empty: true``.

    Args:
        job_id: SLURM job ID, or array task ID such as ``12345_4``
        job_name: Optional job name, used by the filename-pattern fallback
        cluster: Cluster name (required; see ``list_clusters``).
        stream: ``stdout``, ``stderr`` or ``both``
        tail_lines: Lines to return from the end when the offsets of the
            streams read are all 0
            (default 200); ``None`` reads from the start
        max_bytes: Byte cap per stream, applied on the cluster (default 65536)
        offset: Byte offset for stdout (resume from a previous ``next_offset``)
        stderr_offset: Byte offset for stderr
    """
    try:
        job_id = validate_job_id(job_id)
        bad = _check_log_args(stream, tail_lines, max_bytes, offset, stderr_offset)
        if bad is not None:
            return bad
        with mcp_transport(cluster) as rt:
            # The scheduler lookups must not see a login profile's
            # SQUEUE_* / SACCT_* filters (#296).
            run = slurm_runner_for(rt, unset_env_prefixes=QUERY_ENV_PREFIXES)
            loc = resolve_log_paths(
                job_id,
                run,
                job_name=job_name,
                search_dirs=default_search_dirs(rt.transport_type),
                # A ``find`` prints nothing until it ends; a deep home search
                # gets the long timeout, as on the CLI and Web.
                find_run_cmd=slurm_runner_for(rt, long_running=True),
            )
            wanted = ("stdout", "stderr") if stream == "both" else (stream,)
            paths = {"stdout": loc.stdout, "stderr": loc.stderr}
            offsets = {"stdout": offset, "stderr": stderr_offset}
            # A tail read only when every stream read is at offset 0, as in
            # the shared reader: a stream still at 0 while the other is
            # followed is read from its start, or lines written since the
            # last call beyond ``tail_lines`` would be skipped. The offset of
            # a stream not asked for plays no part.
            tail = tail_lines if all(offsets[n] == 0 for n in wanted) else None
            if stream != "both" and paths[stream] is None:
                other = "stderr" if stream == "stdout" else "stdout"
                raise LogNotFoundError(
                    job_id,
                    [f"{loc.source}: resolved a {other} path but no {stream} path"],
                )
            result: dict[str, Any] = {"job_id": job_id, "source": loc.source}
            for name in wanted:
                path = paths[name]
                if path is None:
                    result[name] = {
                        "path": None,
                        "content": "",
                        "next_offset": offsets[name],
                        "truncated": False,
                        "empty": False,
                    }
                    continue
                if name == "stderr" and path == loc.stdout and "stdout" in wanted:
                    result[name] = {
                        "path": path,
                        "content": "",
                        "next_offset": offsets[name],
                        "truncated": False,
                        "empty": False,
                        "same_as_stdout": True,
                    }
                    continue
                read = read_log(
                    path,
                    run,
                    offset=offsets[name],
                    max_bytes=max_bytes,
                    tail_lines=tail,
                    local=rt.transport_type == "local",
                    owned=loc.searched,
                )
                result[name] = {
                    "path": path,
                    "content": read.content,
                    "next_offset": read.next_offset,
                    "truncated": read.truncated,
                    "empty": read.size == 0,
                }
                if read.reset:
                    # Rewritten (e.g. requeued): the new log was read instead.
                    result[name]["restarted"] = True
            return ok(**result)
    except Exception as e:
        return error_from_exception(e)
