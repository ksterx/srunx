"""MCP tools for SLURM job lifecycle: submit / list / status / cancel / logs.

Every tool takes an explicit ``cluster`` name (see
:mod:`srunx.mcp.transport`); there is no implicit default. All clusters run
through the shared
``resolve_transport`` handle, so local and SSH share one code path
(``rt.job_ops``) instead of forking into hand-rolled ``squeue`` / ``scancel``
shell calls.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from srunx.common.config import apply_unset, load_settings
from srunx.domain import Job
from srunx.mcp.app import blocking_tool
from srunx.mcp.helpers import (
    err,
    error_from_exception,
    job_to_dict,
    ok,
    validate_job_id,
)
from srunx.mcp.transport import mcp_transport
from srunx.runtime.sbatch.errors import SbatchUsageError
from srunx.runtime.sbatch.plan import plan_sbatch
from srunx.runtime.sbatch.request import SbatchPlan, SbatchRequest
from srunx.runtime.sbatch.submit import submit_sbatch
from srunx.sync import approval
from srunx.sync.errors import SyncNotApprovedError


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
            plan = _plan_request(request, rt, cluster=cluster, unset=unset)
            _require_sync_approval(plan, rt, approve_new_target=approve_new_target)
            result = submit_sbatch(plan, rt, assume_yes=approve_new_target)
            return ok(
                job_id=result.job_id,
                name=result.name,
                status=job_to_dict(result.job)["status"],
                route=result.route,
                sbatch_args=list(plan.extra_sbatch_args),
                warnings=[*plan.warnings, *result.warnings],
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
    if plan.transport != "ssh" or plan.snapshot_plan is not None or mount is None:
        return
    effective = plan.sync_config.auto if plan.sync is None else plan.sync
    if not (effective and mount.sync_enabled):
        return
    profile_name = rt.profile_name or plan.cluster_name
    if approval.is_approved(profile_name, mount.remote) or approve_new_target:
        return
    raise SyncNotApprovedError(
        f"First sync to {profile_name}:{mount.remote} needs approval. "
        "Ask the user, then call again with approve_new_target=True.",
        cluster=profile_name,
        local=mount.local,
        remote=mount.remote,
    )


def _validated_env(env_vars: dict[str, str] | None) -> dict[str, str] | None:
    if env_vars is None:
        return None
    for key in env_vars:
        if not key or "=" in key:
            raise ValueError(f"Invalid environment variable name: {key!r}")
    return dict(env_vars)


def _plan_request(
    request: SbatchRequest,
    rt: Any,
    *,
    cluster: str | None,
    unset: list[str] | None,
) -> SbatchPlan:
    """Plan *request* against the effective config of the explicit *cluster*."""
    assert cluster is not None  # mcp_transport rejected a missing cluster
    settings = load_settings(reload=True)
    config = apply_unset(settings.effective(cluster), unset or [])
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
    return plan


@blocking_tool()
def list_jobs(cluster: str | None = None) -> dict[str, Any]:
    """List SLURM jobs in the queue (all users, like ``squeue``).

    Args:
        cluster: Cluster name (required; see ``list_clusters``).
    """
    try:
        with mcp_transport(cluster) as rt:
            queued = rt.job_ops.queue()
            return ok(
                jobs=[job_to_dict(j) for j in queued],
                count=len(queued),
            )
    except Exception as e:
        return err(str(e))


@blocking_tool()
def get_job_status(job_id: str, cluster: str | None = None) -> dict[str, Any]:
    """Get the status of a specific SLURM job.

    Args:
        job_id: SLURM job ID to check
        cluster: Cluster name (required; see ``list_clusters``).
    """
    try:
        job_id = validate_job_id(job_id)
        with mcp_transport(cluster) as rt:
            job = rt.job_ops.status(job_id)
            # job_to_dict already carries job_id; don't double-pass it.
            return ok(**job_to_dict(job))
    except Exception as e:
        return err(str(e))


@blocking_tool()
def cancel_job(job_id: str, cluster: str | None = None) -> dict[str, Any]:
    """Cancel a running or pending SLURM job.

    Args:
        job_id: SLURM job ID to cancel
        cluster: Cluster name (required; see ``list_clusters``).
    """
    try:
        job_id = validate_job_id(job_id)
        with mcp_transport(cluster) as rt:
            rt.job_ops.cancel(job_id)
            return ok(job_id=job_id, message="Job cancelled")
    except Exception as e:
        return err(str(e))


@blocking_tool()
def get_job_logs(
    job_id: str,
    job_name: str | None = None,
    cluster: str | None = None,
) -> dict[str, Any]:
    """Get stdout/stderr logs for a SLURM job.

    Args:
        job_id: SLURM job ID
        job_name: Optional job name to help locate log files
        cluster: Cluster name (required; see ``list_clusters``).
    """
    try:
        job_id = validate_job_id(job_id)
        with mcp_transport(cluster) as rt:
            # Full-text log retrieval is the WorkflowJobExecutor face, which
            # both the local client and the SSH adapter implement. It's not
            # on the JobOperations Protocol that ``job_ops`` is typed as, so
            # cast to the protocol that declares it (both concrete clients
            # satisfy it).
            from srunx.slurm.protocols import WorkflowJobExecutor

            executor = cast(WorkflowJobExecutor, rt.job_ops)
            details = executor.get_job_output_detailed(job_id, job_name)
            return ok(
                job_id=job_id,
                stdout=details.get("output", ""),
                stderr=details.get("error", ""),
                log_files=details.get("found_files", []),
            )
    except Exception as e:
        return err(str(e))
