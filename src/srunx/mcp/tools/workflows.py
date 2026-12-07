"""MCP tools for workflow YAML lifecycle: create / validate / run / list / get.

Workflow-specific guards (``_enforce_shell_script_roots`` /
``_resolve_ssh_context``) live here rather than in
:mod:`srunx.mcp.helpers` because they are only consumed by ``run_workflow``
and reference workflow-layer types.
"""

from __future__ import annotations

import contextlib
import contextvars
import functools
import threading
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from srunx.common.logging import get_logger
from srunx.mcp.app import blocking_tool, mcp
from srunx.mcp.helpers import (
    err,
    error_from_exception,
    mount_busy,
    ok,
    reject_python_in_workflow,
    reject_python_prefix,
)
from srunx.runtime.workflow.background import BackgroundRun
from srunx.runtime.workflow.control import RunControl, RunKind
from srunx.runtime.workflow.prep import (
    PreparedWorkflow,
    load_yaml_sweep,
    prepare_workflow,
)

if TYPE_CHECKING:
    from srunx.runtime.rendering import SubmissionRenderContext

logger = get_logger(__name__)

_DEFAULT_MAX_PARALLEL = 4


def _sweep_params(
    yaml_path: str, sweep: dict[str, Any] | None
) -> tuple[dict[str, list[Any]] | None, bool | None, int | None]:
    """Split the tool's ``sweep`` into ``prepare_workflow`` arguments.

    ``max_parallel`` falls back to 4 only when neither the tool nor the YAML
    gives one (the YAML value stays authoritative otherwise).
    """
    if sweep is None:
        return None, None, None
    if not isinstance(sweep, dict):
        raise ValueError("sweep must be a mapping")
    matrix = sweep.get("matrix") or {}
    if not isinstance(matrix, dict):
        raise ValueError("sweep.matrix must be a mapping")
    fail_fast = sweep.get("fail_fast")
    max_parallel = sweep.get("max_parallel")
    try:
        if max_parallel is not None:
            max_parallel = int(max_parallel)
        elif load_yaml_sweep(Path(yaml_path))[1] is None:
            max_parallel = _DEFAULT_MAX_PARALLEL
    except (TypeError, ValueError) as exc:
        raise ValueError(f"invalid sweep spec: {exc}") from exc
    return (
        {
            k: list(v) if isinstance(v, (list, tuple)) else [v]
            for k, v in matrix.items()
        },
        None if fail_fast is None else bool(fail_fast),
        max_parallel,
    )


@contextlib.contextmanager
def _config_scope(project: str | None, cluster: str | None) -> Iterator[None]:
    """Load workflows under exactly the given project and cluster.

    The server's cwd project, ``$SRUNX_CLUSTER`` and ``default_cluster`` are
    never consulted: without ``cluster`` the effective config has only the
    built-in, system, user and (given) project defaults.
    """
    from srunx.common.config import activate_config, load_settings, project_scope

    with project_scope(project):
        settings = load_settings()
        name = cluster or None
        if name is not None:
            settings.cluster(name)  # unknown cluster: ConfigError
        with activate_config(settings.effective(name)):
            yield


def _guarded_prepare(
    yaml_path: str, args: dict[str, Any] | None, sweep: dict[str, Any] | None
) -> PreparedWorkflow:
    """``python:`` guard, then merge YAML + tool sweep, then guard every cell.

    Runs before any ``WorkflowRunner.from_yaml`` so nothing is evaluated for a
    rejected request, on the validate, run and dry-run paths alike.
    """
    reject_python_in_workflow(yaml_path, args, sweep)
    axes, fail_fast, max_parallel = _sweep_params(yaml_path, sweep)
    prepared = prepare_workflow(
        Path(yaml_path),
        args_override=args,
        sweep_axes=axes,
        fail_fast=fail_fast,
        max_parallel=max_parallel,
    )
    reject_python_prefix(prepared.cell_args, source="sweep cell args")
    return prepared


@blocking_tool()
def create_workflow(
    name: str,
    jobs: list[dict[str, Any]],
    output_path: str,
    args: dict[str, Any] | None = None,
    default_project: str | None = None,
) -> dict[str, Any]:
    """Create a SLURM workflow YAML file.

    Generates a YAML workflow definition that can be executed with run_workflow.
    Each job in the workflow can depend on other jobs, forming a DAG.

    Args:
        name: Workflow name for identification
        jobs: List of job definitions. Each job dict should contain:
            - name (required): Job identifier
            - command (required for regular jobs): Command as string or list of strings
            - script_path (required for shell jobs): Path to shell script
            - depends_on: List of job names this job depends on (e.g. ["preprocess"])
              Supports dependency types: "afterok:job_a", "after:job_a", "afterany:job_a"
            - retry: Number of retry attempts on failure (default 0)
            - retry_delay: Seconds between retries (default 60)
            - resources: Dict with nodes, gpus_per_node, ntasks_per_node,
              cpus_per_task, memory_per_node, time_limit, partition, nodelist
            - environment: Dict with conda, venv, env_vars, container
            - log_dir: Log directory path
            - work_dir: Working directory path
        output_path: File path to write the YAML workflow (e.g. "workflow.yaml")
        args: Optional template variables for Jinja2 templating in job definitions
        default_project: Default SSH project/mount name for file syncing
    """
    try:
        from srunx.domain import Workflow
        from srunx.runtime.workflow.runner import WorkflowRunner

        # Reject python: args for security (arbitrary code execution).
        if args:
            try:
                reject_python_prefix(args, source="args")
            except ValueError as exc:
                return error_from_exception(exc)

        # Validate the workflow structure before writing.
        # Skip job parsing validation when args are present (Jinja templates
        # in job fields would fail parse before rendering).
        if not args:
            parsed_jobs = []
            for job_data in jobs:
                parsed_jobs.append(WorkflowRunner.parse_job(job_data))
            workflow = Workflow(name=name, jobs=parsed_jobs)
            workflow.validate()
        else:
            # Basic structural validation only
            for job_data in jobs:
                if "name" not in job_data:
                    return err(
                        "Each job must have a 'name' field",
                        code="usage_error",
                        param="jobs",
                    )
                if "command" not in job_data and "script_path" not in job_data:
                    return err(
                        f"Job '{job_data.get('name', '?')}' must have "
                        "'command' or 'script_path'",
                        code="usage_error",
                        param="jobs",
                    )

        # Build the YAML structure
        workflow_dict: dict[str, Any] = {"name": name}
        if args:
            workflow_dict["args"] = args
        if default_project:
            workflow_dict["default_project"] = default_project
        workflow_dict["jobs"] = jobs

        output_file = Path(output_path)
        output_file.parent.mkdir(parents=True, exist_ok=True)
        with open(output_file, "w") as f:
            yaml.dump(workflow_dict, f, default_flow_style=False, sort_keys=False)

        return ok(
            path=str(output_file.resolve()),
            name=name,
            job_count=len(jobs),
            job_names=[j["name"] for j in jobs],
            message=f"Workflow '{name}' created at {output_path}",
        )
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def validate_workflow(
    yaml_path: str,
    args: dict[str, Any] | None = None,
    sweep: dict[str, Any] | None = None,
    project: str | None = None,
    cluster: str | None = None,
) -> dict[str, Any]:
    """Validate a workflow YAML file for correctness.

    Checks for valid YAML syntax, correct job structure, dependency resolution,
    and circular dependency detection. With a sweep (in the YAML, in ``sweep``,
    or both, merged like ``run_workflow``) every cell is loaded and validated,
    not just the first. ``python:`` values are rejected.

    Configuration comes only from ``project`` and ``cluster`` when given; the
    server's working directory, ``$SRUNX_CLUSTER`` and ``default_cluster`` are
    never used.

    Args:
        yaml_path: Path to the YAML workflow file to validate
        args: Optional mapping merged over the YAML ``args``
        sweep: Optional sweep spec (``matrix`` / ``fail_fast`` / ``max_parallel``)
        project: Project root whose defaults apply
        cluster: Cluster whose defaults apply
    """
    try:
        from srunx.runtime.workflow.prep import validate_all_sweep_cells
        from srunx.runtime.workflow.runner import WorkflowRunner

        with _config_scope(project, cluster):
            prepared = _guarded_prepare(yaml_path, args, sweep)
            if prepared.sweep_spec is not None:
                validate_all_sweep_cells(prepared)
                cell_args: dict[str, Any] | None = prepared.cell_args[0]
            else:
                cell_args = args or None
            runner = WorkflowRunner.from_yaml(yaml_path, args_override=cell_args)
            runner.workflow.validate()

        jobs_info = [_job_info(job) for job in runner.workflow.jobs]
        return ok(
            name=runner.workflow.name,
            valid=True,
            job_count=len(runner.workflow.jobs),
            jobs=jobs_info,
            cell_count=len(prepared.cell_args),
        )
    except Exception as e:
        return error_from_exception(e)


def _enforce_shell_script_roots(workflow: Any, profile: Any) -> None:
    """Guard ShellJob script paths for the MCP transport.

    Mirrors the Web router's ``_enforce_shell_script_roots`` semantics:
    every ShellJob's ``script_path`` must sit under one of the profile's
    mount ``local`` roots. Raises :class:`ValueError` (caller converts to
    :func:`err`) instead of ``HTTPException`` because MCP has no HTTP
    layer.
    """
    from srunx.runtime.security import find_shell_script_violation

    allowed_roots = [Path(m.local).resolve() for m in (profile.mounts or [])]
    violation = find_shell_script_violation(workflow, allowed_roots)
    if violation is not None:
        raise ValueError(
            f"Script path '{violation.script_path}' is outside allowed directories"
        )


def _resolve_ssh_context(
    profile_name: str,
    mount: str | None,
) -> tuple[SubmissionRenderContext | None, Any]:
    """Resolve ``(submission_context, profile)`` for an SSH run.

    The cluster is the caller's explicit ``cluster`` (MCP never reads
    ambient selection state); mounts come from the caller's ``project``. The
    context is pinned to the selected mount's ``remote`` as the default work
    dir, or ``None`` when no mount was selected (SSH execution without path
    translation). No connection is made, so dry runs can use it.

    Raises :class:`ValueError` on an unknown profile or mount name.
    """
    from srunx.runtime.rendering import SubmissionRenderContext
    from srunx.ssh.core.config import ConfigManager

    profile = ConfigManager().get_profile(profile_name)
    if profile is None:
        raise ValueError(f"SSH cluster '{profile_name}' not found")

    if mount is None:
        return None, profile
    mount_found = next((m for m in (profile.mounts or []) if m.name == mount), None)
    if mount_found is None:
        raise ValueError(
            f"Mount '{mount}' not found for the project on '{profile_name}'"
        )
    # NOTE: default_work_dir is the mount's remote root here, unlike the
    # transport registry's _resolve_submission_context (which leaves it None).
    # Workflow jobs without an explicit work_dir should land in the mount
    # root; ad-hoc submit_job instead requires work_dir for SSH. Don't
    # "unify" the two builders without preserving this default.
    context = SubmissionRenderContext(
        mount_name=mount,
        mounts=tuple(profile.mounts),
        default_work_dir=mount_found.remote,
    )
    return context, profile


_MAX_WAIT_SECONDS = 300.0
_WAIT_POLL_SECONDS = 0.1


@mcp.tool()
async def run_workflow(
    yaml_path: str,
    from_job: str | None = None,
    to_job: str | None = None,
    single_job: str | None = None,
    dry_run: bool = False,
    args: dict[str, Any] | None = None,
    sweep: dict[str, Any] | None = None,
    cluster: str | None = None,
    project: str | None = None,
    mount: str | None = None,
    sync: bool | None = None,
    approve_new_target: bool = False,
    endpoint: str | None = None,
    preset: str = "terminal",
    wait_seconds: float = 0,
) -> dict[str, Any]:
    """Start a SLURM workflow from a YAML file and return its run id at once.

    Behaves like ``srunx flow run``, but in the background: validation, the
    ``python:`` guards, approval, mount locking and rsync happen inside this
    call and their errors are returned here. The run itself continues in the
    server after the call returns ``run_id`` (or ``sweep_run_id``); follow it
    with ``get_workflow_run`` and stop it with ``cancel_workflow_run``.

    Jobs are executed in dependency order - independent jobs run in
    parallel, dependent jobs wait for their prerequisites. Over SSH every
    project mount the workflow touches is synced once and locked until the
    run ends, and ShellJobs under a mount run in place. While a run holds a
    mount, ``submit_job`` / ``sync_files`` / another ``run_workflow`` on that
    mount fail at once with ``error_code="mount_busy"``.

    Args:
        yaml_path: Path to the YAML workflow file
        from_job: Start execution from this job (skip earlier jobs)
        to_job: Stop execution at this job (skip later jobs)
        single_job: Execute only this specific job, ignoring dependencies
        dry_run: If true, show what would be executed without actually running
            (no transport, no lock, no database row, no background run)
        args: Optional mapping merged over the YAML ``args`` section before
            Jinja rendering. ``python:`` prefix values are rejected.
        sweep: Optional sweep spec: ``{"matrix": {...}, "fail_fast": bool,
            "max_parallel": int}``, merged with the YAML ``sweep:`` block (same
            rules as ``srunx flow run --sweep``). When a sweep results, the
            response carries ``sweep_run_id`` instead of ``run_id``.
        cluster: Cluster name (required; see ``list_clusters``). Its
            configured defaults fill job fields the YAML leaves unset.
        project: Project root (directory holding ``.srunx/config.toml``);
            supplies project defaults and the mounts ``mount`` refers to.
        mount: Optional project mount name, enabling mount-aware path
            translation for ``work_dir`` / ``log_dir``. Requires an SSH
            cluster and ``project``.
        sync: SSH only. Rsync touched mounts before running (default: the
            ``[sync] auto`` setting). ``false`` skips the transfer but still
            takes the per-mount locks.
        approve_new_target: SSH only. Approve the first sync to a new remote
            path. Without it an unapproved target returns
            ``error_code="needs_approval"`` and nothing is transferred.
        endpoint: Notification endpoint name (see ``list_endpoints``). A plain
            run opens a workflow-run watch with a subscription; a sweep gets
            one sweep-level watch. Messages are sent by the web server's
            ``DeliveryPoller``. An unknown or disabled endpoint fails before
            anything is submitted.
        preset: ``terminal`` (default), ``running_and_terminal`` or ``all``.
        wait_seconds: Wait up to this many seconds (max 300) for the run to
            finish. A run that finished in time returns its final result
            (``finished: true``); otherwise the ids come back with
            ``finished: false``. 0 (default) returns at once.

    Returns ``kind`` (``workflow`` / ``sweep``), ``run_id`` or
    ``sweep_run_id``, ``status``, ``finished``, ``held_mounts`` and, once
    finished, ``results`` / ``all_completed`` (plain run) or the cell counters
    (sweep).
    """
    import anyio
    import anyio.to_thread

    if not 0 <= wait_seconds <= _MAX_WAIT_SECONDS:
        return err(
            f"wait_seconds must be between 0 and {_MAX_WAIT_SECONDS:g}",
            code="usage_error",
            param="wait_seconds",
        )
    started = await anyio.to_thread.run_sync(
        functools.partial(
            _start_run_workflow,
            yaml_path=yaml_path,
            from_job=from_job,
            to_job=to_job,
            single_job=single_job,
            dry_run=dry_run,
            args=args,
            sweep=sweep,
            cluster=cluster,
            project=project,
            mount=mount,
            sync=sync,
            approve_new_target=approve_new_target,
            endpoint=endpoint,
            preset=preset,
        )
    )
    if isinstance(started, dict):
        return started
    if wait_seconds > 0:
        deadline = anyio.current_time() + wait_seconds
        while not started.done.is_set():
            remaining = deadline - anyio.current_time()
            if remaining <= 0:
                break
            await anyio.sleep(min(_WAIT_POLL_SECONDS, remaining))
    return await anyio.to_thread.run_sync(run_response, started)


def _workflow_error(exc: BaseException) -> dict[str, Any]:
    from srunx.mcp.tools.notifications import _ATTACH_ERROR_CODES

    for exc_type, code in _ATTACH_ERROR_CODES:
        if isinstance(exc, exc_type):
            return err(str(exc), code=code)
    return error_from_exception(exc)


def _resolve_endpoint(endpoint: str, preset: str) -> int:
    """Endpoint id for *endpoint* (by name), validating *preset* too.

    Raises a typed :class:`AttachWatchError` for an unknown or disabled
    endpoint or an invalid / unsupported preset. Never consults
    ``default_endpoint_name``.
    """
    from srunx.mcp.tools.notifications import ENDPOINT_KIND
    from srunx.observability.notifications import attach as attach_mod
    from srunx.observability.storage.connection import initialized_connection
    from srunx.observability.storage.repositories.endpoints import EndpointRepository

    if preset not in attach_mod.VALID_PRESETS:
        raise attach_mod.InvalidPresetError(
            f"Invalid preset {preset!r}. Allowed: {attach_mod.VALID_PRESETS}"
        )
    if preset not in attach_mod.ACCEPTED_PRESETS:
        raise attach_mod.UnsupportedPresetError(
            f"Preset {preset!r} is not implemented yet. "
            f"Accepted: {attach_mod.ACCEPTED_PRESETS}"
        )
    with initialized_connection() as conn:
        row = EndpointRepository(conn).get_by_name(ENDPOINT_KIND, endpoint)
    if row is None or row.id is None:
        raise attach_mod.EndpointNotFoundError(f"Endpoint {endpoint!r} not found.")
    if row.disabled_at is not None:
        raise attach_mod.EndpointDisabledError(f"Endpoint {endpoint!r} is disabled.")
    return row.id


def _create_run_row(
    workflow_name: str,
    yaml_path: str,
    args: dict[str, Any] | None,
    endpoint_id: int | None,
    preset: str,
) -> int:
    """Create the ``workflow_runs`` row (``triggered_by='mcp'``), with its watch.

    One transaction, so a failure leaves nothing behind. Created here, not by
    the runner, because the call returns the id before the run starts.
    """
    from srunx.observability.storage.connection import (
        initialized_connection,
        transaction,
    )
    from srunx.observability.storage.repositories.subscriptions import (
        SubscriptionRepository,
    )
    from srunx.observability.storage.repositories.watches import WatchRepository
    from srunx.observability.storage.repositories.workflow_runs import (
        WorkflowRunRepository,
    )

    with initialized_connection() as conn, transaction(conn, "IMMEDIATE"):
        run_id = WorkflowRunRepository(conn).create(
            workflow_name=workflow_name,
            yaml_path=yaml_path,
            args=args,
            triggered_by="mcp",
        )
        if endpoint_id is not None:
            watch_id = WatchRepository(conn).create(
                kind="workflow_run", target_ref=f"workflow_run:{run_id}"
            )
            SubscriptionRepository(conn).create(
                watch_id=watch_id, endpoint_id=endpoint_id, preset=preset
            )
    return run_id


def _record_target(
    kind: RunKind, run_id: int, *, cluster: str, scheduler_key: str, project: str | None
) -> None:
    """Remember the run's cluster so a cancel can verify it."""
    if kind == "sweep":
        from srunx.runtime.sweep.context import record_sweep_context

        record_sweep_context(run_id, scheduler_key=scheduler_key)
        return
    from srunx.runtime.workflow.run_context import RunTarget, record_run_target

    record_run_target(
        run_id,
        RunTarget(cluster=cluster, scheduler_key=scheduler_key, project_root=project),
    )


def _job_info(job: Any) -> dict[str, Any]:
    info: dict[str, Any] = {"name": job.name, "depends_on": job.depends_on}
    if hasattr(job, "command"):
        cmd = job.command
        info["command"] = cmd if isinstance(cmd, str) else " ".join(cmd or [])
    if hasattr(job, "script_path"):
        info["script_path"] = job.script_path
    return info


def _require_workflow_sync_approval(
    rt: Any, mounts: list[Any], *, sync_required: bool, approve_new_target: bool
) -> None:
    """Refuse a first sync to an unapproved mount target before anything moves.

    ``mount_sync_session`` would otherwise ask interactively when stdin is a
    terminal; checking first keeps that branch unreachable from MCP.
    """
    from srunx.sync import approval
    from srunx.sync.errors import SyncNotApprovedError

    if not sync_required or approve_new_target:
        return
    for mount in mounts:
        if not mount.sync:  # shared storage: translated, never rsynced
            continue
        if not approval.is_approved(rt.profile_name, mount.remote):
            raise SyncNotApprovedError(
                f"First sync to {rt.profile_name}:{mount.remote} needs approval. "
                "Ask the user, then call again with approve_new_target=True.",
                cluster=rt.profile_name,
                local=mount.local,
                remote=mount.remote,
            )


def _close_transport(rt: Any, close: Any) -> None:
    """Close the pool, then disconnect the singleton adapter (best effort)."""
    close()
    disconnect = getattr(rt.job_ops, "disconnect", None)
    if callable(disconnect):
        try:
            disconnect()
        except Exception as exc:  # noqa: BLE001 — cleanup only
            logger.debug("MCP SSH adapter disconnect failed (non-fatal): {}", exc)


@dataclass
class _Launch:
    """Everything the background worker needs, built by the tool call."""

    kind: RunKind
    run_id: int
    control: RunControl
    held_mounts: tuple[tuple[str, str], ...]
    target: Callable[[RunControl], dict[str, Any]]


@dataclass
class _StartState:
    """Resources and rows created so far by one ``run_workflow`` call."""

    stack: contextlib.ExitStack = field(default_factory=contextlib.ExitStack)
    created: tuple[RunKind, int] | None = None


def _start_run_workflow(
    *,
    yaml_path: str,
    from_job: str | None,
    to_job: str | None,
    single_job: str | None,
    dry_run: bool,
    args: dict[str, Any] | None,
    sweep: dict[str, Any] | None,
    cluster: str | None,
    project: str | None,
    mount: str | None,
    sync: bool | None,
    approve_new_target: bool,
    endpoint: str | None,
    preset: str,
) -> dict[str, Any] | BackgroundRun:
    """The synchronous part of ``run_workflow``; runs in a worker thread.

    ``project_scope`` and ``activate_config`` are entered and exited here, in
    this thread's context. Only transferable resources (transport close,
    mount locks + their registry claims, the run lock) go to the background
    worker, which activates the project and config itself. Returns a
    response dict (dry run or error) or the started :class:`BackgroundRun`.
    """
    from srunx.common.config import activate_config, load_settings, project_scope
    from srunx.mcp.transport import MCP_POLICY
    from srunx.runtime.workflow.background import (
        REGISTRY,
        finalize_cancelled,
        finalize_failed,
    )
    from srunx.transport.registry import resolve_cluster_name

    state = _StartState()
    try:
        with project_scope(project):
            cluster_name, transport_kind = resolve_cluster_name(
                cluster=cluster, policy=MCP_POLICY
            )
            effective = load_settings().effective(cluster_name)
            with activate_config(effective):
                launch = _prepare_launch(
                    state,
                    yaml_path=yaml_path,
                    from_job=from_job,
                    to_job=to_job,
                    single_job=single_job,
                    dry_run=dry_run,
                    args=args,
                    sweep=sweep,
                    cluster_name=cluster_name,
                    profile_name=cluster_name if transport_kind == "ssh" else None,
                    project=project,
                    mount=mount,
                    sync=sync,
                    approve_new_target=approve_new_target,
                    endpoint=endpoint,
                    preset=preset,
                )
        # Both scopes are closed again; nothing scoped crosses to the worker.
        if isinstance(launch, dict):
            state.stack.close()
            return launch

        def target(control: RunControl) -> dict[str, Any]:
            with project_scope(project), activate_config(effective):
                return launch.target(control)

        kind, run_id = launch.kind, launch.run_id
        # Moved to a fresh stack, but ``stack`` still names it so the error
        # path below can close it (a second close is a no-op).
        state.stack = state.stack.pop_all()
        return REGISTRY.start(
            kind=kind,
            run_id=run_id,
            cluster=cluster_name,
            held_mounts=launch.held_mounts,
            control=launch.control,
            resources=state.stack,
            target=target,
            on_failure=lambda exc: finalize_failed(kind, run_id, str(exc) or repr(exc)),
            on_cancelled=lambda: finalize_cancelled(kind, run_id),
            context=contextvars.copy_context(),
        )
    except Exception as exc:
        # Rows that already exist must not stay non-terminal: finalize them
        # while the run lock is still held, then release everything.
        if state.created is not None:
            try:
                finalize_failed(*state.created, str(exc) or repr(exc))
            except Exception as fin_exc:  # noqa: BLE001 — report the original error
                logger.warning("could not finalize failed run: {!r}", fin_exc)
        state.stack.close()
        return _workflow_error(exc)


def _prepare_launch(
    state: _StartState,
    *,
    yaml_path: str,
    from_job: str | None,
    to_job: str | None,
    single_job: str | None,
    dry_run: bool,
    args: dict[str, Any] | None,
    sweep: dict[str, Any] | None,
    cluster_name: str,
    profile_name: str | None,
    project: str | None,
    mount: str | None,
    sync: bool | None,
    approve_new_target: bool,
    endpoint: str | None,
    preset: str,
) -> dict[str, Any] | _Launch:
    """Validate, lock, sync and create the rows; return what the worker runs.

    Every resource taken goes on ``state.stack``; rows, once created, are
    recorded in ``state.created`` so the caller can finalize them on error.
    """
    import dataclasses

    from srunx.mcp.transport import MCP_POLICY
    from srunx.runtime.workflow.background import REGISTRY, MountOwner
    from srunx.runtime.workflow.mounts import (
        hold_workflow_mounts,
        in_place_context,
        resolve_sync_flag,
        sweep_locked_mounts,
        touched_mounts,
    )
    from srunx.runtime.workflow.run_lock import acquire_run_lock, run_creation_lock
    from srunx.runtime.workflow.runner import WorkflowRunner
    from srunx.transport import open_transport

    prepared = _guarded_prepare(yaml_path, args, sweep)
    sweep_spec = prepared.sweep_spec

    # ``mount`` selects the path-translation root and is only meaningful on an
    # SSH cluster.
    if mount is not None and profile_name is None:
        return err(
            "mount requires an SSH cluster (there is no mount translation "
            "for local runs)",
            code="usage_error",
        )

    submission_context: SubmissionRenderContext | None = None
    profile = None
    if profile_name is not None:
        submission_context, profile = _resolve_ssh_context(profile_name, mount)

    yaml_file = Path(yaml_path)

    if dry_run and sweep_spec is not None:
        # Preview only, like ``srunx flow run --dry-run`` for a sweep.
        return ok(
            dry_run=True,
            workflow=prepared.workflow_data.get("name"),
            cell_count=len(prepared.cell_args),
            cells=prepared.cell_args,
            matrix=sweep_spec.matrix,
            max_parallel=sweep_spec.max_parallel,
            fail_fast=sweep_spec.fail_fast,
        )

    # Script-root guard (SSH only), before any connection exists. The loaded
    # workflow also tells which mounts the plain run touches.
    guard_workflow = None
    if profile is not None:
        guard_runner = WorkflowRunner.from_yaml(
            yaml_file, single_job=single_job, args_override=args or None
        )
        _enforce_shell_script_roots(guard_runner.workflow, profile)
        guard_workflow = guard_runner.workflow

    if dry_run:
        runner = WorkflowRunner.from_yaml(
            yaml_file,
            single_job=single_job,
            args_override=args or None,
            submission_context=submission_context,
        )
        jobs_info = [
            _job_info(j)
            for j in runner._get_jobs_to_execute(from_job, to_job, single_job)
        ]
        return ok(
            dry_run=True,
            workflow=runner.workflow.name,
            jobs_to_execute=jobs_info,
            count=len(jobs_info),
        )

    # Resolved before anything is submitted: a bad endpoint must not leave a
    # half-started run behind.
    endpoint_id = _resolve_endpoint(endpoint, preset) if endpoint else None
    scheduler_key = f"ssh:{cluster_name}" if profile_name is not None else "local"
    stack = state.stack

    rt: Any = None
    if profile is not None:
        from srunx.runtime.workflow.runner import executor_pool_size

        # Every job a cell monitors holds a pooled client until it ends.
        pool_size = executor_pool_size(
            len(prepared.workflow_data.get("jobs") or []),
            parallel_runs=sweep_spec.max_parallel if sweep_spec else 1,
        )
        rt, close = open_transport(
            cluster=cluster_name,
            banner=False,
            submission_source="mcp",
            policy=MCP_POLICY,
            pool_size=pool_size,
        )
        stack.callback(_close_transport, rt, close)
        # With an explicit ``mount`` workflow jobs default to the mount root:
        # swap in the context built for it (the transport's own leaves
        # default_work_dir unset). Without one, keep the transport's context:
        # it carries the project's mounts, which in-place runs need.
        if submission_context is not None:
            rt = dataclasses.replace(
                rt,
                handle=dataclasses.replace(
                    rt.handle, submission_context=submission_context
                ),
            )
        submission_context = rt.submission_context

    locked_names: tuple[str, ...] = ()
    # Registered as each mount lock is taken (before its rsync) and removed
    # just before that lock is released, so other tool calls on the mount
    # fail fast with ``mount_busy``; kind / run_id are filled in once the
    # rows exist.
    owner = MountOwner(tool="run_workflow")
    if rt is not None:
        if sweep_spec is not None:
            mounts_for_hold = sweep_locked_mounts(rt, prepared.cell_args, yaml_file)
        else:
            mounts_for_hold = touched_mounts(rt, guard_workflow)
        for held_mount in mounts_for_hold:
            busy = mount_busy(cluster_name, held_mount.name)
            if busy is not None:
                return busy
        sync_flag = resolve_sync_flag(sync)
        _require_workflow_sync_approval(
            rt,
            mounts_for_hold,
            sync_required=sync_flag,
            approve_new_target=approve_new_target,
        )
        locked_names = stack.enter_context(
            hold_workflow_mounts(
                rt=rt,
                workflow_for_mounts=guard_workflow,
                sync_required=sync_flag,
                explicit_mounts=mounts_for_hold if sweep_spec is not None else None,
                assume_yes=approve_new_target,
                on_locked=lambda name: REGISTRY.claim_mount(
                    cluster_name, name, owner=owner
                ),
            )
        )
    held = tuple((cluster_name, name) for name in locked_names)
    # An empty lock set keeps ``allow_in_place`` off (nothing to run in place,
    # or the profile is unknown and no lock was taken).
    if rt is not None and locked_names:
        submission_context = (
            in_place_context(rt, locked_mount_names=locked_names) or submission_context
        )
    executor_factory = rt.executor_factory if rt is not None else None
    workflow_name = str(prepared.workflow_data.get("name") or "unnamed")

    if sweep_spec is not None:
        from srunx.runtime.sweep.orchestrator import SweepOrchestrator

        cancel_event = threading.Event()
        orchestrator = SweepOrchestrator(
            workflow_yaml_path=prepared.yaml_file,
            workflow_data=prepared.workflow_data,
            args_override=args or None,
            sweep_spec=sweep_spec,
            submission_source="mcp",
            endpoint_id=endpoint_id,
            preset=preset,
            executor_factory=executor_factory,
            submission_context=submission_context,
            cancel_event=cancel_event,
        )
        # Ownership before visibility: the run lock is held before anyone
        # following the creation-lock protocol can see the rows.
        with run_creation_lock():
            sweep_run_id = orchestrator.materialize()
            state.created = ("sweep", sweep_run_id)
            stack.callback(acquire_run_lock("sweep", sweep_run_id).release)
        owner.kind, owner.run_id = "sweep", sweep_run_id
        _record_target(
            "sweep",
            sweep_run_id,
            cluster=cluster_name,
            scheduler_key=scheduler_key,
            project=project,
        )

        def sweep_target(control: RunControl) -> dict[str, Any]:
            import anyio

            sweep_run = anyio.run(orchestrator.arun_from_materialized, sweep_run_id)
            return {
                "status": sweep_run.status,
                "cell_count": sweep_run.cell_count,
                "cells_completed": sweep_run.cells_completed,
                "cells_failed": sweep_run.cells_failed,
                "cells_cancelled": sweep_run.cells_cancelled,
            }

        return _Launch(
            kind="sweep",
            run_id=sweep_run_id,
            control=RunControl(
                kind="sweep", run_id=sweep_run_id, cancel_event=cancel_event
            ),
            held_mounts=held,
            target=sweep_target,
        )

    runner = WorkflowRunner.from_yaml(
        yaml_file,
        single_job=single_job,
        args_override=args or None,
        executor_factory=executor_factory,
        submission_context=submission_context,
    )
    # Bad from/to/single job names are reported by this call, not the worker.
    runner._get_jobs_to_execute(from_job, to_job, single_job)
    run_args = {**(prepared.workflow_data.get("args") or {}), **(args or {})}
    with run_creation_lock():
        run_id = _create_run_row(
            workflow_name, str(yaml_file), run_args or None, endpoint_id, preset
        )
        state.created = ("workflow", run_id)
        stack.callback(acquire_run_lock("workflow", run_id).release)
    owner.kind, owner.run_id = "workflow", run_id
    _record_target(
        "workflow",
        run_id,
        cluster=cluster_name,
        scheduler_key=scheduler_key,
        project=project,
    )

    def plain_target(control: RunControl) -> dict[str, Any]:
        results = runner.run(
            from_job=from_job,
            to_job=to_job,
            single_job=single_job,
            workflow_run_id=run_id,
            triggered_by="mcp",
            control=control,
        )
        completed = {
            name: {"job_id": job.job_id, "status": job._status.value}
            for name, job in results.items()
        }
        return {
            "workflow": runner.workflow.name,
            "results": completed,
            "all_completed": all(
                v["status"] == "COMPLETED" for v in completed.values()
            ),
        }

    return _Launch(
        kind="workflow",
        run_id=run_id,
        control=RunControl(kind="workflow", run_id=run_id),
        held_mounts=held,
        target=plain_target,
    )


def _run_row(kind: RunKind, run_id: int) -> dict[str, Any] | None:
    from srunx.observability.storage.connection import initialized_connection

    if kind == "sweep":
        sql = "SELECT name AS workflow, status FROM sweep_runs WHERE id = ?"
    else:
        sql = "SELECT workflow_name AS workflow, status FROM workflow_runs WHERE id = ?"
    with initialized_connection() as conn:
        row = conn.execute(sql, (run_id,)).fetchone()
    return None if row is None else dict(row)


def run_response(run: BackgroundRun) -> dict[str, Any]:
    """The ``run_workflow`` answer for a started run, finished or not."""
    row = _run_row(run.kind, run.run_id) or {}
    finished = run.done.is_set()
    base: dict[str, Any] = {
        "kind": run.kind,
        "sweep_run_id" if run.kind == "sweep" else "run_id": run.run_id,
        "workflow": row.get("workflow"),
        "status": row.get("status"),
        "cluster": run.cluster,
        "finished": finished,
        "held_mounts": [name for _, name in run.held_mounts],
    }
    if finished and run.exception is not None:
        return {**_workflow_error(run.exception), **base}
    if finished and run.result is not None:
        return ok(**{**base, **run.result, "status": row.get("status")})
    return ok(**base)


@blocking_tool()
def list_workflows(
    directory: str | None = None, project: str | None = None
) -> dict[str, Any]:
    """List workflow YAML files in a directory and a project.

    Scans for YAML files that contain a valid srunx workflow structure
    (must have a 'jobs' key). Hidden directories are skipped, except that
    ``<project>/.srunx/workflows`` is always included when ``project`` is given.

    Args:
        directory: Directory to search (default: the project root when
            ``project`` is given, otherwise the current directory)
        project: Project root (directory holding ``.srunx/config.toml``)
    """
    try:
        from srunx.common import paths

        roots: list[Path] = []
        project_workflows: Path | None = None
        if project:
            project_root = Path(project).expanduser().resolve()
            project_workflows = paths.project_workflows_dir(project_root)
            roots.append(Path(directory).resolve() if directory else project_root)
        else:
            roots.append(Path(directory or ".").resolve())

        workflows: list[dict[str, Any]] = []
        seen: set[Path] = set()

        def scan(search_dir: Path, *, hidden_ok: bool) -> None:
            files = list(search_dir.glob("**/*.yaml")) + list(
                search_dir.glob("**/*.yml")
            )
            for yf in sorted(files):
                parts = yf.relative_to(search_dir).parts
                if not hidden_ok and any(
                    p.startswith(".") or p in ("node_modules", ".venv", "__pycache__")
                    for p in parts
                ):
                    continue
                if yf in seen:
                    continue
                try:
                    with open(yf) as f:
                        data = yaml.safe_load(f)
                    if isinstance(data, dict) and "jobs" in data:
                        seen.add(yf)
                        workflows.append(
                            {
                                "path": str(yf),
                                "name": data.get("name", "unnamed"),
                                "job_count": len(data["jobs"]),
                                "job_names": [j.get("name", "?") for j in data["jobs"]],
                            }
                        )
                except Exception:
                    continue

        for root in roots:
            scan(root, hidden_ok=False)
        if project_workflows is not None:
            scan(project_workflows, hidden_ok=False)

        return ok(workflows=workflows, count=len(workflows))
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def get_workflow(
    yaml_path: str, project: str | None = None, cluster: str | None = None
) -> dict[str, Any]:
    """Read and parse a workflow YAML file, returning its full structure.

    Configuration comes only from ``project`` and ``cluster`` when given; the
    server's working directory, ``$SRUNX_CLUSTER`` and ``default_cluster`` are
    never used.

    Args:
        yaml_path: Path to the YAML workflow file
        project: Project root whose defaults apply
        cluster: Cluster whose defaults apply
    """
    try:
        path = Path(yaml_path)
        if not path.exists():
            return err(
                f"File not found: {yaml_path}", code="not_found", param="yaml_path"
            )

        with open(path) as f:
            data = yaml.safe_load(f)

        if not isinstance(data, dict) or "jobs" not in data:
            return err(
                "File is not a valid srunx workflow (missing 'jobs' key)",
                code="usage_error",
                param="yaml_path",
            )

        from srunx.runtime.workflow.runner import WorkflowRunner

        reject_python_in_workflow(yaml_path, None, None)
        with _config_scope(project, cluster):
            runner = WorkflowRunner.from_yaml(yaml_path)

        jobs_detail = []
        for job in runner.workflow.jobs:
            info: dict[str, Any] = {
                "name": job.name,
                "depends_on": job.depends_on,
                "retry": job.retry,
                "retry_delay": job.retry_delay,
            }
            from srunx.domain import Job, ShellJob

            if isinstance(job, Job):
                cmd = job.command
                info["command"] = cmd if isinstance(cmd, str) else " ".join(cmd or [])
                info["resources"] = job.resources.model_dump()
                info["environment"] = {
                    "conda": job.environment.conda,
                    "venv": job.environment.venv,
                    "env_vars": job.environment.env_vars,
                }
            elif isinstance(job, ShellJob):
                info["script_path"] = job.script_path
                info["script_vars"] = job.script_vars
            jobs_detail.append(info)

        return ok(
            name=runner.workflow.name,
            args=data.get("args"),
            default_project=data.get("default_project"),
            jobs=jobs_detail,
            raw_yaml=path.read_text(),
        )
    except Exception as e:
        return error_from_exception(e)
