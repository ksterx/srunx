"""MCP tools: per-commit code snapshots on an SSH cluster.

``snapshot_create`` and ``snapshot_lease`` take an explicit ``project`` (the
repository directory) and never look at the server's cwd. Every tool is
SSH-only: a local cluster has no snapshot store.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from srunx.common import paths
from srunx.mcp.app import blocking_tool
from srunx.mcp.helpers import err, error_from_exception, ok, unavailable
from srunx.mcp.transport import mcp_transport
from srunx.snapshot import (
    SnapshotService,
    SnapshotTarget,
    SnapshotValidationError,
    check_min_job_age,
    decide,
    parse_duration,
    parse_snapshot_path,
    plan_snapshot,
)
from srunx.snapshot.gc import (
    build_inventory_store,
    execute_prune,
    job_report,
    list_as_json,
    slurm_runner,
)
from srunx.snapshot.gc import (
    plan_token as _plan_token,
)
from srunx.snapshot.inventory import Inventory, InventoryStore
from srunx.snapshot.job_states import JobStateReport
from srunx.snapshot.local_git import resolve_snapshot_id
from srunx.snapshot.prune import DEFAULT_OLDER_THAN, PrunePlan, PrunePolicy
from srunx.ssh.core.config import ConfigManager


def _ssh_profile(rt: Any, tool: str) -> tuple[str, Any]:
    """``(profile name, profile)`` of an SSH transport, else a usage error."""
    if rt.transport_type != "ssh" or not getattr(rt, "profile_name", None):
        raise SnapshotValidationError(
            f"{tool} requires an SSH cluster; a local cluster has no snapshot store."
        )
    profile = ConfigManager().get_profile(rt.profile_name)
    if profile is None:
        raise SnapshotValidationError(f"SSH cluster {rt.profile_name!r} not found.")
    return rt.profile_name, profile


def _project_dir(project: str | None) -> Path:
    if not project or not project.strip():
        raise ValueError("project is required: a directory inside the git repository")
    repo_dir = Path(project).expanduser()
    if not repo_dir.is_absolute():
        # A relative path would resolve against the server's own cwd.
        raise ValueError(f"project must be an absolute path, got {project!r}")
    if not repo_dir.is_dir():
        raise ValueError(f"project {project!r} is not an existing directory")
    return repo_dir.resolve()


def _project_scope(*dirs: Path) -> str | None:
    """The first of *dirs* that is an srunx project root (its mounts take part
    in the snapshot-root conflict check); None for a plain repository."""
    return next(
        (str(d) for d in dirs if paths.project_config_path(d).is_file()),
        None,
    )


@blocking_tool()
def snapshot_create(
    cluster: str | None = None,
    project: str | None = None,
    rev: str | None = None,
) -> dict[str, Any]:
    """Ensure a read-only snapshot of a git revision exists on an SSH cluster.

    Equivalent to ``srunx snapshot create``: the commit is pushed to a bare repo
    on the cluster and checked out read-only. No lease is written, so a later
    ``prune`` may remove it. Reusing an existing snapshot refreshes its
    last-requested time.

    Args:
        cluster: SSH cluster name (required; see ``list_clusters``).
        project: Absolute path of a directory inside the git repository to
            snapshot (required). The server's own working directory is never
            used.
        rev: Git revision (default ``HEAD``). Tracked changes are refused when
            the revision is HEAD.

    Returns:
        ``path`` (absolute snapshot path on the cluster), ``repo_id``, ``sha``,
        ``status`` (``created`` / ``reused`` / ``recovered``) and ``warnings``.
    """
    try:
        if not cluster or not cluster.strip():
            raise ValueError("a cluster name is required (cluster='<name>')")
        repo_dir = _project_dir(project)
        plan = plan_snapshot(start=repo_dir, rev=rev, script=None, cwd=repo_dir)
        scope = _project_scope(repo_dir, plan.repo_top)
        with mcp_transport(cluster, project=scope) as rt:
            profile_name, profile = _ssh_profile(rt, "snapshot_create")
            service = SnapshotService(profile_name=profile_name, profile=profile)
            prepared = service.create(plan)
        return ok(
            path=prepared.path,
            repo_id=plan.repo_id,
            sha=plan.sha,
            status=prepared.status,
            warnings=list(plan.warnings),
        )
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def snapshot_lease(
    cluster: str | None = None,
    job_ids: list[str] | None = None,
    snapshot_path: str | None = None,
    project: str | None = None,
    rev: str | None = None,
) -> dict[str, Any]:
    """Protect an existing snapshot for jobs submitted outside ``submit_job(snapshot=True)``.

    Equivalent to ``srunx snapshot lease``: writes one bound lease per job (the
    same lease a snapshot submission writes), so ``prune_snapshots`` keeps the
    snapshot while any of those jobs is pending, running or requeue-able. Use
    it for jobs submitted with plain ``sbatch`` (a driver on the cluster, a
    hand-built dependency chain or array) that use a ``snapshot_create`` path.

    Nothing is written unless the snapshot exists and is complete and every
    job is found on the cluster: ``not_found`` when the scheduler does not
    know a job, ``unavailable`` when squeue / sacct could not answer (retry
    later). Refreshes the snapshot's last-requested time.

    Args:
        cluster: SSH cluster name (required; see ``list_clusters``).
        job_ids: Job ids (required, at least one), e.g. ``["123", "124_3"]``.
            An array task id leases its whole array (the lease keeps the
            array's base id).
        snapshot_path: Absolute snapshot path on the cluster, as returned by
            ``snapshot_create`` (``<snapshot_root>/<repo_id>/trees/<sha>``).
            Give either this or ``project``.
        project: Absolute path of a directory inside the git repository whose
            snapshot to lease (the server's own working directory is never used).
        rev: Git revision with ``project`` (default ``HEAD``).

    Returns:
        ``path`` (the snapshot), ``repo_id``, ``sha``, ``leases`` as
        ``{lease_id, job_id, cluster, path}`` (one per array base id; a raw
        task id is leased as its array) and ``warnings`` (e.g. a job that has
        already ended or belongs to another user).
    """
    try:
        if not cluster or not cluster.strip():
            raise ValueError("a cluster name is required (cluster='<name>')")
        if not job_ids:
            raise ValueError("job_ids is required: at least one job id")
        if (snapshot_path is None) == (project is None):
            raise ValueError("give exactly one of snapshot_path or project")
        scope: str | None = None
        if snapshot_path is not None:
            if rev is not None:
                raise ValueError("rev only applies with project")
            target = parse_snapshot_path(snapshot_path)
        else:
            repo_dir = _project_dir(project)
            repo_id, sha = resolve_snapshot_id(start=repo_dir, rev=rev)
            target = SnapshotTarget(repo_id=repo_id, sha=sha)
            scope = _project_scope(repo_dir)
        with mcp_transport(cluster, project=scope) as rt:
            profile_name, profile = _ssh_profile(rt, "snapshot_lease")
            service = SnapshotService(
                profile_name=profile_name,
                profile=profile,
                slurm_execute=slurm_runner(rt),
            )
            result = service.lease_jobs(target, job_ids)
        return ok(
            path=result.path,
            repo_id=result.repo_id,
            sha=result.sha,
            leases=[
                {
                    "lease_id": lease.lease_id,
                    "job_id": str(lease.job_id),
                    "cluster": lease.cluster,
                    "path": path,
                }
                for lease, path in zip(result.leases, result.lease_paths, strict=True)
            ],
            warnings=list(result.notes),
        )
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def snapshot_list(cluster: str | None = None, size: bool = False) -> dict[str, Any]:
    """List every repo and snapshot under the cluster's snapshot root.

    Read-only. Shows each snapshot's state (``complete`` / ``incomplete`` /
    ``missing``), last-requested time, its leases with the live state of their
    jobs, and queued jobs that reference its path. If the scheduler cannot be
    queried the call still succeeds: job states are ``unknown`` and
    ``warnings`` / ``scheduler_error`` say why.

    Args:
        cluster: SSH cluster name (required; see ``list_clusters``).
        size: Also report each tree's size (walks every tree; slow on
            network filesystems).
    """
    try:
        if not cluster or not cluster.strip():
            raise ValueError("a cluster name is required (cluster='<name>')")
        with mcp_transport(cluster) as rt:
            _, profile = _ssh_profile(rt, "snapshot_list")
            store = build_inventory_store(profile)
            inventory = store.read(with_size=size)
            jobs = job_report(rt, inventory)
        warnings: list[str] = []
        if jobs.error is not None:
            warnings.append(
                f"scheduler state unavailable ({jobs.error}); "
                "job states are shown as unknown"
            )
        return ok(**list_as_json(inventory, jobs), warnings=warnings)
    except Exception as e:
        return error_from_exception(e)


def _verdict_json(v: Any) -> dict[str, Any]:
    return {
        "repo_id": v.repo.repo_id,
        "sha": v.snapshot.sha,
        "reason": v.reason,
        "message": v.message,
        "referenced_by": [str(i) for i in v.referenced_by],
    }


def _build_plan(
    rt: Any, older_than: str
) -> tuple[InventoryStore, Inventory, JobStateReport, PrunePolicy, PrunePlan]:
    """Read the inventory and decide, exactly as ``srunx snapshot prune`` does.

    ``include_unbound`` is never set: an sbatch of unknown outcome keeps its
    snapshot.
    """
    older_seconds = parse_duration(older_than)
    policy = PrunePolicy(older_than=older_seconds, include_unbound=False)
    _, profile = _ssh_profile(rt, "snapshot prune")
    store = build_inventory_store(profile)
    inventory = store.read()
    jobs = job_report(rt, inventory)
    check_min_job_age(older_seconds, jobs.min_job_age)
    return store, inventory, jobs, policy, decide(inventory, jobs, policy)


@blocking_tool()
def plan_snapshot_prune(
    cluster: str | None = None, older_than: str = DEFAULT_OLDER_THAN
) -> dict[str, Any]:
    """Preview which snapshots ``prune_snapshots`` would delete. Deletes nothing.

    Read-only. Applies the same fail-closed rules as ``srunx snapshot prune``:
    a snapshot is listed under ``removals`` only when every fact needed to call
    it dead was confirmed; everything else is under ``kept`` with the reason.
    If the scheduler cannot be queried, ``scheduler_ok`` is false and nothing is
    planned for removal.

    Pass the returned ``plan_token`` to ``prune_snapshots`` to apply exactly
    this plan; it changes whenever the cluster state or ``older_than`` changes.

    Args:
        cluster: SSH cluster name (required; see ``list_clusters``).
        older_than: ``<N>d`` / ``<N>h`` / ``<N>m`` (minimum ``1h``, and at
            least ``MinJobAge`` + 10 minutes when the cluster reports it).
    """
    try:
        if not cluster or not cluster.strip():
            raise ValueError("a cluster name is required (cluster='<name>')")
        with mcp_transport(cluster) as rt:
            _, _, jobs, policy, plan = _build_plan(rt, older_than)
        warnings = list(plan.warnings)
        if jobs.error is not None:
            warnings.append(
                f"scheduler state unavailable ({jobs.error}); nothing can be removed"
            )
        return ok(
            plan_token=_plan_token(plan, policy, cluster=cluster),
            older_than=older_than,
            removals=[_verdict_json(v) for v in plan.removals],
            kept=[_verdict_json(v) for v in plan.verdicts if not v.remove],
            skipped_repos=[
                {"repo_id": r.repo_id, "reason": r.skipped} for r in plan.skipped_repos
            ],
            trash_repos=[r.repo_id for r in plan.trash_repos],
            warnings=warnings,
            scheduler_ok=jobs.error is None,
        )
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def prune_snapshots(
    cluster: str | None = None,
    plan_token: str | None = None,
    older_than: str = DEFAULT_OLDER_THAN,
) -> dict[str, Any]:
    """Delete the snapshots of a plan from ``plan_snapshot_prune``.

    Re-plans against the cluster and refuses (``plan_token_mismatch``) unless
    the result is exactly the plan whose ``plan_token`` you pass, so anything
    that changed since you looked (a new job, a refreshed snapshot) is never
    deleted unseen. Nothing is deleted when the scheduler cannot be queried
    (``unavailable``). Never prompts. There is no ``include_unbound`` option.

    Args:
        cluster: SSH cluster name (required).
        plan_token: Token from ``plan_snapshot_prune`` (required).
        older_than: Must equal the value used for the plan.

    Returns:
        ``removed`` / ``changed`` (kept: modified since the inventory) /
        ``failed`` as ``{repo_id, sha[, reason]}`` lists, ``errors`` per repo,
        ``warnings``. ``success`` is false when any repo errored or any sha
        failed.
    """
    try:
        if not cluster or not cluster.strip():
            raise ValueError("a cluster name is required (cluster='<name>')")
        if not plan_token or not plan_token.strip():
            raise ValueError("plan_token is required (from plan_snapshot_prune)")
        with mcp_transport(cluster) as rt:
            store, inventory, jobs, policy, plan = _build_plan(rt, older_than)
            if jobs.error is not None:
                return unavailable(
                    "scheduler state unavailable; nothing was deleted", jobs.error
                )
            current = _plan_token(plan, policy, cluster=cluster)
            if current != plan_token:
                return err(
                    "the cluster changed since the plan (or older_than differs); "
                    "nothing was deleted. Run plan_snapshot_prune again.",
                    code="plan_token_mismatch",
                    current_plan_token=current,
                )
            execution = execute_prune(store, inventory, plan)
        removed, changed, failed, errors, warnings = [], [], [], [], []
        for r in execution.repos:
            rid = r.name
            if r.result is None:
                errors.append({"repo_id": rid, "error": r.error})
                continue
            removed += [{"repo_id": rid, "sha": s} for s in r.result.removed]
            changed += [{"repo_id": rid, "sha": s} for s in r.result.changed]
            failed += [
                {"repo_id": rid, "sha": s, "reason": why} for s, why in r.result.failed
            ]
            warnings += r.warnings
        data = {
            "removed": removed,
            "changed": changed,
            "failed": failed,
            "errors": errors,
            "warnings": warnings,
        }
        if not execution.ok:
            return err(
                "pruning did not complete cleanly", code="snapshot_failed", **data
            )
        return ok(**data)
    except Exception as e:
        return error_from_exception(e)
