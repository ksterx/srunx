"""MCP tools: per-commit code snapshots on an SSH cluster.

``snapshot_create`` takes an explicit ``project`` (the repository directory) and
never looks at the server's cwd. Both tools are SSH-only: a local cluster has no
snapshot store.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from srunx.common import paths
from srunx.mcp.app import blocking_tool
from srunx.mcp.helpers import error_from_exception, ok
from srunx.mcp.transport import mcp_transport
from srunx.snapshot import SnapshotService, SnapshotValidationError, plan_snapshot
from srunx.snapshot.gc import build_inventory_store, job_report, list_as_json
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
        project: Directory inside the git repository to snapshot (required).
            The server's own working directory is never used.
        rev: Git revision (default ``HEAD``). Tracked changes are refused when
            the revision is HEAD.

    Returns:
        ``path`` (absolute snapshot path on the cluster), ``repo_id``, ``sha``,
        ``status`` (``created`` / ``reused`` / ``recovered``) and ``warnings``.
    """
    try:
        if not cluster or not cluster.strip():
            raise ValueError("a cluster name is required (cluster='<name>')")
        if not project or not project.strip():
            raise ValueError(
                "project is required: a directory inside the git repository"
            )
        repo_dir = Path(project).expanduser()
        if not repo_dir.is_dir():
            raise ValueError(f"project {project!r} is not an existing directory")
        repo_dir = repo_dir.resolve()

        plan = plan_snapshot(start=repo_dir, rev=rev, script=None, cwd=repo_dir)

        # Mounts of the project (if it is an srunx project) take part in the
        # snapshot-root conflict check; a plain repository has none.
        scope = next(
            (
                str(d)
                for d in (repo_dir, plan.repo_top)
                if paths.project_config_path(d).is_file()
            ),
            None,
        )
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
