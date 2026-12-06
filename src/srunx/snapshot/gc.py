"""Snapshot-store helpers shared by the CLI and the MCP tools.

Free of Typer and Rich: building the inventory store, asking the scheduler
about the jobs behind the leases, and the JSON view of an inventory. The CLI
renders these results; MCP returns them as data.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from srunx.snapshot.errors import SnapshotValidationError
from srunx.snapshot.inventory import (
    Inventory,
    InventoryStore,
    LeaseRecord,
    RepoInventory,
    SnapshotRecord,
)
from srunx.snapshot.job_states import (
    JobState,
    JobStateReport,
    SlurmExecute,
    query_job_states,
)
from srunx.snapshot.prune import (
    job_ids_to_query,
    needs_scheduler,
    referencing_jobs,
)
from srunx.snapshot.remote import RemoteSnapshotStore, literal_root_conflict

if TYPE_CHECKING:
    from srunx.ssh.core.config import ServerProfile


def build_inventory_store(profile: ServerProfile) -> InventoryStore:
    """The inventory store for *profile*'s snapshot root.

    Raises:
        SnapshotValidationError: the snapshot root literally conflicts with a
            mount (raised before any remote call).
    """
    mounts = [m.remote for m in profile.mounts]
    conflict = literal_root_conflict(profile.snapshot_root, mounts)
    if conflict:
        raise SnapshotValidationError(conflict)
    from srunx.sync.mount_helpers import build_rsync_client

    return InventoryStore(
        RemoteSnapshotStore(
            build_rsync_client(profile),
            snapshot_root=profile.snapshot_root,
            mounts=mounts,
        )
    )


def _empty_report() -> JobStateReport:
    return JobStateReport(now=None, min_job_age=None, queue=(), states={}, error=None)


def job_report(rt: Any, inventory: Inventory) -> JobStateReport:
    """Ask the scheduler whenever there is a snapshot or lease to judge.

    Never raises: a scheduler failure comes back as ``report.error`` with the
    job states unknown.
    """
    if not needs_scheduler(inventory):
        return _empty_report()
    return query_job_states(job_ids_to_query(inventory), slurm_runner(rt))


def slurm_runner(rt: Any) -> SlurmExecute | None:
    """The SSH client's SLURM command runner, or None when the transport has none."""
    return getattr(rt.job_ops, "run_slurm_command", None)


def snapshot_state(snap: SnapshotRecord) -> str:
    if snap.has_tree and snap.has_marker and snap.intact:
        return "complete"
    if snap.has_tree:
        return "incomplete"
    return "missing"


def last_requested(snap: SnapshotRecord) -> int | None:
    return snap.marker_mtime if snap.has_marker else snap.tree_mtime


def leases_for(repo: RepoInventory, sha: str) -> list[LeaseRecord]:
    return [r for r in repo.leases if r.lease is not None and r.lease.sha == sha]


def job_json(job: JobState | None) -> dict[str, Any] | None:
    if job is None:
        return None
    return {
        "kind": job.kind,
        "state": job.state,
        "ended_at": job.ended_at,
        "cluster": job.cluster,
        "source": job.source,
    }


def list_as_json(inventory: Inventory, jobs: JobStateReport) -> dict[str, Any]:
    """Every field, whatever the table shows."""
    repos: list[dict[str, Any]] = []
    for repo in inventory.repos:
        snaps: list[dict[str, Any]] = []
        for snap in repo.snapshots:
            leases = []
            for rec in leases_for(repo, snap.sha):
                lease = rec.lease
                assert lease is not None
                leases.append(
                    {
                        "lease_id": lease.lease_id,
                        "state": lease.state,
                        "job_id": lease.job_id,
                        "profile": lease.profile,
                        "cluster": lease.cluster,
                        "created_at": lease.created_at,
                        "bound_at": lease.bound_at,
                        "mtime": rec.mtime,
                        "job": job_json(
                            jobs.states.get(lease.job_id)
                            if lease.job_id is not None
                            else None
                        ),
                    }
                )
            snaps.append(
                {
                    "sha": snap.sha,
                    "state": snapshot_state(snap),
                    "last_requested": last_requested(snap),
                    "marker_mtime": snap.marker_mtime,
                    "tree_mtime": snap.tree_mtime,
                    "size_kb": snap.size_kb,
                    "leases": leases,
                    "referenced_by": list(
                        referencing_jobs(repo.repo_id, snap.sha, jobs.queue)
                    ),
                }
            )
        repos.append(
            {
                "repo_id": repo.repo_id,
                "repo_dir": repo.repo_dir,
                "skipped": repo.skipped,
                "locked_since": repo.locked_since,
                "snapshots": snaps,
                "unreadable_leases": [
                    {"filename": r.filename, "error": r.error, "mtime": r.mtime}
                    for r in repo.leases
                    if r.lease is None
                ],
                "trash": list(repo.trash),
                "stray": list(repo.stray),
            }
        )
    return {
        "root": inventory.root,
        "exists": inventory.exists,
        "now": inventory.now,
        "scheduler_error": jobs.error,
        "min_job_age": jobs.min_job_age,
        "repos": repos,
        "stray": list(inventory.stray),
    }
