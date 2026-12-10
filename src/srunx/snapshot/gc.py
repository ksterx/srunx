"""Snapshot-store helpers shared by the CLI and the MCP tools.

Free of Typer and Rich: building the inventory store, asking the scheduler
about the jobs behind the leases, and the JSON view of an inventory. The CLI
renders these results; MCP returns them as data.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

from srunx.common.slurm_env import QUERY_ENV_PREFIXES
from srunx.snapshot.errors import (
    SnapshotError,
    SnapshotRemoteError,
    SnapshotValidationError,
)
from srunx.snapshot.inventory import (
    Inventory,
    InventoryStore,
    LeaseRecord,
    PruneRepoResult,
    PruneTarget,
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
    PrunePlan,
    PrunePolicy,
    job_ids_to_query,
    needs_scheduler,
    referencing_jobs,
    targets_for,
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


def slurm_runner(rt: Any, *, long_running: bool = True) -> SlurmExecute | None:
    """The SSH client's SLURM command runner, or None when the transport has none.

    Every snapshot scheduler query goes through it: prune / list job states,
    the ``snapshot lease`` lookup and the bind-time cluster lookup. Inherited
    ``SQUEUE_*`` / ``SACCT_*`` variables (:data:`QUERY_ENV_PREFIXES`) are
    unset after the login files, because a profile's ``SQUEUE_PARTITION``
    would hide the queue row of a job that uses a snapshot and prune would
    delete it (#296). A variable that cannot be unset (read-only) fails the
    command with exit 1 before any query runs, which the callers treat as a
    scheduler that could not answer.

    It runs over the SSH connection (paramiko), so the cluster's
    ``command_timeout`` applies; the job-state query (one ``sacct`` per 500
    jobs) can stay silent for minutes, so with ``long_running`` it gets the
    client's ``long_command_timeout`` (#282).
    """
    run = getattr(rt.job_ops, "run_slurm_command", None)
    if run is None:
        return None
    options: dict[str, Any] = {"unset_env_prefixes": QUERY_ENV_PREFIXES}
    if long_running:
        options["timeout"] = rt.job_ops.long_command_timeout

    def run_query(cmd: str) -> tuple[str, str, int]:
        return run(cmd, **options)  # type: ignore[no-any-return]

    return run_query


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
                        "source": lease.source,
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


def plan_token(plan: PrunePlan, policy: PrunePolicy, *, cluster: str) -> str:
    """Opaque digest of what applying *plan* would delete.

    Covers the cluster, the policy, and every removal target with its
    fingerprint and lease ids (plus repos whose leftover trash would be
    cleaned). Kept snapshots and message text are left out: they move with the
    clock without changing what is deleted.
    """
    targets = {
        repo_dir: sorted(
            (t.sha, t.fingerprint, list(t.lease_ids)) for t in repo_targets
        )
        for repo_dir, repo_targets in targets_for(plan).items()
    }
    payload = {
        "cluster": cluster,
        "older_than": policy.older_than,
        "include_unbound": policy.include_unbound,
        "targets": sorted(targets.items()),
    }
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode()).hexdigest()


class Pruner(Protocol):
    """The slice of ``InventoryStore`` the deletion loop uses."""

    def prune_repo(
        self, *, repo_dir: str, git: str, targets: Sequence[PruneTarget]
    ) -> PruneRepoResult: ...


@dataclass(frozen=True)
class RepoExecution:
    """Outcome of pruning one repo: a result, or the error that stopped it."""

    repo_dir: str
    result: PruneRepoResult | None
    error: str | None

    @property
    def name(self) -> str:
        return self.repo_dir.rsplit("/", 1)[-1]

    @property
    def ok(self) -> bool:
        r = self.result
        return (
            self.error is None
            and r is not None
            and not r.failed
            and not r.sweep_incomplete
        )

    @property
    def warnings(self) -> list[str]:
        r = self.result
        if r is None:
            return []
        out = [
            f"{self.name}: left {entry!r} in trees/ (not a prune trash directory)"
            for entry in r.trash_skipped
        ]
        if r.sweep_incomplete:
            out.append(
                f"{self.name}: the removals above are complete but the trash "
                "cleanup did not finish; the next prune finishes it"
            )
        if r.trash_left:
            out.append(
                f"{self.name}: {r.trash_left} trash director(y/ies) could "
                "not be deleted; the next prune retries"
            )
        return out


@dataclass(frozen=True)
class PruneExecution:
    repos: tuple[RepoExecution, ...]

    @property
    def ok(self) -> bool:
        return all(r.ok for r in self.repos)


def execute_prune(
    store: Pruner, inventory: Inventory, plan: PrunePlan
) -> PruneExecution:
    """Run the locked deletion repo by repo and return what happened.

    A failing repo never stops the others. ``changed`` shas are kept, not
    errors. Never prompts and never prints.
    """
    repos: list[RepoExecution] = []
    for repo_dir, targets in sorted(targets_for(plan).items()):
        try:
            if inventory.git is None:
                raise SnapshotRemoteError("the inventory did not report a git path")
            result = store.prune_repo(
                repo_dir=repo_dir, git=inventory.git, targets=targets
            )
        except SnapshotError as exc:
            repos.append(RepoExecution(repo_dir, None, str(exc)))
            continue
        repos.append(RepoExecution(repo_dir, result, None))
    return PruneExecution(tuple(repos))
