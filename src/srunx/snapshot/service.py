"""Orchestrates snapshot creation and the lease lifecycle around one submission."""

from __future__ import annotations

import re
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Protocol

from loguru import logger

from srunx.common.exceptions import SbatchRejectedError
from srunx.domain.job_ids import base_job_id, has_positive_base
from srunx.snapshot.errors import (
    SnapshotNotFoundError,
    SnapshotRemoteError,
    SnapshotSchedulerUnavailableError,
    SnapshotValidationError,
)
from srunx.snapshot.job_states import (
    LeaseJobLookup,
    SlurmExecute,
    lookup_lease_job,
    query_job_cluster,
)
from srunx.snapshot.lease import Lease
from srunx.snapshot.local_git import SnapshotPlan, resolve_snapshot_id
from srunx.snapshot.remote import (
    CommitResult,
    LocatedSnapshot,
    ProbeResult,
    RemoteShell,
    RemoteSnapshotStore,
    SnapshotTarget,
    literal_root_conflict,
    parse_snapshot_path,
)
from srunx.ssh.core.config import ServerProfile


class SnapshotStore(Protocol):
    """The slice of :class:`RemoteSnapshotStore` the service uses."""

    def probe(self, *, repo_id: str, sha: str) -> ProbeResult: ...

    def push(self, *, repo_top: Path, probe: ProbeResult, sha: str) -> None: ...

    def commit(
        self, *, probe: ProbeResult, sha: str, lease: Lease | None
    ) -> CommitResult: ...

    def bind(self, *, repo_dir: str, lease: Lease) -> bool: ...

    def delete_lease(self, *, repo_dir: str, lease_id: str) -> None: ...

    def locate(self, target: SnapshotTarget) -> LocatedSnapshot: ...

    def write_leases(
        self, *, located: LocatedSnapshot, sha: str, leases: Sequence[Lease]
    ) -> tuple[str, ...]: ...


_LEASE_JOB_ID_RE = re.compile(r"\d+(_\d+)?")


def resolve_lease_target(spec: str, *, start: Path) -> SnapshotTarget:
    """An absolute snapshot path, or a git revision of the repository at *start*."""
    if spec.startswith("/"):
        return parse_snapshot_path(spec)
    repo_id, sha = resolve_snapshot_id(start=start, rev=spec)
    return SnapshotTarget(repo_id=repo_id, sha=sha)


def lease_job_ids(job_ids: Sequence[str]) -> list[int]:
    """Integer ids to look up, in order, without duplicates.

    A task id (``123_4``) is looked up as its array ``123``. A plain id is
    looked up as given; the scheduler then reports its array base id, so a raw
    task id (``$SLURM_JOB_ID`` inside a task) is leased as its array too.
    Lease files store that base id, as ``sbatch --snapshot`` binds an array,
    and prune keeps the snapshot while any task is pending, running or
    requeue-able.
    """
    if not job_ids:
        raise SnapshotValidationError("at least one job id is required")
    out: list[int] = []
    for raw in job_ids:
        text = raw.strip()
        if not _LEASE_JOB_ID_RE.fullmatch(text) or not has_positive_base(text):
            raise SnapshotValidationError(
                f"invalid job id {raw!r} (expected a job id such as 123 or an "
                "array task such as 123_4)"
            )
        base = int(base_job_id(text))
        if base not in out:
            out.append(base)
    return out


@dataclass(frozen=True)
class PreparedSnapshot:
    plan: SnapshotPlan
    root: str
    repo_dir: str
    path: str
    status: Literal["reused", "created", "recovered"]

    @property
    def script_path(self) -> str | None:
        if self.plan.script_rel is None:
            return None
        return f"{self.path}/{self.plan.script_rel}"

    @property
    def submit_cwd(self) -> str:
        if self.plan.cwd_rel:
            return f"{self.path}/{self.plan.cwd_rel}"
        return self.path

    def env_vars(self) -> dict[str, str]:
        return {"SRUNX_CODE_DIR": self.path, "SRUNX_SNAPSHOT_SHA": self.plan.sha}


@dataclass(frozen=True)
class LeasedSnapshot:
    path: str
    repo_id: str
    sha: str
    leases: tuple[Lease, ...]
    lease_paths: tuple[str, ...]
    notes: tuple[str, ...] = ()


def _raise_unless_all_found(lookups: dict[int, LeaseJobLookup]) -> None:
    """Missing jobs are the caller's to fix; an unanswered lookup is an outage."""
    missing = [str(jid) for jid, r in lookups.items() if r.status == "not_found"]
    down = {jid: r.detail for jid, r in lookups.items() if r.status == "unavailable"}
    reasons = "; ".join(sorted(set(down.values())))
    unchecked = (
        f"job(s) {', '.join(str(j) for j in down)} could not be checked ({reasons})"
    )
    if missing:
        also = f"; {unchecked}" if down else ""
        raise SnapshotNotFoundError(
            f"job(s) {', '.join(missing)} not found on this cluster (neither "
            f"squeue nor sacct knows it){also}; no lease was written"
        )
    if down:
        raise SnapshotSchedulerUnavailableError(
            f"the scheduler could not confirm the jobs: {unchecked}; no lease "
            "was written. Retry when squeue and sacct answer",
            detail=reasons,
        )


def _lookup_notes(base: int, res: LeaseJobLookup) -> list[str]:
    """Hints that catch a mistyped id; neither stops the lease."""
    notes = []
    if res.terminal_state is not None:
        notes.append(
            f"job {base} has already ended ({res.terminal_state}); its lease "
            "keeps the snapshot only until prune's --older-than has passed"
        )
    if res.user and res.current_user and res.user != res.current_user:
        notes.append(f"job {base} belongs to user {res.user}, not {res.current_user}")
    return notes


class LeaseHandle:
    """A provisional lease on a prepared snapshot; ``bind`` ties it to a job."""

    def __init__(
        self,
        *,
        store: SnapshotStore,
        prepared: PreparedSnapshot,
        lease: Lease,
        lease_path: str,
        slurm_execute: SlurmExecute | None = None,
    ) -> None:
        self._store = store
        self._slurm_execute = slurm_execute
        self.prepared = prepared
        self.lease = lease
        self.lease_path = lease_path
        self.is_bound = False

    def metadata(self) -> dict[str, Any]:
        return {
            "snapshot": {
                "repo_id": self.prepared.plan.repo_id,
                "sha": self.prepared.plan.sha,
                "path": self.prepared.path,
                "lease_id": self.lease.lease_id,
            }
        }

    def bind(self, job_id: str) -> None:
        """Record the job id in the lease. Never raises: the job already exists.

        Lease files store an integer. ``sbatch`` prints the parent id even for
        arrays, so an array task id (``123_4``) binds its integer base id.
        """
        base_id = int(base_job_id(job_id))
        # One bounded attempt that never raises; a missing cluster only makes
        # prune keep this lease.
        cluster = query_job_cluster(base_id, self._slurm_execute)
        bound = self.lease.bound(base_id, cluster=cluster)
        try:
            present = self._store.bind(repo_dir=self.prepared.repo_dir, lease=bound)
        except Exception as exc:
            logger.warning(
                "Job {} was submitted but its snapshot lease could not be bound "
                "({}); the lease stays provisional at {}",
                job_id,
                exc,
                self.lease_path,
            )
            return
        self.lease = bound
        self.is_bound = True
        if not present:
            logger.error(
                "Job {} was submitted, but its snapshot {} has been removed from "
                "the cluster; the job may fail to find its code",
                job_id,
                self.prepared.path,
            )


class SnapshotService:
    def __init__(
        self,
        *,
        profile_name: str,
        profile: ServerProfile,
        shell: RemoteShell | None = None,
        store: SnapshotStore | None = None,
        slurm_execute: SlurmExecute | None = None,
    ) -> None:
        self._slurm_execute = slurm_execute
        self._profile_name = profile_name
        self._profile = profile
        self._mounts: Sequence[str] = [m.remote for m in profile.mounts]
        if store is None:
            if shell is None:
                from srunx.sync.mount_helpers import build_rsync_client

                shell = build_rsync_client(profile)
            store = RemoteSnapshotStore(
                shell, snapshot_root=profile.snapshot_root, mounts=self._mounts
            )
        self._store = store

    def _prepare(
        self, plan: SnapshotPlan, *, leased: bool
    ) -> tuple[PreparedSnapshot, CommitResult, Lease | None]:
        probe = self._store.probe(repo_id=plan.repo_id, sha=plan.sha)
        push_error: SnapshotRemoteError | None = None
        if not probe.has_commit:
            try:
                self._store.push(repo_top=plan.repo_top, probe=probe, sha=plan.sha)
            except SnapshotRemoteError as exc:
                # A concurrent push of the same commit makes ours fail with
                # "reference already exists". The locked commit step checks
                # for the commit itself and is authoritative.
                push_error = exc
                logger.debug(
                    "push failed, checking whether the commit arrived: {}", exc
                )
        lease: Lease | None = None
        if leased:
            lease = Lease.new_provisional(
                repo_id=plan.repo_id,
                sha=plan.sha,
                snapshot_path=f"{probe.repo_dir}/trees/{plan.sha}",
                profile=self._profile_name,
            )
        try:
            result = self._store.commit(probe=probe, sha=plan.sha, lease=lease)
        except SnapshotRemoteError as exc:
            if push_error is not None:
                raise push_error from exc
            raise
        prepared = PreparedSnapshot(
            plan=plan,
            root=probe.root,
            repo_dir=probe.repo_dir,
            path=result.path,
            status=result.status,
        )
        # The CLI prints the user-facing status line; keep this for --verbose.
        logger.debug("Snapshot {} {} at {}", plan.sha[:12], result.status, result.path)
        return prepared, result, lease

    def _check_root(self) -> None:
        conflict = literal_root_conflict(self._profile.snapshot_root, self._mounts)
        if conflict:
            raise SnapshotValidationError(conflict)

    def create(self, plan: SnapshotPlan) -> PreparedSnapshot:
        """Ensure the snapshot exists on the cluster; writes no lease."""
        self._check_root()
        prepared, _, _ = self._prepare(plan, leased=False)
        return prepared

    def lease_jobs(
        self, target: SnapshotTarget, job_ids: Sequence[str]
    ) -> LeasedSnapshot:
        """Lease an existing snapshot to jobs submitted outside ``sbatch --snapshot``.

        Everything is validated before anything is written: the job ids, the
        snapshot (it must exist and be complete), and every job (one bounded
        squeue-then-sacct lookup per job that records its cluster and array
        base id). A job the scheduler does not know raises
        ``SnapshotNotFoundError``; one it could not answer for raises
        ``SnapshotSchedulerUnavailableError``. Either way no lease is written.
        The leases are then written in one script under the repo lock, which
        re-checks the snapshot and refreshes its last-requested time first.
        ``notes`` carries hints (array normalisation, an ended job, another
        user's job) that do not stop the lease.
        """
        self._check_root()
        base_ids = lease_job_ids(job_ids)
        if self._slurm_execute is None:
            raise SnapshotRemoteError(
                "no SLURM command runner is available to verify the jobs; "
                "no lease was written"
            )
        located = self._store.locate(target)
        lookups = {jid: lookup_lease_job(jid, self._slurm_execute) for jid in base_ids}
        _raise_unless_all_found(lookups)
        notes = [
            f"{raw.strip()} leases its whole array {base_job_id(raw.strip())}"
            for raw in dict.fromkeys(job_ids)
            if "_" in raw
        ]
        found: dict[int, LeaseJobLookup] = {}
        for jid, res in lookups.items():
            assert res.base_id is not None and res.cluster is not None
            if res.base_id != jid:
                notes.append(
                    f"job {jid} is a task of array {res.base_id}; the lease is "
                    f"for the whole array {res.base_id}"
                )
            found.setdefault(res.base_id, res)
        for base, res in found.items():
            notes.extend(_lookup_notes(base, res))
        leases = tuple(
            Lease.new_external(
                repo_id=target.repo_id,
                sha=target.sha,
                snapshot_path=located.path,
                profile=self._profile_name,
                job_id=base,
                cluster=res.cluster,
            )
            for base, res in found.items()
            if res.cluster is not None
        )
        paths = self._store.write_leases(located=located, sha=target.sha, leases=leases)
        logger.debug("Leased {} to job(s) {}", located.path, list(found))
        return LeasedSnapshot(
            path=located.path,
            repo_id=target.repo_id,
            sha=target.sha,
            leases=leases,
            lease_paths=paths,
            notes=tuple(notes),
        )

    @contextmanager
    def leased_snapshot(self, plan: SnapshotPlan) -> Iterator[LeaseHandle]:
        """Ensure the snapshot and hold a provisional lease across the submission.

        The lease is deleted only when the body raises ``SbatchRejectedError``
        (a job provably does not exist). In every other case where the lease was
        not bound it is kept and its path is logged, because a job may exist.
        """
        self._check_root()
        prepared, result, lease = self._prepare(plan, leased=True)
        assert lease is not None
        lease_path = result.lease_path or RemoteSnapshotStore.lease_path(
            prepared.repo_dir, lease.lease_id
        )
        handle = LeaseHandle(
            store=self._store,
            prepared=prepared,
            lease=lease,
            lease_path=lease_path,
            slurm_execute=self._slurm_execute,
        )
        try:
            yield handle
        except SbatchRejectedError:
            try:
                self._store.delete_lease(
                    repo_dir=prepared.repo_dir, lease_id=lease.lease_id
                )
            except Exception as exc:
                logger.warning(
                    "sbatch was rejected but the provisional lease {} could not be "
                    "deleted: {}",
                    lease_path,
                    exc,
                )
            raise
        except BaseException:
            if not handle.is_bound:
                self._warn_kept(lease_path)
            raise
        else:
            if not handle.is_bound:
                self._warn_kept(lease_path)

    @staticmethod
    def _warn_kept(lease_path: str) -> None:
        logger.warning(
            "Keeping provisional snapshot lease {}: a job may exist and still "
            "need this snapshot",
            lease_path,
        )
