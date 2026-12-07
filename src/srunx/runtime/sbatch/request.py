"""Value types shared by the sbatch service entry points.

``SbatchRequest`` is what a caller (the CLI, MCP) asks for. Every field is
``X | None`` (or an empty tuple / ``False``): ``None`` means "the caller did
not provide this", and only provided values are forwarded to ``sbatch`` or
placed in the job models. The CLI sets a field only for options typed on the
command line (Click ``ParameterSource``); MCP sets a field only for arguments
that are not ``None``.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from srunx.domain import Job, ShellJob

if TYPE_CHECKING:
    from srunx.common.config import SyncDefaults
    from srunx.runtime.sbatch.resolve import ScriptMerge
    from srunx.runtime.submission_plan import SubmissionPlan
    from srunx.snapshot import SnapshotPlan


REDACTED = "***"


def redact_container_env(job: Job | ShellJob) -> Job | ShellJob:
    """*job* with container env values replaced (names kept); *job* is untouched.

    For anything that is shown to a caller (dry-run plan and script); the
    script that is really submitted is rendered from the original job.
    """
    container = job.environment.container
    if container is None or not container.env:
        return job
    hidden = container.model_copy(
        update={"env": dict.fromkeys(container.env, REDACTED)}
    )
    environment = job.environment.model_copy(update={"container": hidden})
    return job.model_copy(update={"environment": environment})


@dataclass(frozen=True)
class SbatchRequest:
    """A submission request; ``None`` always means "not provided by the caller"."""

    script: Path | None = None
    wrap: str | None = None
    script_args: tuple[str, ...] = ()
    name: str | None = None
    nodes: int | None = None
    gpus_per_node: int | None = None
    gres: str | None = None
    ntasks_per_node: int | None = None
    cpus_per_task: int | None = None
    memory_per_node: str | None = None
    time_limit: str | None = None
    nodelist: str | None = None
    partition: str | None = None
    log_dir: str | None = None
    work_dir: str | None = None
    conda: str | None = None
    venv: str | None = None
    container: str | None = None
    container_runtime: str | None = None
    no_container: bool = False
    env_vars: Mapping[str, str] | None = None
    template: str | None = None
    sbatch_args: tuple[str, ...] = ()
    sync: bool | None = None
    force_sync: bool = False
    snapshot: bool = False
    snapshot_rev: str | None = None


@dataclass(frozen=True)
class ResolvedValue:
    """A resolved job value and where it came from."""

    key: str
    value: str
    source: str


@dataclass(frozen=True)
class MountRef:
    """The project mount that owns a script (in-place execution candidate)."""

    name: str
    local: str
    remote: str
    sync_enabled: bool


@dataclass(frozen=True)
class SbatchEvent:
    """Progress the service reports while submitting.

    The service never prints; the caller decides how to show these (the CLI
    writes ``snapshot`` to stderr and ``sync`` to stdout, MCP ignores them).
    """

    kind: Literal["snapshot", "sync"]
    message: str
    mount: str | None = None


@dataclass(frozen=True)
class SubmitResult:
    """What a submission produced.

    ``job`` is the submitted job (its ``job_id`` is set; for in-place and
    snapshot routes its ``script_path`` is the remote path that ran).
    ``job_id`` is a string (array task ids such as ``123_4`` are valid).
    """

    job: Job | ShellJob
    job_id: str
    name: str
    route: Literal["local", "temp_upload", "in_place", "snapshot"]
    synced_mount: str | None
    warnings: tuple[str, ...]


@dataclass(frozen=True)
class SbatchPlan:
    """Everything decided before submission; building it has no side effects.

    ``extra_sbatch_args`` is the final token list in order, passthrough last.
    ``route`` and ``sync_required`` are decided here, once: :func:`submit_sbatch`,
    the MCP tool and the CLI preview all read them instead of recomputing.
    ``submission`` is the SSH temp-upload / in-place decision (remote script
    path, submit cwd, notes); it is ``None`` for the local and snapshot routes.
    ``cwd`` and ``sync_config`` are carried alongside.
    """

    cluster_name: str
    cluster_origin: str
    transport: Literal["local", "ssh"]
    mode: Literal["wrap", "script", "snapshot"]
    job: Job | ShellJob
    script_path: Path | None
    template: str | None
    extra_sbatch_args: tuple[str, ...]
    inject_job_name: bool
    sync: bool | None
    force_sync: bool
    snapshot_plan: SnapshotPlan | None
    snapshot_profile_name: str | None
    code_dir: str | None
    directives: Mapping[str, str]
    merge: ScriptMerge
    resolved: tuple[ResolvedValue, ...]
    warnings: tuple[str, ...]
    in_place_mount: MountRef | None
    is_array: bool
    route: Literal["local", "temp_upload", "in_place", "snapshot"]
    sync_required: bool
    submission: SubmissionPlan | None
    project_root: Path | None
    cwd: Path
    sync_config: SyncDefaults
    script_text: str | None = field(default=None, repr=False)

    def to_dict(self) -> dict[str, Any]:
        """JSON-able view. Environment values are not included (names only)."""
        shown = redact_container_env(self.job)
        job = shown.model_dump(mode="json", exclude={"environment"})
        environment = shown.environment
        job["environment"] = {
            **environment.model_dump(mode="json", exclude={"env_vars"}),
            "env_var_names": sorted(environment.env_vars),
        }
        snap = self.snapshot_plan
        return {
            "cluster": self.cluster_name,
            "cluster_origin": self.cluster_origin,
            "transport": self.transport,
            "mode": self.mode,
            "job": job,
            "script_path": str(self.script_path) if self.script_path else None,
            "template": self.template,
            "sbatch_args": list(self.extra_sbatch_args),
            "inject_job_name": self.inject_job_name,
            "sync": self.sync,
            "force_sync": self.force_sync,
            "snapshot": (
                None
                if snap is None
                else {
                    "commit": snap.sha,
                    "repo_id": snap.repo_id,
                    "script": snap.script_rel,
                    "cwd": snap.cwd_rel,
                    "profile": self.snapshot_profile_name,
                }
            ),
            "code_dir": self.code_dir,
            "directives": dict(self.directives),
            "forwarded": {
                option: {"value": value, "source": source}
                for option, (value, source) in self.merge.forwarded.items()
            },
            "resolved": [
                {"key": r.key, "value": r.value, "source": r.source}
                for r in self.resolved
            ],
            "warnings": list(self.warnings),
            "in_place_mount": (
                None
                if self.in_place_mount is None
                else {
                    "name": self.in_place_mount.name,
                    "local": self.in_place_mount.local,
                    "remote": self.in_place_mount.remote,
                    "sync_enabled": self.in_place_mount.sync_enabled,
                }
            ),
            "is_array": self.is_array,
            "route": self.route,
            "sync_required": self.sync_required,
            "project_root": str(self.project_root) if self.project_root else None,
        }
