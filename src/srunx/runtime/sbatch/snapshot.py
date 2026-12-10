"""``sbatch --snapshot``: option validation, planning, and submission.

Submits an SSH job from a read-only per-commit snapshot of the local git
repository instead of the (mutable) rsync'd mount. Snapshot mode never enters
mount sync or the per-mount lock.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, TypedDict

from srunx.common.exceptions import SbatchSubmitError, TransportError
from srunx.common.logging import get_logger
from srunx.runtime.sbatch.errors import SbatchUsageError, sbatch_failure
from srunx.runtime.sbatch.request import SbatchEvent
from srunx.runtime.sbatch.resolve import (
    has_clusters_option,
    last_option_value,
    script_sbatch_tokens,
)
from srunx.snapshot import (
    SnapshotError,
    SnapshotPlan,
    SnapshotService,
    SnapshotValidationError,
    plan_snapshot,
)
from srunx.snapshot.gc import slurm_runner
from srunx.snapshot.remote import DEFAULT_SNAPSHOT_ROOT

logger = get_logger(__name__)


def reject_clusters_in_script(script_text: str | None) -> None:
    """Reject a committed script whose ``#SBATCH`` lines select another cluster."""
    if script_text is None:
        return
    tokens = [t for line in script_sbatch_tokens(script_text) for t in line]
    if has_clusters_option(tokens):
        raise SbatchUsageError(
            "--snapshot cannot be combined with a #SBATCH --clusters/-M directive "
            "in the script: the snapshot lease is attributed to the cluster of "
            "the submission host.",
            param_hint="--snapshot",
        )


def validate_snapshot_options(
    *,
    snapshot: bool,
    snapshot_rev: str | None,
    script: Path | None,
    wrap: str | None,
    template: str | None,
    sync: bool | None,
    force_sync: bool,
    sbatch_args: Sequence[str] = (),
) -> bool:
    """Return True when snapshot mode is requested; reject conflicting options.

    ``--snapshot-rev`` implies ``--snapshot``. Raises :class:`SbatchUsageError`
    naming the conflicting option. ``--no-sync`` is accepted (snapshot mode
    never syncs); only an explicit ``--sync`` conflicts. A transport that
    *resolves* to local is rejected by the caller via :func:`require_ssh_transport`.
    """
    if not snapshot and snapshot_rev is None:
        return False
    conflicts = (
        (wrap is not None, "--wrap"),
        (template is not None, "--template"),
        (sync is True, "--sync"),
        (force_sync, "--force-sync"),
        (has_clusters_option(sbatch_args), "--clusters/-M"),
    )
    for present, flag in conflicts:
        if present:
            raise SbatchUsageError(
                f"--snapshot cannot be combined with {flag}"
                + (
                    " (the lease would be attributed to the wrong cluster)."
                    if flag == "--clusters/-M"
                    else "."
                ),
                param_hint="--snapshot",
            )
    if script is None:
        raise SbatchUsageError(
            "--snapshot requires a positional script path.",
            param_hint="--snapshot / <script>",
        )
    if snapshot_rev is not None and not snapshot_rev.strip():
        raise SbatchUsageError(
            "--snapshot-rev must not be empty.", param_hint="--snapshot-rev"
        )
    return True


def require_ssh_transport(*, cluster: str | None) -> str:
    """Return the SSH cluster name; reject a cluster with local transport."""
    from srunx.transport.registry import peek_scheduler_key

    key = peek_scheduler_key(cluster=cluster)
    if not key.startswith("ssh:"):
        raise SbatchUsageError(
            "--snapshot requires an SSH cluster (use --cluster <name>).",
            param_hint="--snapshot / --cluster",
        )
    return key[len("ssh:") :]


def build_snapshot_plan(
    *, script: Path | None, rev: str | None, cwd: Path
) -> SnapshotPlan:
    """Run local validation; ``SnapshotValidationError`` becomes ``SbatchUsageError``."""
    try:
        return plan_snapshot(start=cwd, rev=rev, script=script, cwd=cwd)
    except SnapshotValidationError as exc:
        raise SbatchUsageError(str(exc)) from exc


class SnapshotDryRunData(TypedDict):
    """What a snapshot dry run reports; no remote call is needed to build it."""

    commit: str
    repo_id: str
    snapshot_root: str
    snapshot_path: str
    script_in_commit: str | None
    job_cwd: str
    warnings: list[str]


def snapshot_dry_run_data(
    plan: SnapshotPlan,
    *,
    profile_name: str | None,
    extra_sbatch_args: Sequence[str] = (),
) -> SnapshotDryRunData:
    from srunx.ssh.core.config import ConfigManager

    profile = ConfigManager().get_profile(profile_name) if profile_name else None
    snapshot_root = profile.snapshot_root if profile else None
    warnings = list(plan.warnings)
    if plan.script_text is not None:
        output_warn = output_warning(plan.script_text, extra_sbatch_args)
        if output_warn:
            warnings.append(output_warn)
    return {
        "commit": plan.sha,
        "repo_id": plan.repo_id,
        "snapshot_root": snapshot_root or f"{DEFAULT_SNAPSHOT_ROOT} (default)",
        "snapshot_path": (
            f"{snapshot_root or DEFAULT_SNAPSHOT_ROOT}/{plan.repo_id}/trees/{plan.sha}"
        ),
        "script_in_commit": plan.script_rel,
        "job_cwd": plan.cwd_rel or "<snapshot top>",
        "warnings": warnings,
    }


def _effective(
    extra: Sequence[str], directive_tokens: Sequence[str], short: str, long: str
) -> str | None:
    value = last_option_value(extra, short, long)
    if value is None:
        value = last_option_value(directive_tokens, short, long)
    return value


def _is_absolute(value: str) -> bool:
    return value.startswith("/")


def output_warning(script_text: str, extra_sbatch_args: Sequence[str]) -> str | None:
    """Warn when the job would write into the read-only snapshot (REQ-16).

    Effective values are the CLI/passthrough value if given, else the script's
    ``#SBATCH`` directive. Warns when ``--chdir`` is missing or relative and
    either ``--output`` is missing or relative, or ``--error`` is relative.
    """
    directive_tokens = [t for line in script_sbatch_tokens(script_text) for t in line]
    chdir = _effective(extra_sbatch_args, directive_tokens, "-D", "--chdir")
    output = _effective(extra_sbatch_args, directive_tokens, "-o", "--output")
    error = _effective(extra_sbatch_args, directive_tokens, "-e", "--error")

    if chdir is not None and _is_absolute(chdir):
        return None
    output_bad = output is None or not _is_absolute(output)
    error_bad = error is not None and not _is_absolute(error)
    if not (output_bad or error_bad):
        return None
    return (
        "The job's working directory is the read-only snapshot and its "
        "--output/--error path is missing or relative, so SLURM may fail to "
        "write the job log there. Pass an absolute --output/--error (or "
        "--log-dir) or an absolute --chdir."
    )


def submit_via_snapshot(
    *,
    rt: Any,
    job: Any,
    plan: SnapshotPlan,
    profile_name: str,
    extra_sbatch_args: list[str] | None,
    inject_job_name: bool,
    on_event: Callable[[SbatchEvent], None] | None = None,
    metadata: dict[str, Any] | None = None,
) -> Any:
    """Prepare the snapshot, submit from it under a lease, and bind the lease.

    ``metadata`` is recorded with the job next to the snapshot's own entry.
    """
    from srunx.ssh.core.config import ConfigManager

    profile = ConfigManager().get_profile(profile_name)
    if profile is None:
        raise SbatchUsageError(
            f"SSH cluster {profile_name!r} not found.", param_hint="--cluster"
        )

    for w in plan.warnings:
        logger.warning("{}", w)
    if plan.script_text is not None:
        warning = output_warning(plan.script_text, extra_sbatch_args or [])
        if warning:
            logger.warning("{}", warning)

    service = SnapshotService(
        profile_name=profile_name,
        profile=profile,
        # The bind-time cluster lookup: bounded by ``timeout 10`` per command.
        slurm_execute=slurm_runner(rt, long_running=False),
    )
    try:
        with service.leased_snapshot(plan) as handle:
            prepared = handle.prepared
            if on_event is not None:
                on_event(
                    SbatchEvent(
                        kind="snapshot",
                        message=(
                            f"Snapshot {plan.sha[:12]} {prepared.status}: "
                            f"{prepared.path}"
                        ),
                    )
                )
            script_path = prepared.script_path
            if script_path is None:  # plan always carries a script in sbatch mode
                raise SnapshotValidationError("snapshot plan has no script")
            # Snapshot keys win over a same-named ``--env``.
            job.environment.env_vars.update(prepared.env_vars())
            submitted = rt.job_ops.submit_remote_sbatch(
                script_path,
                submit_cwd=prepared.submit_cwd,
                job_name=job.name if inject_job_name else None,
                extra_sbatch_args=extra_sbatch_args or None,
                callbacks_job=job,
                metadata={**handle.metadata(), **(metadata or {})},
            )
            # submit_remote_sbatch always returns the job with its id set; the
            # id is a string (array task ids such as ``123_4`` are valid).
            assert submitted.job_id is not None
            handle.bind(submitted.job_id)
    except SnapshotValidationError as exc:
        raise SbatchUsageError(str(exc)) from exc
    except (SnapshotError, SbatchSubmitError, TransportError) as exc:
        raise sbatch_failure(exc, prefix="") from exc

    if hasattr(job, "script_path"):
        job.script_path = script_path
    return submitted
