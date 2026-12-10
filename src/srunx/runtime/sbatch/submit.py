"""Submit a planned ``sbatch`` job through a resolved transport.

Four routes, chosen by the plan and the transport:

* ``local``: ``Slurm.submit`` on the local scheduler;
* ``snapshot``: SSH, from a read-only per-commit snapshot (no sync, no lock);
* ``in_place``: SSH, rsync the owning mount (unless disabled) and run the
  script where it already sits on the remote, holding the per-mount lock
  across both so a concurrent invocation cannot rsync different bytes in
  between;
* ``temp_upload``: SSH, upload the rendered script into ``$SRUNX_TEMP_DIR``
  (wrap, template, or a script outside every mount).

The service never prints; progress goes to ``on_event``.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import ExitStack
from typing import TYPE_CHECKING, Any

import srunx.slurm.local as _slurm_local  # module-level so ``patch("srunx.slurm.local.Slurm")`` intercepts
from srunx.common.exceptions import (
    SbatchIndeterminateError,
    SbatchSubmitError,
    SubmissionError,
    TransportError,
)
from srunx.common.logging import get_logger
from srunx.domain import ShellJob
from srunx.observability.storage.cli_helpers import record_job_metadata
from srunx.runtime.sbatch.errors import SbatchSubmissionError
from srunx.runtime.sbatch.request import SbatchEvent, SbatchPlan, SubmitResult
from srunx.runtime.sbatch.snapshot import submit_via_snapshot
from srunx.sync.approval import SyncNotApprovedError
from srunx.sync.lock import SyncLockTimeoutError
from srunx.sync.service import SyncAbortedError, mount_sync_session

if TYPE_CHECKING:
    from srunx.callbacks import Callback
    from srunx.transport.registry import ResolvedTransport

logger = get_logger(__name__)

# ``jobs.metadata`` entry recorded for ``--array`` submissions (the clients
# read it to recognise an array parent without asking the scheduler).
ARRAY_METADATA = {"array": True}


def _sbatch_failure(exc: Exception) -> str:
    """The message for a failed ``sbatch``; says so when a job may exist."""
    message = f"sbatch failed: {exc}"
    if isinstance(exc, SbatchIndeterminateError):
        message += " (a job may exist; check `srunx squeue` before submitting again)"
    return message


def _record_array(
    plan: SbatchPlan, result: SubmitResult, rt: ResolvedTransport
) -> None:
    """Mark the submitted job as an array parent (all routes, best-effort)."""
    if plan.is_array:
        record_job_metadata(
            result.job_id, dict(ARRAY_METADATA), scheduler_key=rt.scheduler_key
        )


def submit_sbatch(
    plan: SbatchPlan,
    rt: ResolvedTransport,
    *,
    callbacks: Sequence[Callback] = (),
    assume_yes: bool = False,
    verbose: bool = False,
    on_event: Callable[[SbatchEvent], None] | None = None,
) -> SubmitResult:
    """Submit *plan* through *rt* and return what was submitted.

    Raises:
        SbatchUsageError: the snapshot cluster is unknown, or the snapshot
            preparation was rejected as invalid input.
        SbatchSubmissionError: preparation or submission failed. In-place sync
            and ``sbatch`` failures carry ``exit_code=2`` (they exit 2 in
            the CLI); uploaded-script ``sbatch`` and snapshot failures exit 1.
            When ``sbatch`` was sent and a job may exist the message says so
            and the cause is the ``SbatchIndeterminateError``.
        SyncNotApprovedError: the first sync to a remote path needs approval
            (propagates unchanged so callers can ask for it).
        TransportError: the transport cannot submit in place.
    """
    result = _submit(
        plan,
        rt,
        callbacks=callbacks,
        assume_yes=assume_yes,
        verbose=verbose,
        on_event=on_event,
    )
    _record_array(plan, result, rt)
    return result


def _submit(
    plan: SbatchPlan,
    rt: ResolvedTransport,
    *,
    callbacks: Sequence[Callback],
    assume_yes: bool,
    verbose: bool,
    on_event: Callable[[SbatchEvent], None] | None,
) -> SubmitResult:
    extra = list(plan.extra_sbatch_args) or None
    job = plan.job

    if plan.route == "local":
        client = _slurm_local.Slurm(callbacks=list(callbacks))
        submitted = client.submit(
            job,
            template_path=plan.template,
            verbose=verbose,
            extra_sbatch_args=extra,
        )
        return _result(submitted, "local")

    profile_name = rt.profile_name

    if plan.route == "snapshot":
        assert plan.snapshot_plan is not None
        assert (
            profile_name is not None
        )  # snapshot mode is SSH-only (checked at plan time)
        submitted = submit_via_snapshot(
            rt=rt,
            job=job,
            plan=plan.snapshot_plan,
            profile_name=profile_name,
            extra_sbatch_args=extra,
            inject_job_name=plan.inject_job_name,
            on_event=on_event,
        )
        return _result(submitted, "snapshot")

    # --- SSH transport: the plan already decided the route ---
    submission = plan.submission
    assert submission is not None  # every non-local, non-snapshot plan has one
    from srunx.ssh.core.config import ConfigManager

    profile = ConfigManager().get_profile(profile_name) if profile_name else None
    warnings = tuple(submission.warnings)
    for w in warnings:
        logger.warning("{}", w)

    if plan.route == "temp_upload":
        try:
            submitted = rt.job_ops.submit(
                job,
                submission_context=rt.submission_context,
                inject_job_name=plan.inject_job_name,
                extra_sbatch_args=extra,
            )
        except (SbatchSubmitError, SubmissionError) as exc:
            raise SbatchSubmissionError(_sbatch_failure(exc), exit_code=1) from exc
        return _result(submitted, "temp_upload", warnings=warnings)

    # IN_PLACE: hold the per-(profile, mount) lock across the entire sync +
    # sbatch handoff.
    assert submission.mount is not None
    assert submission.remote_script_path is not None
    assert profile_name is not None and profile is not None

    if not hasattr(rt.job_ops, "submit_remote_sbatch"):
        raise TransportError(
            "Current transport does not support in-place submission; "
            "re-run with --no-sync to force the legacy tmp-upload path."
        )

    # The try/except is split across the sync phase and the submit phase so a
    # sbatch failure can never wear an "rsync failed" message.
    stack = ExitStack()
    try:
        outcome = stack.enter_context(
            mount_sync_session(
                profile_name=profile_name,
                profile=profile,
                mount=submission.mount,
                config=plan.sync_config,
                sync_required=plan.sync_required,
                force_sync=plan.force_sync,
                verbose=verbose,
                assume_yes=assume_yes,
                # Per-script hash verification (#137 part 5): the local source
                # of truth for the file about to be ``sbatch``-ed. Gated
                # upstream by ``config.sync.verify_remote_hash``.
                verify_paths=(
                    [str(plan.script_path)] if plan.script_path is not None else None
                ),
            )
        )
    except SyncNotApprovedError:
        raise
    except SyncAbortedError as exc:
        raise SbatchSubmissionError(str(exc), exit_code=2) from exc
    except SyncLockTimeoutError as exc:
        raise SbatchSubmissionError(str(exc), exit_code=2) from exc
    except RuntimeError as exc:
        raise SbatchSubmissionError(f"rsync failed: {exc}", exit_code=2) from exc

    with stack:
        if outcome.performed and on_event is not None:
            on_event(
                SbatchEvent(
                    kind="sync",
                    message=f"Synced mount {submission.mount.name}",
                    mount=submission.mount.name,
                )
            )
        try:
            submitted = rt.job_ops.submit_remote_sbatch(
                submission.remote_script_path,
                submit_cwd=submission.submit_cwd,
                job_name=job.name if plan.inject_job_name else None,
                extra_sbatch_args=extra,
                callbacks_job=job,
            )
        except RuntimeError as exc:
            # In-place sbatch failure: surface the underlying message verbatim,
            # distinct from the "rsync failed" wrapper above.
            raise SbatchSubmissionError(_sbatch_failure(exc), exit_code=2) from exc

    # Re-mutate the original ShellJob so a caller reading the job it built
    # sees the post-submit state (the remote path that ran).
    if isinstance(job, ShellJob):
        job.script_path = submission.remote_script_path
    return _result(
        submitted,
        "in_place",
        synced_mount=submission.mount.name if outcome.performed else None,
        warnings=warnings,
    )


def _result(
    submitted: Any,
    route: Any,
    *,
    synced_mount: str | None = None,
    warnings: tuple[str, ...] = (),
) -> SubmitResult:
    return SubmitResult(
        job=submitted,
        job_id=str(submitted.job_id),
        name=submitted.name,
        route=route,
        synced_mount=synced_mount,
        warnings=warnings,
    )
