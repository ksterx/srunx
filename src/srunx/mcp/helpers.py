"""Shared helpers for MCP tool modules.

Response shape (``ok`` / ``err``), input validation (``validate_job_id`` /
``validate_partition``), output conversion (``job_to_dict``), and the
``python:`` prefix guard (``reject_python_prefix``) live here. Tool modules
under :mod:`srunx.mcp.tools` import these by name; tests patch the lookup
site inside the calling tool module rather than this module.

Transport selection (local vs SSH profile) is *not* here — it lives in
:mod:`srunx.mcp.transport`, which routes every cluster-acting tool through
the shared ``resolve_transport`` handle. There is no MCP-specific SSH client
factory; the former current-profile-forcing resolver was removed in favour
of the explicit ``transport`` argument.
"""

from __future__ import annotations

import os
import re
import subprocess
from typing import Any

from pydantic import ValidationError

from srunx.domain.job_ids import normalize_job_id

_SAFE_PARTITION = re.compile(r"^[a-zA-Z0-9_\-]+$")


def ok(data: Any = None, **kwargs: Any) -> dict[str, Any]:
    """Build a success response payload."""
    result: dict[str, Any] = {"success": True}
    if data is not None:
        result["data"] = data
    result.update(kwargs)
    return result


def err(message: str, *, code: str | None = None, **details: Any) -> dict[str, Any]:
    """Build an error response payload.

    ``code`` becomes ``error_code`` (a stable, machine-readable category) and
    each non-``None`` detail is added as a top-level key.
    """
    result: dict[str, Any] = {"success": False, "error": message}
    if code is not None:
        result["error_code"] = code
    result.update({k: v for k, v in details.items() if v is not None})
    return result


def unavailable(message: str, detail: str) -> dict[str, Any]:
    """The scheduler / accounting command could not give an answer.

    Never an empty success: callers must tell "nothing matched" from "could
    not ask".
    """
    return err(message, code="unavailable", detail=detail)


_SCHEDULER_BINARIES = frozenset(
    {"squeue", "sbatch", "scancel", "sinfo", "sacct", "scontrol", "srun"}
)


def _command_name(cmd: Any) -> str:
    """Executable name only: arguments could carry values worth keeping out."""
    first = cmd[0] if isinstance(cmd, (list, tuple)) and cmd else cmd
    return os.path.basename(str(first)) if first else "scheduler command"


def _first_line(text: Any) -> str:
    if isinstance(text, bytes):
        text = text.decode("utf-8", "replace")
    return str(text).strip()[:500] if text else ""


def _is_scheduler_binary(exc: OSError) -> bool:
    """A missing / unrunnable SLURM executable (not any file error)."""
    return bool(exc.filename) and _command_name(exc.filename) in _SCHEDULER_BINARIES


def _attach_error_codes() -> tuple[tuple[type[Exception], str], ...]:
    """Typed notification-attach failures and their ``error_code``."""
    from srunx.observability.notifications import attach as attach_mod

    return (
        (attach_mod.EndpointNotFoundError, "endpoint_not_found"),
        (attach_mod.EndpointDisabledError, "endpoint_disabled"),
        (attach_mod.InvalidPresetError, "invalid_preset"),
        (attach_mod.UnsupportedPresetError, "unsupported_preset"),
    )


def _validation_message(exc: ValidationError) -> str:
    """Pydantic errors as ``loc: msg`` lines, never the offending input."""
    lines = []
    for item in exc.errors(
        include_input=False, include_url=False, include_context=False
    ):
        loc = ".".join(str(part) for part in item["loc"])
        lines.append(f"{loc}: {item['msg']}" if loc else item["msg"])
    return f"{exc.title}: " + "; ".join(lines)


def _cause_of[E: BaseException](exc: BaseException, kind: type[E]) -> E | None:
    """*exc* or the first exception in its ``__cause__`` chain that is a *kind*."""
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        if isinstance(current, kind):
            return current
        seen.add(id(current))
        current = current.__cause__
    return None


def _caused_by(exc: BaseException, kind: type[BaseException]) -> bool:
    """Whether *exc* or an exception in its ``__cause__`` chain is a *kind*."""
    return _cause_of(exc, kind) is not None


def error_from_exception(exc: BaseException) -> dict[str, Any]:
    """Map an exception to a structured ``err`` payload.

    Order matters: subclasses are tested before their bases (for example
    ``SyncNotApprovedError`` and ``SyncLockTimeoutError`` before
    ``SyncAbortedError``, ``SnapshotValidationError`` before ``SnapshotError``).
    Anything unrecognised is ``internal_error``.
    """
    from srunx.common.exceptions import (
        JobAlreadyTerminalError,
        JobCancelRefusedError,
        JobNotFoundError,
        JobOutcomeUnknownError,
        SbatchIndeterminateError,
        SbatchSubmitError,
        SchedulerUnavailableError,
        SubmissionError,
        TransportConnectionError,
        TransportError,
        TransportTimeoutError,
        WorkflowValidationError,
    )
    from srunx.runtime.sbatch.errors import SbatchSubmissionError, SbatchUsageError
    from srunx.runtime.workflow.cancel import (
        RunAlreadyTerminalError,
        RunNotFoundError,
        RunTargetMismatchError,
    )
    from srunx.runtime.workflow.mounts import WorkflowMountError
    from srunx.slurm.logs import LogNotFoundError, LogUnreadableError
    from srunx.snapshot.errors import (
        SnapshotError,
        SnapshotNotFoundError,
        SnapshotSchedulerUnavailableError,
        SnapshotValidationError,
    )
    from srunx.sync.approval import SyncNotApprovedError
    from srunx.sync.lock import SyncLockTimeoutError
    from srunx.sync.service import SyncAbortedError

    if isinstance(exc, ValidationError):
        # ``str()`` would echo ``input_value`` (env values, container env, ...).
        return err(_validation_message(exc), code="usage_error")
    message = str(exc)
    hint = getattr(exc, "param_hint", None)
    if isinstance(exc, PythonPrefixError):
        return err(message, code="usage_error", path=exc.path)
    if isinstance(exc, (SbatchUsageError, WorkflowValidationError)):
        return err(message, code="usage_error", param=hint)
    if isinstance(exc, SyncNotApprovedError):
        return err(
            message,
            code="needs_approval",
            target={"cluster": exc.cluster, "local": exc.local, "remote": exc.remote},
        )
    if isinstance(exc, WorkflowMountError):
        cause = exc.__cause__
        if isinstance(cause, SyncLockTimeoutError):
            return err(message, code="lock_timeout", lock_path=str(cause.lock_path))
        return err(message, code="sync_failed")
    if isinstance(exc, SyncLockTimeoutError):
        return err(message, code="lock_timeout", lock_path=str(exc.lock_path))
    if isinstance(exc, SyncAbortedError):
        return err(message, code="sync_failed")
    if _caused_by(exc, SbatchIndeterminateError):
        # sbatch was sent but its answer was lost: a job may exist, so the
        # agent must look (squeue / list_jobs) before submitting again.
        return err(message, code="submit_failed", outcome_unknown=True)
    monitor_stopped = _cause_of(exc, JobOutcomeUnknownError)
    if monitor_stopped is not None:
        # Submitted, but its monitor stopped before it ended (#291): the job
        # may still run, so the agent must look before running it again.
        return err(
            message,
            code="submit_failed",
            outcome_unknown=True,
            job_id=monitor_stopped.job_id,
            cluster=monitor_stopped.cluster,
        )
    if isinstance(exc, SnapshotValidationError):
        return err(message, code="usage_error")
    if isinstance(exc, SnapshotNotFoundError):
        return err(message, code="not_found")
    if isinstance(exc, SnapshotSchedulerUnavailableError):
        return unavailable(message, exc.detail or message)
    if isinstance(exc, SnapshotError):
        return err(message, code="snapshot_failed")
    if isinstance(exc, (TransportTimeoutError, TransportConnectionError)):
        # The cluster could not be reached or stopped answering (#282), like a
        # local ``subprocess.TimeoutExpired`` below; asking again is safe. A
        # submission whose sbatch was already sent never lands here: it is
        # ``SbatchIndeterminateError`` (``outcome_unknown`` above).
        return unavailable(message, message)
    if isinstance(
        exc,
        (
            SbatchSubmissionError,
            SbatchSubmitError,
            SubmissionError,
            TransportError,
            JobCancelRefusedError,
        ),
    ):
        return err(message, code="submit_failed")
    if isinstance(exc, LogNotFoundError):
        return err(message, code="log_not_found", tried=list(exc.tried))
    if isinstance(exc, LogUnreadableError):
        return err(message, code="log_unreadable", path=exc.path)
    if isinstance(exc, (JobNotFoundError, RunNotFoundError)):
        return err(message, code="not_found")
    if isinstance(exc, RunAlreadyTerminalError):
        return err(message, code="already_terminal", status=exc.status)
    if isinstance(exc, JobAlreadyTerminalError):
        return err(message, code="already_terminal")
    if isinstance(exc, RunTargetMismatchError):
        return err(
            message,
            code="target_mismatch",
            expected=exc.expected,
            recorded=exc.recorded,
        )
    for attach_type, attach_code in _attach_error_codes():
        if isinstance(exc, attach_type):
            return err(message, code=attach_code)
    if isinstance(exc, SchedulerUnavailableError):
        return unavailable(message, exc.detail or message)
    if isinstance(exc, subprocess.CalledProcessError):
        return unavailable(
            f"{_command_name(exc.cmd)} failed (exit {exc.returncode})",
            _first_line(exc.stderr) or f"exit {exc.returncode}",
        )
    if isinstance(exc, subprocess.TimeoutExpired):
        return unavailable(f"{_command_name(exc.cmd)} timed out", f"{exc.timeout}s")
    if isinstance(exc, OSError) and _is_scheduler_binary(exc):
        return unavailable(
            f"{_command_name(exc.filename)} is not available",
            exc.strerror or type(exc).__name__,
        )
    if isinstance(exc, ValueError):  # includes TransportSelectionError
        return err(message, code="usage_error", param=hint)
    return err(message, code="internal_error")


def require_approved(
    cluster: str, local: str, remote: str, *, approve_new_target: bool
) -> None:
    """Refuse a first sync to an unapproved target; never prompts.

    MCP has no terminal to ask on, so unlike :func:`srunx.sync.approval.
    ensure_approved` this never reaches ``typer.confirm``: an unapproved target
    raises :class:`~srunx.sync.approval.SyncNotApprovedError` (``needs_approval``)
    unless the caller passed ``approve_new_target``, in which case the target is
    recorded as approved. Call it before anything is transferred.
    """
    from srunx.sync import approval

    if approval.is_approved(cluster, remote):
        return
    if approve_new_target:
        approval.approve(cluster, remote)
        return
    raise approval.SyncNotApprovedError(
        f"First sync to {cluster}:{remote} needs approval. "
        "Ask the user, then call again with approve_new_target=True.",
        cluster=cluster,
        local=local,
        remote=remote,
    )


def mount_busy(profile: str, mount: str) -> dict[str, Any] | None:
    """``mount_busy`` error when a background run in this server holds the mount.

    Checked before the per-mount flock is tried, so the caller fails at once
    instead of waiting for the lock timeout. ``held_by`` names the holder
    (``kind`` / ``run_id`` are ``null`` while it is still in its sync /
    pre-flight phase).
    """
    from srunx.runtime.workflow.background import REGISTRY

    owner = REGISTRY.holder_of(profile, mount)
    if owner is None:
        return None
    what = (
        f"{owner.kind} run {owner.run_id}"
        if owner.run_id is not None
        else f"a {owner.tool} call that is still syncing"
    )
    return err(
        f"Mount {mount!r} on {profile} is held by {what}. Wait for it to "
        "finish (get_workflow_run) or cancel it (cancel_workflow_run).",
        code="mount_busy",
        held_by=owner.to_dict(),
    )


def validate_job_id(job_id: str) -> str:
    """Validate a SLURM job ID: ``12345``, array task ``12345_1`` or range ``12345_[1-5]``."""
    try:
        return normalize_job_id(job_id)
    except ValueError:
        raise ValueError(
            f"Invalid job ID: {job_id!r}. Must be numeric, optionally with an "
            "array suffix (e.g. '12345', '12345_1')."
        ) from None


def validate_partition(partition: str) -> str:
    """Validate that ``partition`` contains only safe characters."""
    if not _SAFE_PARTITION.match(partition):
        raise ValueError(
            f"Invalid partition name: {partition!r}. "
            "Must contain only alphanumeric, underscore, or hyphen."
        )
    return partition


def job_to_dict(job: Any) -> dict[str, Any]:
    """Convert a BaseJob / Job / ShellJob to a JSON-serializable dict."""
    d: dict[str, Any] = {
        "name": job.name,
        "job_id": job.job_id,
        "status": job._status.value if hasattr(job, "_status") else "UNKNOWN",
    }
    for field in (
        "partition",
        "user",
        "elapsed_time",
        "nodes",
        "nodelist",
        "cpus",
        "gpus",
    ):
        val = getattr(job, field, None)
        if val is not None:
            d[field] = val
    if hasattr(job, "command"):
        cmd = job.command
        d["command"] = cmd if isinstance(cmd, str) else " ".join(cmd or [])
    if hasattr(job, "script_path"):
        d["script_path"] = job.script_path
    return d


class PythonPrefixError(ValueError):
    """A ``python:`` value was found where it is not allowed; ``path`` locates it."""

    def __init__(self, message: str, *, path: str) -> None:
        super().__init__(message)
        self.path = path


def reject_python_prefix(payload: Any, *, source: str) -> None:
    """Reject ``python:``-prefixed strings in MCP tool payloads.

    MCP is reachable by any Claude Code session so we apply the same
    security rule as the Web path. Raises :class:`PythonPrefixError` (a
    :class:`ValueError`) on the first violation; callers convert that to the
    tool's ``{"success": False}`` response shape.
    """
    from srunx.runtime.security import find_python_prefix

    violation = find_python_prefix(payload, source=source)
    if violation is not None:
        raise PythonPrefixError(
            f"{violation.source} at '{violation.path}' contains 'python:' "
            f"prefix which is not allowed: {violation.value!r}",
            path=violation.path,
        )


def reject_python_in_workflow(
    yaml_path: str,
    args: dict[str, Any] | None,
    sweep: dict[str, Any] | None,
) -> None:
    """Apply the ``python:`` guard to every place a workflow takes values from.

    ``WorkflowRunner.from_yaml`` merges and evaluates ``args`` at load time, and
    sweep matrix values become args of each cell, so all four sources are
    checked before anything is loaded: the YAML ``args``, the YAML
    ``sweep.matrix``, the tool's ``args`` and the tool's ``sweep.matrix``.
    A missing or malformed YAML file is left to downstream validation to report.
    """
    from pathlib import Path

    import yaml

    try:
        data = yaml.safe_load(Path(yaml_path).read_text())
    except Exception:  # noqa: BLE001 — reported by the loader
        data = None

    if isinstance(data, dict):
        yaml_sweep = data.get("sweep")
        reject_python_prefix(data.get("args"), source="YAML args")
        if isinstance(yaml_sweep, dict):
            reject_python_prefix(yaml_sweep.get("matrix"), source="YAML sweep.matrix")
    reject_python_prefix(args, source="args")
    if isinstance(sweep, dict):
        reject_python_prefix(sweep.get("matrix"), source="sweep.matrix")
