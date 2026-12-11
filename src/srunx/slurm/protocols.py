"""Unified SLURM client protocol.

Defines the interface that both the local :class:`LocalClient` and the
``SlurmSSHClient`` implement, so that notification pollers and other
downstream consumers can target either transparently.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from pydantic import BaseModel, Field

if TYPE_CHECKING:
    from srunx.domain import BaseJob, RunnableJobType
    from srunx.runtime.rendering import SubmissionRenderContext
    from srunx.runtime.workflow.control import RunControl
    from srunx.slurm.scancel import ScancelResult


class JobSnapshot(BaseModel):
    """Point-in-time snapshot of a SLURM job's status.

    Produced from ``squeue`` output for active jobs and ``sacct`` output
    for jobs that have already left the queue.
    """

    status: str  # may be ``"UNKNOWN"`` (non-terminal) when state cannot be read
    name: str | None = None
    exit_code: str | None = None  # ``"<code>:<signal>"`` from sacct
    reason: str | None = None  # squeue ``%r`` (pending / failure reason)
    started_at: datetime | None = None
    completed_at: datetime | None = None
    duration_secs: int | None = None
    nodelist: str | None = None
    # True for an aggregate range row such as ``123_[1-5]``; such a row never
    # decides the terminal state of a single task id.
    is_array_range: bool = False


@dataclass(frozen=True)
class QueueAnswer:
    """What one batched job-state query learned, and from which command.

    ``states`` is exactly what ``queue_by_ids`` returns. The other fields
    say how far it can be trusted (#299): only ``squeue`` (the controller)
    can say a job is gone from the queue, so a caller deciding that a job
    ended needs ``squeue_answered``, and an answer in ``from_accounting``
    (``sacct``'s rows) without it may be a requeued job's finished run.
    """

    states: dict[str, JobSnapshot]
    squeue_answered: bool
    """``squeue`` finished and listed every queued job asked for: exit 0, or
    ``Invalid job id`` when asked for one id (over SSH also the answer
    marker before its rows and, for an own-cluster query, the line with its
    exit status after them)."""
    squeue_error: Exception | None
    """Why ``squeue`` did not answer (``None`` when it did). A
    :class:`~srunx.common.exceptions.QueryEnvironmentError` (read-only
    ``SQUEUE_*`` / ``SACCT_*`` variable, ``SLURM_CLUSTERS`` naming several
    clusters) is kept as such: no query can answer in that environment."""
    from_accounting: frozenset[str]
    """Ids whose answer came from ``sacct``'s rows (an array parent folded
    from them too), not from ``squeue`` or ``scontrol``."""
    behind: frozenset[str] = field(default_factory=frozenset)
    """Ids ``squeue`` does not list while ``sacct`` still calls them
    unfinished (#297): shown ``UNKNOWN``, accounting has not recorded the
    end yet."""
    accounting_error: str | None = None
    """Why ``sacct`` could not answer, when it was asked and did not."""
    unseen: frozenset[str] = field(default_factory=frozenset)
    """Requested ids no command had a row or record for. ``states`` may
    still answer one (``UNKNOWN`` for an id srunx recorded as an array:
    "not found" is never an end for the other callers), so a caller that
    gives up on jobs nobody knows reads this, not ``states``."""


class LogChunk(BaseModel):
    """Incremental log tail chunk returned by ``tail_log_incremental``.

    Field names match the WebUI ``/api/jobs/{id}/logs`` wire shape so the
    Protocol, the WebUI router, and the CLI all speak the same vocabulary.
    """

    stdout: str
    stderr: str
    stdout_offset: int = Field(ge=0)
    stderr_offset: int = Field(ge=0)
    # A log was shorter than its offset (rewritten, e.g. by a requeued job),
    # so it was read again from the start, as ``tail -f`` does.
    restarted: bool = False


@runtime_checkable
class JobOperations(Protocol):
    """CLI-facing job operations. Pure functions, no side-effects.

    Implementations must be thread-safe for the read paths (``status`` /
    ``queue`` / ``tail_log_incremental``) because CLI ``--follow`` loops
    and polling wrappers may call them concurrently.
    """

    def submit(
        self,
        job: RunnableJobType,
        *,
        submission_context: SubmissionRenderContext | None = None,
        inject_job_name: bool = True,
        extra_sbatch_args: list[str] | None = None,
    ) -> RunnableJobType:
        """Submit *job* to SLURM and return the populated job object.

        The returned object MUST have ``job_id`` set. DB recording (via
        ``record_submission_from_job``) is the implementation's
        responsibility; callers must not record again.

        ``submission_context`` carries mount / default-path metadata that
        SSH-backed implementations apply via
        :func:`srunx.runtime.rendering.normalize_job_for_submission` before
        rendering the SLURM script, so CLI-supplied absolute ``work_dir``
        / ``log_dir`` paths get rewritten to the remote-mount equivalents.
        Local implementations accept the kwarg for Protocol conformance
        but ignore it (local submission never performs mount translation).

        ``inject_job_name`` controls whether the job's name is placed on
        the ``sbatch`` command line as ``--job-name`` (which would override
        a script's own ``#SBATCH --job-name``). The CLI passes ``False``
        when the user did not explicitly type ``-J`` on a positional
        script, so the script's directive wins. Defaults to ``True`` so
        workflow / Web / MCP callers keep naming their jobs. Local
        implementations accept it for conformance and ignore it (the local
        path never injects ``--job-name``).

        ``extra_sbatch_args`` are appended to the final ``sbatch`` command
        line, in the order given, after any srunx-automatic flags
        (``--parsable`` / ``--export=ALL`` / etc.) and before the script
        path. Each element MUST be a single token (e.g. ``"--time=5:00"``
        or ``"--array=1-10"``) — implementations do not re-split them.
        Because ``sbatch`` lets a later occurrence of an option win, a
        user-supplied value here overrides srunx's own automatic flags
        and any ``#SBATCH`` directive in the script, matching real
        ``sbatch``'s precedence.
        """
        ...

    def submit_remote_sbatch(
        self,
        remote_path: str,
        *,
        submit_cwd: str | None = None,
        job_name: str | None = None,
        dependency: str | None = None,
        extra_sbatch_args: list[str] | None = None,
        callbacks_job: RunnableJobType | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> RunnableJobType:
        """Submit a script that already exists on the remote cluster.

        Distinct from :meth:`submit` because the bytes the cluster
        executes are *user-managed* (typically a synced mount file) —
        no template render, no SFTP-upload to ``$SRUNX_TEMP_DIR``,
        no ``-o $SLURM_LOG_DIR/%x_%j.log`` injection. The user's own
        ``#SBATCH`` directives win.

        ``submit_cwd`` is the remote directory ``sbatch`` runs from;
        SSH sessions otherwise default to ``$HOME`` and relative
        paths inside the script (``#SBATCH --output=./logs/%j.out``)
        would resolve there instead of the mount.

        ``extra_sbatch_args`` are appended to the sbatch command line
        verbatim, so callers can forward CLI-side flags like
        ``-N 4`` / ``--mem=32GB`` without modifying the on-disk
        script. SLURM treats command-line flags as overrides of
        ``#SBATCH`` directives, matching real ``sbatch``'s precedence.

        ``callbacks_job`` is the in-memory :class:`Job` /
        :class:`ShellJob` the caller wants the implementation to fire
        ``Callback.on_job_submitted`` against. Implementations MUST
        record the submission in the state DB and fire callbacks
        before returning, the same as :meth:`submit`. Callers must
        not double-record.
        """
        ...

    def cancel(self, job_id: str) -> None:
        """Cancel *job_id*: :meth:`cancel_many` for one id.

        Returns only when scancel confirmed the cancel. ``ValueError`` for an
        id scancel cannot take (before any scheduler call); otherwise
        :func:`srunx.slurm.scancel.raise_unless_cancelled` raises
        :class:`JobNotFoundError` (unknown id), ``JobAlreadyTerminalError``,
        ``JobCancelRefusedError`` or ``SchedulerUnavailableError`` (nothing
        confirmed). Transport failures raise ``TransportError`` subclasses.
        """
        ...

    def cancel_many(
        self,
        job_ids: Sequence[str],
        *,
        name: str | None = None,
        state: str | None = None,
    ) -> ScancelResult:
        """Cancel *job_ids* and/or the caller's jobs matching ``--name`` / ``--state``.

        One native ``scancel -v`` call; the result holds one outcome per id
        (``cancelled`` / ``not_found`` / ``refused`` / ``unknown``, see
        :mod:`srunx.slurm.scancel`) and never raises for scancel's own answer.
        Filters always carry ``--user=<uid of the account scancel runs as>``.
        Transport failures raise
        :class:`~srunx.common.exceptions.TransportError` subclasses.
        """
        ...

    def status(self, job_id: str) -> BaseJob:
        """Return a snapshot of *job_id*'s current status.

        Raises :class:`JobNotFoundError` if unknown. The returned ``BaseJob``
        MUST NOT trigger lazy refresh on attribute access (callers may
        touch ``.status`` after the transport context is closed).
        """
        ...

    def queue(self, user: str | None = None, me: bool = False) -> list[BaseJob]:
        """List active jobs.

        ``user=None`` means "all users", matching native SLURM
        ``squeue`` semantics. Pass a username to filter, or ``me=True`` to
        use native scheduler-side current-user filtering. Empty list
        if there are no active jobs; never raises.
        """
        ...

    def tail_log_incremental(
        self,
        job_id: str,
        stdout_offset: int = 0,
        stderr_offset: int = 0,
        last_n: int | None = None,
        job_name: str | None = None,
    ) -> LogChunk:
        """Return new log content since *stdout_offset* / *stderr_offset*.

        For ``follow`` behaviour, callers poll this method with the
        returned offsets. The Protocol itself never blocks.

        ``last_n`` is an optimization hint for the *initial* read: when
        both offsets are 0 and ``last_n`` is given, implementations
        should return only the last N lines of the log and set the
        returned offsets to the current file size, so subsequent calls
        poll from the tail. When offsets are non-zero, ``last_n`` is
        ignored (explicit offsets win — they mean "I've already read up
        to this point"). The SSH implementation uses this to avoid
        downloading a multi-GB log on startup when the user only asked
        for the last N lines.

        ``job_name`` helps the filename-pattern fallback. Both built-in
        implementations find the log through :mod:`srunx.slurm.logs` and
        raise its ``LogNotFoundError`` / ``LogUnreadableError``.
        """
        ...


@runtime_checkable
class Client(Protocol):
    """Abstract interface for batch-querying SLURM job state.

    Implementations must be safe to call from a background thread (the
    notification poller wraps invocations in ``anyio.to_thread.run_sync``).
    """

    def queue_by_ids(self, job_ids: list[str]) -> dict[str, JobSnapshot]:
        """Return a mapping of ``job_id`` to :class:`JobSnapshot`.

        Active jobs are looked up via ``squeue``; jobs that are no longer
        in the queue fall back to ``sacct``. Jobs that cannot be found in
        either source are omitted from the returned dict. An empty
        ``job_ids`` list yields an empty dict. When ``squeue`` answered, the
        built-in clients answer ``UNKNOWN`` for a job it did not list while
        ``sacct`` still calls it unfinished (accounting has not recorded its
        end yet).

        The built-in clients also accept ``strict=True`` (not part of this
        protocol, so stub clients stay valid): it raises
        :class:`~srunx.common.exceptions.SchedulerUnavailableError` when the
        scheduler could not be asked at all, instead of omitting every job.
        """
        ...


def parse_slurm_datetime(value: str | None) -> datetime | None:
    """Parse a SLURM-formatted timestamp.

    SLURM emits timestamps like ``2026-04-18T10:00:00``. ``"N/A"``,
    ``"Unknown"``, empty strings, and parse failures all return ``None``.
    """
    if not value:
        return None
    cleaned = value.strip()
    if not cleaned or cleaned in {"N/A", "Unknown", "None"}:
        return None
    try:
        return datetime.fromisoformat(cleaned)
    except ValueError:
        return None


def parse_slurm_duration(value: str | None) -> int | None:
    """Parse a SLURM elapsed-time string into integer seconds.

    Accepts ``DD-HH:MM:SS``, ``HH:MM:SS``, and ``MM:SS`` formats. Returns
    ``None`` if the value is missing or unparseable.
    """
    if not value:
        return None
    cleaned = value.strip()
    if not cleaned or cleaned in {"N/A", "Unknown"}:
        return None

    days = 0
    if "-" in cleaned:
        days_str, cleaned = cleaned.split("-", 1)
        try:
            days = int(days_str)
        except ValueError:
            return None

    parts = cleaned.split(":")
    try:
        nums = [int(p) for p in parts]
    except ValueError:
        return None

    if len(nums) == 3:
        hours, minutes, seconds = nums
    elif len(nums) == 2:
        hours = 0
        minutes, seconds = nums
    else:
        return None

    return days * 86400 + hours * 3600 + minutes * 60 + seconds


@runtime_checkable
class WorkflowJobExecutor(Protocol):
    """SLURM job execution interface used by :class:`WorkflowRunner`.

    Narrower than :class:`Client`; focused on the single-job
    submit + monitor cycle that the runner needs. The poller-facing
    batch-query interface stays in :class:`Client` so the
    two concerns stay independently substitutable (ISP).
    """

    def run(
        self,
        job: RunnableJobType,
        *,
        workflow_name: str | None = None,
        workflow_run_id: int | None = None,
        submission_context: SubmissionRenderContext | None = None,
        control: RunControl | None = None,
    ) -> RunnableJobType:
        """Submit *job* to SLURM and block until it reaches a terminal status.

        ``submission_context`` carries mount / default-path metadata that
        SSH-backed executors need to translate local ``work_dir`` / ``log_dir``
        values into their remote equivalents before rendering the SLURM
        script. Local executors (e.g. :class:`srunx.slurm.local.LocalClient`)
        accept the kwarg for protocol conformance but ignore it — local
        submission does not perform mount translation.

        ``control`` (optional) makes the run cancellable: ``sbatch``, the DB
        record and ``control.record_submitted`` happen inside
        ``control.submission()``, and monitoring raises
        :class:`~srunx.runtime.workflow.control.WorkflowCancelled` within one
        poll interval of a cancel. Callers pass it only when they have one,
        so executors without the parameter keep working.

        Monitoring that stops before a terminal state once the job has an id
        raises :class:`~srunx.common.exceptions.JobOutcomeUnknownError`: the
        job may still run, so the runner never retries it (#291).
        """
        ...

    def get_job_output_detailed(
        self,
        job_id: int | str,
        job_name: str | None = None,
        skip_content: bool = False,
    ) -> dict[str, str | list[str] | None]:
        """Return log-file metadata (and optionally content) for *job_id*."""
        ...


WorkflowJobExecutorFactory = Callable[[], AbstractContextManager["WorkflowJobExecutor"]]
"""Context-manager factory for leasing a workflow executor.

Intended usage::

    with executor_factory() as executor:
        executor.run(job, workflow_run_id=...)

Implementations:

- Local: returns ``nullcontext(LocalClient())`` — singleton reuse, no teardown.
- SSH pool: returns an executor backed by a bounded pool of
  ``SlurmSSHClient`` clones; it checks a client out per remote operation,
  so concurrent sweep cells neither serialize through one SSH connection
  nor hold one while a job is monitored.
"""
