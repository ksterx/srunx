"""When a monitored job has ended: the shared rule of the workflow monitors.

The workflow monitors (SSH client, pooled SSH executor, local client) poll a
submitted job until it ends. The runner then records the end and may retry a
failed job, which submits it again, so calling a still-running job ended runs
it twice. Only the controller can say a job left the queue: ``squeue`` lists
every unfinished job, while ``sacct`` (the accounting DB) lags it and, for a
job Slurm requeued under the same id, still shows the finished run (#299).

So :class:`EndWatch` judges one :class:`~srunx.slurm.protocols.QueueAnswer`
per poll:

* ``squeue`` did not answer: no end, whatever ``sacct`` or ``scontrol``
  said; the monitor keeps polling and warns at most every 5 minutes. A
  :class:`~srunx.common.exceptions.QueryEnvironmentError` (a read-only
  ``SQUEUE_*`` / ``SACCT_*`` variable, ``SLURM_CLUSTERS`` naming several
  clusters) or a
  :class:`~srunx.common.exceptions.SchedulerCommandDeniedError` (the
  cluster refuses ``squeue`` to the user) is raised instead: no later poll
  can answer either.
* ``squeue`` answered: a state from its rows, or from ``sacct`` /
  ``scontrol`` for a job it no longer lists, is the job's state; an end
  state (:data:`END_STATES`) ends the monitor.
* ``squeue`` and ``sacct`` answered and no command knows the job (no row
  or record in ``squeue``, ``sacct`` or ``scontrol``): it keeps polling for
  :data:`NOT_FOUND_AFTER` seconds, then answers ``NOT_FOUND``. While
  ``sacct`` cannot be asked, that wait does not run (a finished job may have
  no state anywhere else); it starts again once ``sacct`` answers. That
  pause is bounded: a job missing for :data:`NOT_FOUND_WITHOUT_ACCOUNTING`
  seconds since the first poll that missed it is ``NOT_FOUND`` even while
  ``sacct`` keeps failing. A cluster without accounting (``sacct``:
  ``Slurm accounting storage is disabled``) never pauses it: ``sacct``
  cannot answer there later either.

:func:`poll_until_terminal` is the polling loop, :func:`end_status` maps the
end state onto the recorded :class:`~srunx.domain.JobStatus`.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import TYPE_CHECKING

from srunx.common.exceptions import QueryEnvironmentError, SchedulerCommandDeniedError
from srunx.common.logging import get_logger
from srunx.domain import JobStatus
from srunx.slurm.parsing import accounting_disabled
from srunx.slurm.states import SLURM_TERMINAL_JOB_STATES

if TYPE_CHECKING:
    from srunx.runtime.workflow.control import RunControl
    from srunx.slurm.protocols import QueueAnswer

logger = get_logger(__name__)

#: Seconds between two status polls of a job being monitored to completion.
MONITOR_POLL_INTERVAL: float = 10

#: States that end the monitor: every SLURM end state srunx knows
#: (:data:`~srunx.slurm.states.SLURM_TERMINAL_JOB_STATES`) and ``NOT_FOUND``.
#: ``SPECIAL_EXIT``, ``RESV_DEL_HOLD``, ``REVOKED`` and the requeue states
#: are not in it: the job can run again.
END_STATES: frozenset[str] = SLURM_TERMINAL_JOB_STATES | frozenset({"NOT_FOUND"})

#: End states srunx has no :class:`~srunx.domain.JobStatus` for. Each means
#: the job failed, so it is recorded ``FAILED`` and the runner retries it
#: like any failed job (#291).
FAILED_END_STATES: frozenset[str] = frozenset(
    {"NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "BOOT_FAIL", "DEADLINE"}
)

#: Seconds a job may be unknown to ``squeue``, ``sacct`` and ``scontrol``
#: (while ``squeue`` and ``sacct`` answer) before the monitor gives up with
#: ``NOT_FOUND``.
NOT_FOUND_AFTER = 300.0

#: Seconds a job may be missing from every answer while ``sacct`` cannot be
#: asked before the monitor gives up with ``NOT_FOUND`` anyway: without it,
#: a monitor where ``sacct`` always fails (slurmdbd gone) never ended.
NOT_FOUND_WITHOUT_ACCOUNTING = 3600.0

#: Seconds between repeated warnings of one kind about one monitored job.
WARN_INTERVAL = 300.0


class EndWatch:
    """Judges one job's :class:`~srunx.slurm.protocols.QueueAnswer` per poll.

    :meth:`judge` returns the state to report: an end state (in
    :data:`END_STATES`) when the job has ended, a non-terminal state while it
    may run, ``None`` when this poll says nothing about it. It keeps the time
    the job was first missing from every answer and when each warning was
    last logged, so use one instance per monitored job.
    """

    def __init__(
        self, job_id: str, *, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self.job_id = job_id
        self._clock = clock
        self._missing_since: float | None = None
        # The first poll since the job was last seen that missed it; unlike
        # ``_missing_since`` not reset while sacct cannot be asked.
        self._absent_since: float | None = None
        self._warned_at: dict[str, float] = {}

    def judge(self, answer: QueueAnswer) -> str | None:
        """The job's state from *answer* (see the class docstring).

        Raises:
            QueryEnvironmentError: ``squeue`` could not run in the cluster's
                environment and no later poll can change that.
            SchedulerCommandDeniedError: the cluster refuses ``squeue`` to
                this user.
        """
        if not answer.squeue_answered:
            if isinstance(
                answer.squeue_error,
                QueryEnvironmentError | SchedulerCommandDeniedError,
            ):
                raise answer.squeue_error
            self._warn(
                "unanswered",
                "squeue did not answer about job {} ({}); an accounting state "
                "is not trusted without it, so the job is still monitored and "
                "not resubmitted",
                answer.squeue_error,
            )
            return None
        snapshot = answer.states.get(self.job_id)
        if snapshot is None or self.job_id in answer.unseen:
            return self._missing(answer)
        self._missing_since = None
        self._absent_since = None
        if snapshot.status == "UNKNOWN":
            if self.job_id in answer.behind:
                self._warn(
                    "behind",
                    "Job {} left the queue, but accounting has not recorded "
                    "its end yet ({}); still monitoring",
                    answer.accounting_error or "sacct still calls it unfinished",
                )
            else:
                self._warn(
                    "unreadable",
                    "The state of job {} could not be read ({}); still "
                    "monitoring, the job is not resubmitted",
                    answer.accounting_error or "an unreadable or array row",
                )
        return snapshot.status

    def _missing(self, answer: QueueAnswer) -> str | None:
        """No command knows the job: ``NOT_FOUND`` once that has lasted
        :data:`NOT_FOUND_AFTER` seconds with ``sacct`` answering, or
        :data:`NOT_FOUND_WITHOUT_ACCOUNTING` seconds in all."""
        now = self._clock()
        if self._absent_since is None:
            self._absent_since = now
        error = answer.accounting_error
        if error is not None and not accounting_disabled(error):
            self._missing_since = None
            if now - self._absent_since >= NOT_FOUND_WITHOUT_ACCOUNTING:
                logger.warning(
                    "Job {} has not been in the queue for {:.0f} minutes and "
                    "sacct could not be asked all that time ({}); giving up "
                    "on its end state",
                    self.job_id,
                    NOT_FOUND_WITHOUT_ACCOUNTING / 60,
                    error,
                )
                return "NOT_FOUND"
            self._warn(
                "accounting",
                "Job {} is not in the queue and sacct could not be asked "
                "({}); still monitoring, the job is not resubmitted",
                error,
            )
            return None
        if self._missing_since is None:
            self._missing_since = now
        if now - self._missing_since >= NOT_FOUND_AFTER:
            return "NOT_FOUND"
        return None

    def _warn(self, kind: str, message: str, detail: object) -> None:
        now = self._clock()
        last = self._warned_at.get(kind)
        if last is not None and now - last < WARN_INTERVAL:
            return
        self._warned_at[kind] = now
        logger.warning(message, self.job_id, detail)


def end_status(state: str, *, job_id: str, job_name: str | None = None) -> JobStatus:
    """The :class:`~srunx.domain.JobStatus` recorded for end *state*.

    ``NOT_FOUND`` (no command knew the job for :data:`NOT_FOUND_AFTER`
    seconds; it most likely ran) and a state srunx does not know are
    ``UNKNOWN`` with a warning, so the runner neither calls the job
    successful nor retries it; :data:`FAILED_END_STATES` are ``FAILED``.
    """
    label = f"Job {job_id}" + (f" ({job_name!r})" if job_name else "")
    if state == "NOT_FOUND":
        logger.warning(
            "{} disappeared from squeue, sacct and scontrol before its end "
            "state could be confirmed; recording UNKNOWN",
            label,
        )
        return JobStatus.UNKNOWN
    if state in FAILED_END_STATES:
        return JobStatus.FAILED
    try:
        return JobStatus(state)
    except ValueError:
        logger.warning(
            "{} returned unrecognised SLURM state {!r}; recording UNKNOWN",
            label,
            state,
        )
        return JobStatus.UNKNOWN


def poll_until_terminal(
    job_id: str,
    get_status: Callable[[str], str | None],
    *,
    poll_interval: float | None = None,
    timeout: float | None = -1.0,
    control: RunControl | None = None,
    cluster: str | None = None,
) -> str:
    """Poll *get_status* until *job_id* reaches an end state (:data:`END_STATES`).

    Returns the raw SLURM state string (e.g. ``"COMPLETED"``).
    *get_status* returning ``None`` means "no answer this round" (the
    pooled executor could not get a client in time, or :class:`EndWatch`
    has no answer); the loop then waits for the next poll instead of failing
    the still-running job. A :class:`~srunx.common.exceptions.TransportError`
    from *get_status* (the cluster stopped answering, or the reconnect
    failed) counts the same way: the job is already on the cluster, and
    ending the monitor would let the workflow runner resubmit it (#282). It
    is logged as a warning at most once per :data:`WARN_INTERVAL` while it
    lasts.

    Any other exception from *get_status* ends the monitor as a
    :class:`~srunx.common.exceptions.JobOutcomeUnknownError` naming
    *job_id* and *cluster* (the cluster holding the job, when known;
    chained to the original): the job may still run, so the runner fails
    it without resubmitting it (#291).

    ``poll_interval`` defaults to :data:`MONITOR_POLL_INTERVAL`.
    ``timeout`` caps the total wait (wall-clock seconds); on expiry raises
    :class:`~srunx.slurm.clients._ssh_types.SSHMonitorTimeoutError` (a
    ``JobOutcomeUnknownError``), so the sweep orchestrator's cell-failure
    path records the cell as failed and the runner does not resubmit the
    job. ``None`` waits indefinitely. The ``-1.0`` default means
    "unspecified": ``SRUNX_SSH_MONITOR_TIMEOUT`` (seconds; ``""`` or unset
    means no timeout) then applies, so ops can bound hung jobs cluster-wide
    without a code change.

    With a ``control``, a cancel wakes the poll sleep at once and raises
    :class:`~srunx.runtime.workflow.control.WorkflowCancelled`, so the
    run releases its locks instead of waiting for the job.
    """
    from srunx.common.exceptions import JobOutcomeUnknownError, TransportError

    if poll_interval is None:
        poll_interval = MONITOR_POLL_INTERVAL
    effective_timeout: float | None
    if timeout is not None and timeout < 0:
        from srunx.slurm.clients._ssh_types import _resolve_monitor_timeout_default

        effective_timeout = _resolve_monitor_timeout_default()
    else:
        effective_timeout = timeout

    start = time.monotonic()
    outage_since: float | None = None
    last_warned = 0.0
    while True:
        try:
            status = get_status(job_id)
        except TransportError as exc:
            status = None
            now = time.monotonic()
            if outage_since is None or now - last_warned >= WARN_INTERVAL:
                logger.warning(
                    "No answer about job {} from the cluster ({}); still "
                    "monitoring, the job is not resubmitted",
                    job_id,
                    exc,
                )
                last_warned = now
            if outage_since is None:
                outage_since = now
        except Exception as exc:
            raise JobOutcomeUnknownError(
                f"Stopped monitoring job {job_id} before it ended: {exc}",
                job_id=job_id,
                cluster=cluster,
            ) from exc
        else:
            if outage_since is not None:
                logger.info(
                    "The cluster answers about job {} again after {:.0f} s",
                    job_id,
                    time.monotonic() - outage_since,
                )
                outage_since = None
        if status is not None and status in END_STATES:
            return status
        if effective_timeout is not None and (
            time.monotonic() - start >= effective_timeout
        ):
            from srunx.slurm.clients._ssh_types import SSHMonitorTimeoutError

            raise SSHMonitorTimeoutError(
                f"Timed out after {effective_timeout:.1f}s waiting for "
                f"job {job_id} to reach a terminal state (last status: "
                f"{status!r})",
                job_id=job_id,
                cluster=cluster,
            )
        if control is None:
            time.sleep(poll_interval)
        elif control.wait(poll_interval):
            from srunx.runtime.workflow.control import WorkflowCancelled

            raise WorkflowCancelled(
                f"stopped monitoring job {job_id}: the run was cancelled"
            )
