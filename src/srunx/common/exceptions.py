import re


class WorkflowError(Exception):
    """Base exception for workflow errors."""


class WorkflowValidationError(WorkflowError):
    """Exception raised when workflow validation fails."""


class WorkflowExecutionError(WorkflowError):
    """Exception raised when workflow execution fails."""


class SweepExecutionError(WorkflowError):
    """Exception raised when sweep materialize / execution fails at the orchestrator boundary."""


# ---------------------------------------------------------------------------
# Transport / job operation exceptions (introduced by CLI transport unification)
# ---------------------------------------------------------------------------


class TransportSelectionError(ValueError):
    """Invalid cluster selection (e.g. empty ``--cluster``, no cluster
    selected, or an unknown cluster).

    Raised by the transport resolver (:func:`srunx.transport.registry`)
    so the selection logic stays free of any CLI framework dependency.
    The CLI option layer translates this into ``typer.BadParameter``
    (forwarding :attr:`param_hint`); MCP catches it and renders ``err()``.

    Subclasses :class:`ValueError` so callers that only catch the broad
    builtin still behave sensibly.

    Attributes:
        param_hint: Which CLI flag(s) the error concerns (e.g.
            ``"--cluster"``). Carried so the CLI translator can
            reproduce the exact ``typer.BadParameter`` UX; ``None`` when
            no specific flag applies.
    """

    def __init__(self, message: str, *, param_hint: str | None = None) -> None:
        super().__init__(message)
        self.param_hint = param_hint


class TransportError(Exception):
    """Base class for transport-layer failures (local subprocess or SSH).

    Callers (CLI / poller) catch this to render a uniform user-facing
    error. Always attach a human-readable ``str(exc)`` summary.
    """


class TransportConnectionError(TransportError):
    """SSH connection failed or local sbatch binary unavailable."""


class SSHConnectError(TransportConnectionError, RuntimeError):
    """An SSH session could not be opened (or reopened).

    Also a :class:`RuntimeError`, which is what this failure was before it had
    a type, so existing ``except RuntimeError`` handlers keep catching it.
    """


class TransportAuthError(TransportError):
    """SSH authentication failed (wrong key, refused, etc.)."""


class TransportTimeoutError(TransportError):
    """SSH or scontrol / sbatch call exceeded its timeout."""


class RemoteCommandError(TransportError):
    """A remote command (e.g. ``scontrol show job``) returned non-zero.

    Distinct from :class:`SubmissionError` — used for read-path commands
    that are not ``sbatch`` itself.
    """


class SchedulerUnavailableError(RuntimeError):
    """The scheduler could not be asked (binary missing, controller down).

    Raised only by queries that opt in with ``strict=True``; it separates
    "no job matched" from "could not look". ``detail`` is the raw reason.
    """

    def __init__(self, message: str, *, detail: str = "") -> None:
        super().__init__(message)
        self.detail = detail


# Commands whose denial makes every capacity view (GPU / partition / node
# state) impossible: srunx reads cluster capacity only through ``sinfo``.
_CAPACITY_COMMANDS = frozenset({"sinfo"})


class SchedulerCommandDeniedError(SchedulerUnavailableError):
    """The cluster refuses to run a SLURM command for this user.

    For example ``/usr/bin/sinfo: Permission denied`` (the shell exits 126)
    or SLURM's own ``Access/permission denied``. Unlike a controller outage,
    retrying does not help. ``cluster`` may be filled in by the caller that
    knows the cluster name; the message is built from the current fields.
    """

    def __init__(
        self, command: str, *, cluster: str | None = None, detail: str = ""
    ) -> None:
        super().__init__(command, detail=detail)
        self.command = command
        self.cluster = cluster

    def __str__(self) -> str:
        where = f"cluster '{self.cluster}'" if self.cluster else "this cluster"
        message = f"'{self.command}' is denied to your user on {where}"
        if self.detail:
            message += f" ({self.detail})"
        message += "."
        if self.command in _CAPACITY_COMMANDS:
            message += (
                " GPU and partition views (gpus, sinfo, resource watches and"
                " reports) cannot work on this cluster;"
                " squeue- and sacct-based commands still work."
            )
        return message


def denied_reason(command: str, output: str, exit_code: int | None) -> str | None:
    """The line saying *command* was refused to the user, or ``None``.

    Any command counts as denied when its binary cannot be executed: exit
    126 from the shell, or a ``<command>: Permission denied`` line (e.g.
    ``/usr/bin/sinfo: Permission denied``). SLURM's ``Access/permission
    denied`` counts only for the capacity commands (``sinfo``): for others
    it is about one object, such as another user's job in ``scancel``, not
    about the command. Other ``Permission denied`` lines (e.g. a login
    profile sourcing an unreadable file) do not count either. Pass stdout
    and stderr together: a site wrapper may print its refusal on stdout.
    """
    if exit_code == 0:
        return None
    name = command.lower()
    # The executable itself: the command, or a path whose basename is it
    # (``/usr/bin/sinfo``), never ``check-sinfo`` or ``mysinfo``.
    binary_denied = re.compile(
        rf"(?:^|[\s/]){re.escape(name)}: permission denied", re.IGNORECASE
    )
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    for line in lines:
        if binary_denied.search(line) or (
            name in _CAPACITY_COMMANDS and "access/permission denied" in line.lower()
        ):
            return line[:300]
    if exit_code == 126:
        return lines[-1][:300] if lines else "exit 126 (command not executable)"
    return None


class JobNotFoundError(Exception):
    """Job ID does not exist on the target SLURM cluster.

    Separate from :class:`TransportError` because 'missing job' is a
    user-level condition, not a transport failure.
    """


class JobOutcomeUnknownError(RuntimeError):
    """A submitted job's monitor stopped before the job ended.

    The job has an id (``job_id``) and may still be queued or running, so it
    must not be submitted again: the workflow runner fails the job without a
    retry and without cancelling it (#291). Raised for a monitor timeout
    (``SRUNX_SSH_MONITOR_TIMEOUT``) and for a status query that failed with
    anything other than a :class:`TransportError` (which is only a missed
    poll). ``cluster`` names the cluster that holds the job when known, so
    the hint can target it rather than the default cluster. A
    :class:`RuntimeError` like the failures it used to be.
    """

    def __init__(
        self, message: str, *, job_id: str, cluster: str | None = None
    ) -> None:
        super().__init__(message)
        self.job_id = job_id
        self.cluster = cluster


class QueryEnvironmentError(RuntimeError):
    """srunx could not prepare the environment of a SLURM state query.

    Before ``squeue`` / ``sacct`` run, srunx unsets every inherited
    ``SQUEUE_*`` / ``SACCT_*`` variable (they filter the rows). One that is
    read-only in the cluster's login environment (``variable``) stops the
    command before it runs, so its silence is no answer about the job, never
    "job not found" (#291). Not a :class:`TransportError`: polling again
    cannot help, so a job monitor ends with :class:`JobOutcomeUnknownError`.
    """

    def __init__(self, variable: str) -> None:
        super().__init__(
            f"cannot query SLURM job states: {variable} is read-only in the "
            "cluster's login environment, so srunx cannot unset it before "
            "squeue / sacct run (it would filter their rows); remove the "
            "readonly setting from the login files"
        )
        self.variable = variable


class AmbiguousQueryClustersError(QueryEnvironmentError):
    """``SLURM_CLUSTERS`` names several clusters (a ``,`` or ``all``) where a
    job monitor asks ``squeue``.

    ``squeue --noheader`` then prints rows of every listed cluster with
    nothing saying which cluster a row is from, so a row with the job's id
    may be another cluster's job, and no row is no answer either (#299).
    The variable does not change while the job runs, so polling again cannot
    help. ``value`` is the variable's value as the shell running squeue saw it.
    """

    def __init__(self, value: str) -> None:
        RuntimeError.__init__(
            self,
            f"cannot query SLURM job states: SLURM_CLUSTERS={value!r} names "
            "several clusters, so squeue's rows cannot be told apart by "
            "cluster; set it to the one cluster the job runs on, or unset it, "
            "where srunx runs squeue (on an SSH cluster: the login profile)",
        )
        self.variable = "SLURM_CLUSTERS"
        self.value = value


class JobAlreadyTerminalError(Exception):
    """A cancel found the job already completing or completed (scancel's
    ``Job/step already completing or completed``)."""


class JobCancelRefusedError(Exception):
    """The cancel was refused: by scancel for a reason other than the job
    having ended (for example ``Access/permission denied``, another user's
    job), or by srunx before scancel ran (:class:`AmbiguousClustersError`)."""


class AmbiguousClustersError(JobCancelRefusedError):
    """srunx did not run scancel: ``SLURM_CLUSTERS`` names several clusters.

    scancel would act on each of them, and the cluster that holds the job
    (where sbatch put it) cannot be known. ``value`` is the variable's value
    when srunx could read it (``None`` on an SSH cluster).
    """

    def __init__(self, value: str | None = None) -> None:
        shown = f"={value!r}" if value is not None else ""
        super().__init__(
            f"SLURM_CLUSTERS{shown} names several clusters, so scancel would "
            "act on each of them and the job's cluster is unknown; nothing was "
            "cancelled. Set it to the one cluster the jobs run on, or unset it, "
            "where srunx runs scancel (on an SSH cluster: the login profile)."
        )
        self.value = value


class SubmissionError(Exception):
    """sbatch invocation reached the cluster but returned non-zero.

    The sbatch process started (so transport succeeded) but sbatch
    itself rejected the script (syntax error, quota, etc.).
    """


# ---------------------------------------------------------------------------
# sbatch outcome (typed so callers can tell "no job exists" from "a job may
# exist"). Both subclass RuntimeError so existing ``except RuntimeError`` call
# sites keep working. The SSH paths raise both; the local client raises
# ``SbatchIndeterminateError`` and keeps ``subprocess.CalledProcessError`` for
# a rejection (see ``srunx.common.sbatch_answer``).
# ---------------------------------------------------------------------------


class SbatchSubmitError(RuntimeError):
    """Base class for a failed ``sbatch`` submission."""


class SbatchRejectedError(SbatchSubmitError):
    """Confirmed rejection: the command was never sent, or sbatch exited
    non-zero with a real exit status and printed no job id. No job exists."""


class SbatchIndeterminateError(SbatchSubmitError):
    """Outcome unknown: the answer was lost, sbatch was killed by a signal,
    exited 0 without a job id, or lost contact with the controller after
    sending the job. A job may exist."""
