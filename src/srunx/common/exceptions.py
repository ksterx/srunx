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


class JobNotFoundError(Exception):
    """Job ID does not exist on the target SLURM cluster.

    Separate from :class:`TransportError` because 'missing job' is a
    user-level condition, not a transport failure.
    """


class SubmissionError(Exception):
    """sbatch invocation reached the cluster but returned non-zero.

    The sbatch process started (so transport succeeded) but sbatch
    itself rejected the script (syntax error, quota, etc.).
    """


# ---------------------------------------------------------------------------
# Remote sbatch outcome (typed so callers can tell "no job exists" from "a job
# may exist"). Both subclass RuntimeError so existing ``except RuntimeError``
# call sites keep working.
# ---------------------------------------------------------------------------


class SbatchSubmitError(RuntimeError):
    """Base class for a failed remote ``sbatch`` submission."""


class SbatchRejectedError(SbatchSubmitError):
    """Confirmed rejection: the command was never sent, or sbatch exited
    non-zero with a real exit status and printed no job id. No job exists."""


class SbatchIndeterminateError(SbatchSubmitError):
    """Outcome unknown: the channel was lost, the output was unparsable, or a
    job id appeared alongside a failure. A job may exist."""
