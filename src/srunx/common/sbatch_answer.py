"""What sbatch's answer says about the job: it exists, was refused, or may exist.

One rule for every sbatch route, over SSH (#282) and on a local cluster
(#292). Each route finds the job id on a whole stdout line in its own output
format (``Submitted batch job <id>`` over SSH, ``--parsable``'s
``<id>[;<cluster>]`` locally) and passes it with sbatch's exit code and output
to :func:`judge_sbatch_answer`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from srunx.common.exceptions import SbatchIndeterminateError

if TYPE_CHECKING:
    from loguru._logger import Logger

SBATCH_ERROR_PREFIX = "sbatch: error:"
# sbatch errors raised after the request may already have reached slurmctld:
# the job is often queued although sbatch reports a failure. The last three
# are errors in slurmctld's reply, so the request itself arrived. "(connect
# failure)" and "Communication connection failure" are not listed: with those
# the request never left this host.
COMMUNICATION_FAILURES = (
    "Socket timed out on send/recv operation",
    "Zero Bytes were transmitted or received",
    "(send failure)",
    "(receive failure)",
    "(shutdown failure)",
    "Message send failure",
    "Message receive failure",
    "Communication shutdown failure",
    "Protocol authentication error",
    "Unexpected message received",
    "Insane message length",
)


def last_sbatch_error(text: str) -> str | None:
    """The last ``sbatch: error:`` line of *text*, if any."""
    errors = [
        line.rstrip()
        for line in text.split("\n")
        if line.startswith(SBATCH_ERROR_PREFIX)
    ]
    return errors[-1] if errors else None


def judge_sbatch_answer(
    job_id: str | None,
    exit_code: int,
    detail: str,
    *,
    stdout: str,
    stderr: str,
    logger: Logger,
) -> str | None:
    """Judge sbatch's answer; return the job id, or ``None`` when refused.

    *job_id* is the id the caller found on a whole line of sbatch's stdout,
    *detail* is appended to every message.

    * A job id: the job exists, whatever the exit code (sbatch killed by a
      signal after slurmctld accepted the job exits 137). It is returned; a
      non-zero exit is only logged.
    * Exit 0 without an id, 128 and above (a shell's signal exit) or below
      0 (a subprocess killed by a signal): :class:`SbatchIndeterminateError`.
    * Exit 1-127 is a refusal (``None``: nothing was submitted, a caller may
      retry) unless the last ``sbatch: error:`` line is a communication
      failure after the request may have reached slurmctld (``Socket timed
      out on send/recv operation`` and the like); a job is often queued then,
      so that is :class:`SbatchIndeterminateError` too. Earlier error lines
      ("sleeping and retrying") do not decide.
    """
    if job_id is not None:
        if exit_code != 0:
            logger.warning(
                "sbatch exited {} after reporting job {}; the job exists, so it "
                "is used. {}",
                exit_code,
                job_id,
                detail,
            )
        return job_id
    if exit_code == 0:
        raise SbatchIndeterminateError(
            f"sbatch exited 0 without a job id; a job may exist. {detail}"
        )
    if exit_code >= 128:
        raise SbatchIndeterminateError(
            f"sbatch was killed by signal {exit_code - 128}; a job may exist. {detail}"
        )
    if exit_code < 0:
        raise SbatchIndeterminateError(
            f"sbatch was killed by signal {-exit_code}; a job may exist. {detail}"
        )
    last_error = last_sbatch_error(stderr) or last_sbatch_error(stdout)
    if last_error is not None and any(
        failure in last_error for failure in COMMUNICATION_FAILURES
    ):
        raise SbatchIndeterminateError(
            f"sbatch lost contact with the controller after sending the job "
            f"({last_error}); a job may exist. {detail}"
        )
    return None
