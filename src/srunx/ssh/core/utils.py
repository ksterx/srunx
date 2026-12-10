"""Shared utility functions for the SSH core package.

These were originally static methods on SSHSlurmClient and carry no
instance state, so they live here as plain module-level functions.
"""

from __future__ import annotations

import os
import re
import shlex
import subprocess
import threading
from collections.abc import Callable
from pathlib import Path
from time import monotonic
from typing import Any

import paramiko

from srunx.common.exceptions import QueryEnvironmentError
from srunx.common.logging import get_logger
from srunx.domain.job_ids import array_task

_logger = get_logger(__name__)


def configure_host_key_verification(
    client: paramiko.SSHClient, known_hosts_files: list[str] | None = None
) -> None:
    """Load known host keys and set the missing-host-key policy on ``client``.

    Loads both the system host-keys file and the user's ``~/.ssh/known_hosts``
    so a host already pinned there is verified and a key **mismatch** is
    rejected by paramiko regardless of policy. The policy below only governs
    *unknown* (not-yet-seen) hosts:

    - ``reject`` (default): refuse unknown hosts (OpenSSH ``StrictHostKeyChecking=yes``).
      For the common case — connecting to your own cluster you've already
      ``ssh``'d to — the host is in ``known_hosts`` and this never fires.
    - ``accept-new``: trust-on-first-use; add + persist the new key.
    - ``warn``: legacy behaviour — accept unknown keys with only a warning.

    Override via ``SRUNX_SSH_HOST_KEY_POLICY``.

    *known_hosts_files* (an ``~/.ssh/config`` ``UserKnownHostsFile``)
    replaces ``~/.ssh/known_hosts`` instead of adding to it, as in OpenSSH.
    paramiko consults the keys loaded by ``load_system_host_keys`` first, so
    a stale entry left in the default file would otherwise win over the
    correct key in the configured one. Missing or unreadable files are
    skipped. With ``accept-new``, a new key is appended to the first listed
    file (created if missing), where OpenSSH writes it.
    """
    if known_hosts_files is None:
        client.load_system_host_keys()
        user_known_hosts = os.path.expanduser("~/.ssh/known_hosts")
        if os.path.exists(user_known_hosts):
            try:
                client.load_host_keys(user_known_hosts)
            except OSError:
                pass
    else:
        # ``HostKeys.load`` rather than ``client.load_host_keys``: the latter
        # also makes that file paramiko's save target, which would rewrite it
        # with every key loaded from the other files.
        for path in known_hosts_files:
            expanded = os.path.expanduser(path)
            if os.path.isfile(expanded):
                try:
                    client.get_host_keys().load(expanded)
                except OSError:
                    pass

    policy = os.environ.get("SRUNX_SSH_HOST_KEY_POLICY", "reject").strip().lower()
    if policy == "accept-new":
        if known_hosts_files:
            client.set_missing_host_key_policy(
                _AppendNewHostKey(os.path.expanduser(known_hosts_files[0]))
            )
        else:
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    elif policy == "warn":
        client.set_missing_host_key_policy(paramiko.WarningPolicy())
    else:
        client.set_missing_host_key_policy(paramiko.RejectPolicy())


class _AppendNewHostKey(paramiko.MissingHostKeyPolicy):
    """Trust-on-first-use that appends the new key to one known_hosts file."""

    def __init__(self, path: str) -> None:
        self.path = path

    def missing_host_key(
        self, client: paramiko.SSHClient, hostname: str, key: paramiko.PKey
    ) -> None:
        client.get_host_keys().add(hostname, key.get_name(), key)
        line = f"{hostname} {key.get_name()} {key.get_base64()}\n"
        try:
            fd = os.open(self.path, os.O_RDWR | os.O_APPEND | os.O_CREAT, 0o600)
            with os.fdopen(fd, "r+b") as f:
                # Keep the new entry on its own line when the file does not
                # end with a newline (otherwise it joins the last record).
                if f.seek(0, os.SEEK_END) > 0:
                    f.seek(-1, os.SEEK_END)
                    if f.read(1) != b"\n":
                        line = "\n" + line
                f.write(line.encode())
        except OSError as exc:
            # The key is still trusted for this connection, as with OpenSSH
            # when known_hosts cannot be written.
            _logger.warning(
                "Could not record host key for {} in {}: {}", hostname, self.path, exc
            )


# scontrol prints whitespace-separated ``Key=Value`` tokens; ``JobState=`` is
# the observed state (e.g. RUNNING, COMPLETED) and ``ExitCode=N:M`` carries
# the process exit code (N) and terminating signal (M). Match until the next
# whitespace so multi-word values stop at the token boundary.
_SCONTROL_JOBSTATE_RE = re.compile(r"JobState=(\S+)")
_SCONTROL_EXITCODE_RE = re.compile(r"ExitCode=(\d+):(\d+)")

# Matches a SLURM job id (optionally with array / step suffix). Shared by
# the 3-stage status-query helper so both the facade and the component
# class reject shell-unsafe input identically.
_JOB_ID_RE = re.compile(r"[0-9]+([._][A-Za-z0-9_-]+)?")

# End states Slurm may log for a run it then requeues under the same job id
# (PreemptMode=REQUEUE; JobRequeue=1 for NODE_FAIL / BOOT_FAIL). Until the
# next run's record exists, sacct (without -D) still shows this state.
_REQUEUEABLE_END_STATES = frozenset({"PREEMPTED", "NODE_FAIL", "BOOT_FAIL"})

# Every SLURM end state, most severe first: the order of
# ``srunx.slurm.array_state.SEVERITY``, which ssh/ may not import (a test
# keeps the two equal). Used to fold the rows of an array's own id.
_END_STATES_BY_SEVERITY: tuple[str, ...] = (
    "FAILED",
    "NODE_FAIL",
    "OUT_OF_MEMORY",
    "BOOT_FAIL",
    "DEADLINE",
    "TIMEOUT",
    "PREEMPTED",
    "CANCELLED",
    "COMPLETED",
)

# squeue prints each row as ``srunx-state=<STATE>``, so a login profile's
# output on stdout is never read as a state. Searched at the end of a line:
# a login file printing without a final newline glues its text to the first
# row (``banner:srunx-state=PENDING``), which must still count.
_STATE_ROW_RE = re.compile(r"srunx-state=([A-Z_]+)$")
# The requeue check: squeue, then a marker line with squeue's exit status
# and ``$SLURM_CLUSTERS`` (``-h`` hides squeue's ``CLUSTER:`` lines, so the
# rows cannot tell which cluster they came from). ``--local`` (Slurm 17.11)
# asks only this cluster: in a federation squeue otherwise merges the
# siblings' answers, and when the job's own cluster does not reply a
# sibling's ``Invalid job id``, or its same-numbered job filtered out,
# would answer for the job (job_info.c ``_load_fed_jobs``). ``-M`` /
# ``SLURM_CLUSTERS`` already imply it. The command still starts with
# ``squeue``, so ``execute_slurm_command`` finds the binary; no ``!`` (csh
# login shells expand it even inside single quotes).
_REQUEUE_CHECK = (
    "squeue --local -h -j {job_id} -t all -o 'srunx-state=%T'; "
    "printf '\\nsrunx-squeue-exit=%s srunx-clusters=%s\\n' "
    '"$?" "${{SLURM_CLUSTERS-}}"'
)
_SQUEUE_EXIT_RE = re.compile(r"srunx-squeue-exit=(\d+) srunx-clusters=(.*)$")
# getopt refusing ``--local`` (Slurm older than 17.11): squeue stopped
# before asking the controller, so its stderr says nothing about the job.
# glibc prints ``'--local'`` (older releases a backtick for the first
# quote), musl ``: local``. Only this option: a login file running squeue
# with another unknown option prints a rejection and squeue's ``--help``
# hint as well, which must not hide the check's ``Invalid job id``.
_LOCAL_REJECTED_RE = re.compile(
    r"unrecognized option(?: [`']--local'|: local)$", re.MULTILINE
)

# A job whose end the controller cannot confirm keeps its monitor polling;
# that is logged at most this often per job (seconds).
_UNCONFIRMED_WARN_INTERVAL = 300.0
_unconfirmed_warned_at: dict[str, float] = {}
_unconfirmed_lock = threading.Lock()


def quote_shell_path(path: str) -> str:
    """Quote a path for remote shell, handling ~ expansion.

    ``shlex.quote`` prevents ``~`` expansion, so paths starting with ``~/``
    keep a literal ``$HOME`` prefix (expanded remotely) while the suffix is
    single-quoted. Using ``shlex.quote`` on the suffix — rather than wrapping
    the whole thing in double quotes — is what makes it injection-safe:
    ``"$HOME/"'sub/$(id)'`` leaves ``$(id)``/backticks inside single quotes,
    so they are never command-substituted.
    """
    if path.startswith("~/"):
        suffix = path[2:]
        return '"$HOME/"' + shlex.quote(suffix)
    return shlex.quote(path)


def sanitize_job_id(job_id: str | int) -> str:
    """Sanitize a SLURM job ID, supporting array and step IDs.

    Valid formats: 12345, 12345_4, 12345_[1-10], 12345.0
    """
    job_id_str = str(job_id)
    if not re.fullmatch(r"[0-9][0-9_.\[\]\-]*", job_id_str):
        raise ValueError(f"Invalid SLURM job ID: {job_id_str!r}")
    return job_id_str


def detect_project_root() -> str:
    """Detect the project root directory via git or fallback to cwd."""
    try:
        result = subprocess.run(  # noqa: S603, S607
            ["git", "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
        )
        if result.returncode == 0:
            return result.stdout.strip()
    except FileNotFoundError:
        pass
    return str(Path.cwd())


def parse_scontrol_job_state(output: str) -> str | None:
    """Extract a SLURM state string from ``scontrol show job`` output.

    Returns ``None`` when the output is empty or lacks a ``JobState=`` token
    — callers treat that as "scontrol didn't know either" and fall through
    to the NOT_FOUND sentinel. When ``JobState=COMPLETED`` appears we also
    consult ``ExitCode`` to disambiguate: a non-zero exit code or signal
    means the job actually failed (SLURM reports COMPLETED for any clean
    exit regardless of the process's own status), so we downgrade to
    FAILED. Other states pass through unchanged so RUNNING / PENDING /
    CANCELLED / TIMEOUT remain distinguishable.
    """
    if not output or not output.strip():
        return None

    state_match = _SCONTROL_JOBSTATE_RE.search(output)
    if not state_match:
        return None

    state = state_match.group(1).strip().upper()
    if state == "COMPLETED":
        exit_match = _SCONTROL_EXITCODE_RE.search(output)
        if exit_match:
            exit_code = int(exit_match.group(1))
            signal = int(exit_match.group(2))
            if exit_code != 0 or signal != 0:
                return "FAILED"
    return state


def _confirm_requeueable_end(
    job_id: str,
    ended: str,
    execute: Callable[[str], tuple[str, str, int]],
    logger: Any,
) -> str:
    """Ask the controller whether a job sacct shows as *ended* has ended.

    ``squeue -t all`` (no pipe; its exit status comes back on a marker line,
    :data:`_REQUEUE_CHECK`). Any row still active (``PENDING`` /
    ``REQUEUED`` / ``RUNNING`` after a requeue, also one task of an array)
    is returned whatever the exit status, so the monitor keeps polling. With
    exit 0 and every row ended, the most severe end state. When the
    controller no longer holds the job, *ended* stands: ``Invalid job id``
    with no row (one unknown id), or, for an array task (``123_4``) only,
    exit 0 with no row (a task purged while its siblings remain: squeue
    loads the array by its parent id and filters the task out; a requeued
    task would still be listed). Only this cluster answers (``--local``),
    never a federation sibling. Everything else is ``"ERROR"``, never an
    end: no marker (the command did not finish), squeue rejecting
    ``--local`` (Slurm before 17.11; never read as ``Invalid job id``),
    another failure, exit 0 with no row for a plain id (squeue answers an
    unknown one with ``Invalid job id``; kept as a guard), or
    ``SLURM_CLUSTERS`` naming several clusters or ``all`` (the rows may be
    another cluster's job with this id; scancel refuses this case too). A
    :class:`QueryEnvironmentError` from *execute* propagates.
    """
    try:
        stdout, stderr, _ = execute(_REQUEUE_CHECK.format(job_id=job_id))
    except QueryEnvironmentError:
        raise
    except Exception as exc:
        _warn_unconfirmed(job_id, ended, str(exc) or type(exc).__name__, logger)
        return "ERROR"

    lines = stdout.splitlines()
    marker = next(
        (m for line in reversed(lines) if (m := _SQUEUE_EXIT_RE.search(line))),
        None,
    )
    if marker is None:
        _warn_unconfirmed(job_id, ended, "the command did not finish", logger)
        return "ERROR"
    clusters = marker.group(2).strip()
    if "," in clusters or clusters.lower() == "all":
        _warn_unconfirmed(
            job_id, ended, f"SLURM_CLUSTERS={clusters} names several clusters", logger
        )
        return "ERROR"

    states = [
        m.group(1) for line in lines if (m := _STATE_ROW_RE.search(line.rstrip()))
    ]
    active = [s for s in states if s not in _END_STATES_BY_SEVERITY]
    if active:
        return active[0]
    squeue_exit = int(marker.group(1))
    if squeue_exit == 0 and states:
        return min(states, key=_END_STATES_BY_SEVERITY.index)
    if squeue_exit == 0:
        if array_task(job_id) is not None:
            return ended
        reason = "exit 0 without a row for a plain job id"
    elif _LOCAL_REJECTED_RE.search(stderr):
        reason = "squeue rejected --local (needs Slurm 17.11 or later)"
    elif not states and "invalid job id" in stderr.lower():
        return ended
    else:
        detail = stderr.strip().splitlines()[-1] if stderr.strip() else "no message"
        reason = f"exit {squeue_exit}: {detail}"
    _warn_unconfirmed(job_id, ended, reason, logger)
    return "ERROR"


def _warn_unconfirmed(job_id: str, ended: str, reason: str, logger: Any) -> None:
    """Warn that *job_id*'s end is unconfirmed, at most once per
    :data:`_UNCONFIRMED_WARN_INTERVAL` per job (polls run in many threads)."""
    now = monotonic()
    with _unconfirmed_lock:
        last = _unconfirmed_warned_at.get(job_id)
        if last is not None and now - last < _UNCONFIRMED_WARN_INTERVAL:
            return
        for stale in [
            key
            for key, at in _unconfirmed_warned_at.items()
            if now - at >= _UNCONFIRMED_WARN_INTERVAL
        ]:
            del _unconfirmed_warned_at[stale]
        _unconfirmed_warned_at[job_id] = now
    logger.warning(
        "Cannot confirm job {} has ended (sacct: {}; squeue: {}); still "
        "monitoring, the job is not resubmitted. "
        "SRUNX_SSH_MONITOR_TIMEOUT bounds the wait",
        job_id,
        ended,
        reason,
    )


def query_slurm_job_state(
    job_id: str,
    execute: Callable[[str], tuple[str, str, int]],
    logger: Any,
) -> str:
    """Three-stage SLURM job state query: sacct -> squeue -> scontrol.

    Returns the raw SLURM state string (e.g. ``"RUNNING"``) or one of the
    sentinels ``"NOT_FOUND"`` / ``"ERROR"``. The ``execute`` callable must
    run a SLURM command with a fully prepared environment and return the
    ``(stdout, stderr, exit_code)`` tuple — typically
    :meth:`SlurmRemoteClient.execute_slurm_command` without inherited
    ``SQUEUE_*`` / ``SACCT_*`` variables (they filter the rows).

    A sacct state Slurm may requeue the job from (``PREEMPTED``,
    ``NODE_FAIL``, ``BOOT_FAIL``) is confirmed with the controller first
    (:func:`_confirm_requeueable_end`): a requeued job runs again under the
    same id, so reporting its old run's end would let the workflow runner
    submit it a second time (#291). While the controller cannot confirm it,
    the answer is ``"ERROR"`` and a warning is logged at most once every 5
    minutes per job.

    Raises :class:`~srunx.common.exceptions.QueryEnvironmentError` (from
    *execute*) when the query environment could not be prepared: no step
    ran, so no answer, not even ``"NOT_FOUND"``, would be true.

    The scontrol tier is load-bearing on pyxis / slurmdbd-unreachable
    clusters: sacct returns empty for finished jobs and once a job
    leaves the queue squeue returns empty too. scontrol keeps the
    record in memory for MinJobAge (~5 min default) and does not depend
    on slurmdbd, so it disambiguates COMPLETED vs FAILED via ExitCode
    for the critical post-completion window.
    """
    try:
        if not _JOB_ID_RE.fullmatch(job_id):
            logger.error(f"Invalid job_id format: {job_id!r}")
            return "ERROR"

        # ``State%30``: the default 10-character column cuts longer states
        # (``OUT_OF_ME+``) so callers would never see the job end (#291).
        sacct_cmd = (
            f"sacct -j {job_id} --format=JobID,State%30 --noheader | "
            "grep -E '^[0-9]+' | head -1"
        )
        stdout, _, exit_code = execute(sacct_cmd)

        if exit_code == 0 and stdout.strip():
            status = stdout.strip().split()[1].split("+")[0]
            if status in _REQUEUEABLE_END_STATES:
                return _confirm_requeueable_end(job_id, status, execute, logger)
            return status

        squeue_cmd = f"squeue -j {job_id} -h -o %T | head -1"
        stdout, _, exit_code = execute(squeue_cmd)
        if exit_code == 0 and stdout.strip():
            return stdout.strip().split("\n")[0].strip()

        quoted_id = shlex.quote(job_id)
        scontrol_out, _, scontrol_rc = execute(
            f"scontrol show job {quoted_id} 2>/dev/null"
        )
        if scontrol_rc == 0 and scontrol_out.strip():
            parsed = parse_scontrol_job_state(scontrol_out)
            if parsed is not None:
                return parsed

        return "NOT_FOUND"

    except QueryEnvironmentError:
        # No step ran: not "job not found", and polling again cannot help.
        raise
    except Exception as e:
        logger.error(f"Failed to get job status for job {job_id}: {e}")
        return "ERROR"
