"""Shared utility functions for the SSH core package.

These were originally static methods on SSHSlurmClient and carry no
instance state, so they live here as plain module-level functions.
"""

from __future__ import annotations

import os
import re
import shlex
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any

import paramiko

from srunx.common.logging import get_logger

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

# Drops every inherited ``SQUEUE_*`` variable before squeue runs (the login
# profile included): SQUEUE_STATES, SQUEUE_USERS, SQUEUE_CLUSTERS and the
# like add filters that could hide the job, as SCANCEL_* do for scancel (#283).
_SQUEUE_ENV_CLEANUP = (
    'for v in $(compgen -e); do case $v in SQUEUE_*) unset "$v";; esac; done; '
)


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
    slurm_path: str | None,
) -> str:
    """Ask the controller whether a job sacct shows as *ended* has ended.

    ``squeue -t all`` (without ``SQUEUE_*``, no pipe, so its exit code
    counts): a row is the controller's state (``PENDING`` / ``REQUEUED`` /
    ``RUNNING`` for a requeued job, the end state itself while slurmctld
    still holds the ended job); no row, or ``Invalid job id``, means the job
    is gone and *ended* stands; anything else is ``"ERROR"``, never an end.
    """
    squeue = f"{shlex.quote(slurm_path)}/squeue" if slurm_path else "squeue"
    stdout, stderr, exit_code = execute(
        f"{_SQUEUE_ENV_CLEANUP}{squeue} -h -j {job_id} -t all -o %T"
    )
    rows = [
        line.strip()
        for line in stdout.splitlines()
        # ``-M`` / ``SLURM_CLUSTERS`` adds a ``CLUSTER: <name>`` line.
        if line.strip() and not line.strip().startswith("CLUSTER:")
    ]
    if exit_code == 0:
        return rows[0] if rows else ended
    if "invalid job id" in f"{stdout}\n{stderr}".lower():
        return ended
    return "ERROR"


def query_slurm_job_state(
    job_id: str,
    execute: Callable[[str], tuple[str, str, int]],
    logger: Any,
    *,
    slurm_path: str | None = None,
) -> str:
    """Three-stage SLURM job state query: sacct -> squeue -> scontrol.

    Returns the raw SLURM state string (e.g. ``"RUNNING"``) or one of the
    sentinels ``"NOT_FOUND"`` / ``"ERROR"``. The ``execute`` callable must
    run a SLURM command with a fully prepared environment and return the
    ``(stdout, stderr, exit_code)`` tuple — typically
    :meth:`SlurmRemoteClient.execute_slurm_command`. ``slurm_path`` is the
    discovered SLURM directory, for the one command ``execute`` cannot
    rewrite (it does not start with the binary).

    A sacct state Slurm may requeue the job from (``PREEMPTED``,
    ``NODE_FAIL``, ``BOOT_FAIL``) is confirmed with the controller first
    (:func:`_confirm_requeueable_end`): a requeued job runs again under the
    same id, so reporting its old run's end would let the workflow runner
    submit it a second time (#291).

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
                return _confirm_requeueable_end(job_id, status, execute, slurm_path)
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

    except Exception as e:
        logger.error(f"Failed to get job status for job {job_id}: {e}")
        return "ERROR"
