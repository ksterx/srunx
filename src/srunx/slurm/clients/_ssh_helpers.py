"""Shared helpers for the SSH SLURM client + its extracted modules.

Constants (``_SAFE_IDENTIFIER`` / ``_UNAVAILABLE_STATES``), the input
validator (``_validate_identifier``), the I/O wrappers
(``_execute_slurm_cmd`` / ``_run_slurm_cmd``), and the duck-typed mount
shim (``_MountsOnly``) all live here so :mod:`._ssh_resources`, :mod:`._ssh_queries`, and the
main :class:`SlurmSSHClient` import a single shared module rather than
duplicating private helpers.
"""

from __future__ import annotations

import re
import secrets
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from srunx.common.exceptions import (
    QueryEnvironmentError,
    SchedulerCommandDeniedError,
    TransportAuthError,
    TransportConnectionError,
    TransportError,
    TransportTimeoutError,
    denied_reason,
)
from srunx.ssh.core.slurm import failed_unset_variable

if TYPE_CHECKING:
    from srunx.slurm.clients.ssh import SlurmSSHClient
    from srunx.ssh.core.config import MountConfig

# Strict pattern for SLURM identifiers (user, partition) to prevent injection.
_SAFE_IDENTIFIER = re.compile(r"^[a-zA-Z0-9_.\-]+$")

# Node states that should be excluded from available counts.
_UNAVAILABLE_STATES = {"down", "drain", "maint", "reserved"}


def _validate_identifier(value: str, name: str) -> None:
    """Validate a SLURM identifier to prevent shell injection."""
    if not _SAFE_IDENTIFIER.match(value):
        raise ValueError(f"Invalid {name}: {value!r}")


@contextmanager
def ssh_transport_errors() -> Iterator[None]:
    """Raise paramiko and socket failures as :class:`TransportError` subclasses.

    A caller that runs a remote command and judges its output (a log lookup)
    otherwise cannot tell a dropped connection from a failed command, and
    reports "no log found" for an unreachable cluster. Transport errors and
    unrelated exceptions pass through unchanged.
    """
    import paramiko

    try:
        yield
    except TransportError:
        raise
    except paramiko.AuthenticationException as exc:
        raise TransportAuthError(f"SSH authentication failed: {exc}") from exc
    except TimeoutError as exc:  # before OSError, which it subclasses
        raise TransportTimeoutError(f"SSH timed out: {exc}") from exc
    except (paramiko.SSHException, OSError, EOFError) as exc:
        raise TransportConnectionError(f"SSH connection failed: {exc}") from exc


def _execute_slurm_cmd(
    client: SlurmSSHClient,
    cmd: str,
    *,
    env: Mapping[str, str] | None = None,
    unset_env_prefixes: Sequence[str] = (),
    timeout: float | None = None,
    after_marker: bool = False,
) -> tuple[str, str, int]:
    """Run a SLURM command on the remote host; return stdout, stderr, exit code.

    Ensures the SSH connection is alive, then drives the command through
    ``client._client.slurm.execute_slurm_command`` (which handles SLURM
    path resolution, environment setup, and login-shell wrapping).
    ``timeout`` overrides the cluster's command timeout for this call.

    ``env`` is exported in that environment setup rather than prefixed to
    *cmd*: the SLURM path rewrite only applies to a command that starts
    with the bare binary name. Variables named with one of
    ``unset_env_prefixes`` are removed there too, after the login files;
    one that is read-only stops the shell before *cmd* and raises
    :class:`~srunx.common.exceptions.QueryEnvironmentError` naming it.

    ``after_marker=True`` returns only what *cmd* printed: the remote shell
    prints a random marker line on stderr and on stdout right before *cmd*
    (after the login files and the unset loop), and each stream up to its
    last marker line is dropped, so login output without a final newline
    cannot glue onto the first row, and a login file's error message on
    stderr (``Invalid job id``) is not read as *cmd*'s. Without the stdout
    marker line :class:`RuntimeError` is raised, whatever the exit code:
    *cmd* did not run, so neither its exit code nor stderr is an answer.
    Without the stderr one (a login file sent stderr elsewhere) the returned
    stderr is empty: nothing on it can be told from login output.

    Runs under the client's ``_io_lock`` so concurrent workflow / sweep
    threads cannot interleave SSH I/O on the shared paramiko session.
    """
    marker = secrets.token_hex(8) if after_marker else None
    with client._io_lock:  # noqa: SLF001
        client._ensure_connected()
        slurm = client._client.slurm  # noqa: SLF001
        options: dict[str, Any] = {}
        if env:
            options["job_env_vars"] = dict(env)
        if unset_env_prefixes:
            options["unset_env_prefixes"] = tuple(unset_env_prefixes)
        if marker is not None:
            options["begin_marker"] = marker
        stdout, stderr, exit_code = slurm.execute_slurm_command(
            cmd, **options, timeout=timeout
        )
    if (
        unset_env_prefixes
        and exit_code != 0
        and (variable := failed_unset_variable(stderr)) is not None
    ):
        raise QueryEnvironmentError(variable)
    if marker is not None:
        # The marker first, whatever the exit code: without it the shell
        # stopped before *cmd* (a failing login file), and the stderr then is
        # not *cmd*'s, so it must not reach the caller as *cmd*'s answer.
        after = _after_last_marker(stdout, marker)
        if after is None:
            raise RuntimeError(
                f"Remote {_command_name(cmd)} printed no answer marker line"
            )
        stdout = after
        stderr = _after_last_marker(stderr, marker) or ""
    return stdout, stderr, exit_code


def _after_last_marker(stream: str, marker: str) -> str | None:
    """*stream* after its last *marker* line; ``None`` without one. The last:
    a login file merging stderr into stdout puts both marker lines there."""
    lines = stream.split("\n")
    for i in range(len(lines) - 1, -1, -1):
        if lines[i] == marker:
            return "\n".join(lines[i + 1 :])
    return None


def _command_name(cmd: str) -> str:
    return cmd.split(maxsplit=1)[0] if cmd.strip() else cmd


def _run_slurm_cmd(
    client: SlurmSSHClient,
    cmd: str,
    *,
    env: Mapping[str, str] | None = None,
    unset_env_prefixes: Sequence[str] = (),
    timeout: float | None = None,
    after_marker: bool = False,
) -> str:
    """Execute a SLURM command on the remote host and return its stdout.

    :func:`_execute_slurm_cmd` (same arguments), plus the exit code check:
    raises :class:`~srunx.common.exceptions.SchedulerCommandDeniedError`
    when the cluster refuses the command to this user (e.g. ``sinfo`` is
    not executable), else :class:`RuntimeError` if the command fails.
    """
    stdout, stderr, exit_code = _execute_slurm_cmd(
        client,
        cmd,
        env=env,
        unset_env_prefixes=unset_env_prefixes,
        timeout=timeout,
        after_marker=after_marker,
    )
    if exit_code != 0:
        command = _command_name(cmd)
        # A site wrapper may print its refusal on stdout.
        reason = denied_reason(command, f"{stdout}\n{stderr}", exit_code)
        if reason is not None:
            raise SchedulerCommandDeniedError(
                command,
                cluster=client._profile_name,  # noqa: SLF001
                detail=reason,
            )
        output = stderr.strip()
        if after_marker:
            # Both streams were cut at their marker line, so each holds only
            # the command's output; a ``2>&1`` in the command (squeue's
            # stderr, kept where a login file moved stderr) puts its
            # messages on stdout.
            output = "\n".join(part for part in (output, stdout.strip()) if part)
        raise RuntimeError(f"Remote command failed ({exit_code}): {output}")
    return stdout


@dataclass(frozen=True)
class _MountsOnly:
    """Duck-typed shim that exposes just ``.mounts`` to the planner.

    ``submission_plan.resolve_mount_for_path`` is duck-typed on the
    profile's ``.mounts`` attribute, but the SSH client only carries the
    mounts tuple — not a full :class:`ServerProfile`. Wrapping in this
    one-field dataclass avoids reaching back into ``ConfigManager``
    just to satisfy the planner's type signature, and keeps the in-place
    decision local to ``run()``.
    """

    mounts: tuple[MountConfig, ...]
