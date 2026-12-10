"""Connection spec, monitor timeout helper, and SSH-specific exceptions.

These are split out from :mod:`srunx.slurm.clients.ssh` so the main
class file doesn't carry standalone types; importers that only need
:class:`SlurmSSHClientSpec` (e.g. the executor pool) can pull it
without dragging the full client module's import chain.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from srunx.common.exceptions import JobOutcomeUnknownError
from srunx.common.logging import get_logger
from srunx.ssh.core.config import MountConfig
from srunx.ssh.core.ssh_config import KeyFilename

logger = get_logger(__name__)


class SSHMonitorTimeoutError(JobOutcomeUnknownError):
    """Raised when ``_monitor_until_terminal`` exceeds its timeout.

    The job is still on the cluster, so this is a
    :class:`~srunx.common.exceptions.JobOutcomeUnknownError` (``job_id``
    names it): the workflow runner fails the job without resubmitting it
    (#291). Still a ``RuntimeError``, so the sweep orchestrator's
    broad-except cell-failure handler catches it.
    """


def _resolve_monitor_timeout_default() -> float | None:
    """Return the default per-job monitor timeout from the environment.

    ``SRUNX_SSH_MONITOR_TIMEOUT`` accepts a non-negative float (seconds).
    An unset / empty / ``"0"`` / non-numeric value means "no timeout",
    preserving the pre-Phase-3 behaviour for users who haven't opted in.
    """
    import os

    raw = os.getenv("SRUNX_SSH_MONITOR_TIMEOUT")
    if not raw:
        return None
    try:
        value = float(raw)
    except ValueError:
        logger.warning(
            f"Ignoring invalid SRUNX_SSH_MONITOR_TIMEOUT={raw!r} "
            "(expected non-negative seconds)"
        )
        return None
    if value <= 0:
        return None
    return value


@dataclass(frozen=True)
class SlurmSSHClientSpec:
    """Connection spec used to clone a :class:`SlurmSSHClient` for pooling.

    Intentionally captures only the configuration needed to re-create a
    client with an equivalent SSH session — no paramiko clients, SFTP
    channels, or in-flight state. Used by the sweep pool factory to mint
    per-cell client clones off a shared singleton template.

    ``mounts`` is a tuple of frozen :class:`MountConfig` instances so the
    spec is deeply immutable and hashable end-to-end.
    """

    profile_name: str | None
    hostname: str
    username: str
    key_filename: KeyFilename
    port: int
    proxy_jump: str | None = None
    proxy_command: str | None = None
    host_key_alias: str | None = None
    user_known_hosts_file: str | None = None
    connect_timeout: float | None = None
    command_timeout: float | None = None
    mounts: tuple[MountConfig, ...] = field(default_factory=tuple)
