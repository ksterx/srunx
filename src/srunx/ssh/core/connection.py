"""SSH connection lifecycle management.

Handles connect, disconnect, command execution, and context manager
protocol.  SLURM-specific initialization is deliberately excluded --
that responsibility belongs to :class:`SlurmRemoteClient`.

Every wait on the network is bounded (#282). ``connect_timeout`` limits each
phase of opening the connection (TCP connect, SSH banner, key exchange,
authentication, opening a channel); ``command_timeout`` limits how long a
remote command, or an SFTP request, may go without sending anything. A host
that stops answering (dropped VPN, sleeping laptop) therefore fails within
those limits instead of the OS TCP timeout. After a timeout the connection is
closed, so the next call opens a new one rather than reusing a dead transport.
"""

from __future__ import annotations

import contextlib
import getpass
import os
import shlex
import time
from collections.abc import Iterator
from typing import TYPE_CHECKING

import paramiko  # type: ignore

from srunx.common.config import DEFAULT_COMMAND_TIMEOUT, DEFAULT_CONNECT_TIMEOUT
from srunx.common.exceptions import TransportTimeoutError
from srunx.common.logging import get_logger

from .proxy_client import ProxySSHClient, create_proxy_aware_connection
from .proxy_command import ManagedProxyCommand, expand_proxy_command
from .utils import configure_host_key_verification

if TYPE_CHECKING:
    from srunx.ssh.core.ssh_config import KeyFilename

_logger = get_logger(__name__)

#: Lower bound for remote commands that normally print nothing for minutes:
#: ``sbatch`` retrying a busy controller, ``sacct`` over a long range, a
#: recursive ``find`` for log files. A larger ``command_timeout`` still wins.
LONG_COMMAND_TIMEOUT = 300.0


class SSHConnection:
    """Manages an SSH transport to a remote host."""

    def __init__(
        self,
        hostname: str,
        username: str,
        password: str | None = None,
        key_filename: KeyFilename = None,
        port: int = 22,
        proxy_jump: str | None = None,
        ssh_config_path: str | None = None,
        verbose: bool = False,
        temp_dir: str | None = None,
        proxy_command: str | None = None,
        host_key_alias: str | None = None,
        user_known_hosts_file: str | None = None,
        connect_timeout: float | None = None,
        command_timeout: float | None = None,
    ):
        if proxy_jump and proxy_command:
            raise ValueError("proxy_jump and proxy_command are mutually exclusive")
        self.hostname = hostname
        # An ~/.ssh/config block without ``User`` resolves to "" — OpenSSH
        # then uses the local account name, and so does srunx.
        self.username = username or getpass.getuser()
        self.password = password
        self.key_filename = key_filename
        self.port = port
        self.proxy_jump = proxy_jump
        # Raw ``ProxyCommand`` (tokens unexpanded) — RsyncClient hands it to
        # OpenSSH, which expands the tokens itself.
        self.proxy_command = proxy_command
        self._proxy_sock: ManagedProxyCommand | None = None
        # Host-key lookup overrides from the same ~/.ssh/config block; only
        # applied on the ProxyCommand path (see ProxySettings).
        self.host_key_alias = host_key_alias
        self.user_known_hosts_file = user_known_hosts_file
        self.ssh_config_path = ssh_config_path
        self.ssh_client: paramiko.SSHClient | None = None
        self.sftp_client: paramiko.SFTPClient | None = None
        self.proxy_client: ProxySSHClient | None = None
        self.logger = _logger
        self.temp_dir: str = temp_dir or os.getenv("SRUNX_TEMP_DIR") or "/tmp/srunx"
        self.verbose = verbose
        self._last_error: Exception | None = None
        # ``None`` (unset in the cluster config) means the default.
        self.connect_timeout: float = (
            DEFAULT_CONNECT_TIMEOUT if connect_timeout is None else connect_timeout
        )
        self.command_timeout: float = (
            DEFAULT_COMMAND_TIMEOUT if command_timeout is None else command_timeout
        )

    @property
    def long_command_timeout(self) -> float:
        """Timeout for a command expected to stay silent for minutes."""
        return max(self.command_timeout, LONG_COMMAND_TIMEOUT)

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def connect(self) -> bool:
        """Establish SSH + SFTP transport (no SLURM init)."""
        started = time.monotonic()
        try:
            if self.proxy_jump:
                if not self.key_filename:
                    raise ValueError("ProxyJump requires key-based authentication")

                self.ssh_client, self.proxy_client = create_proxy_aware_connection(
                    hostname=self.hostname,
                    username=self.username,
                    key_filename=self.key_filename,
                    port=self.port,
                    proxy_jump=self.proxy_jump,
                    ssh_config_path=self.ssh_config_path,
                    logger=self.logger,
                    timeout=self.connect_timeout,
                )
            else:
                self.ssh_client = paramiko.SSHClient()
                configure_host_key_verification(
                    self.ssh_client, self._known_hosts_override()
                )

                connect_kwargs: dict[str, object] = {
                    "hostname": self.hostname,
                    "username": self.username,
                    "port": self.port,
                    # ``timeout`` covers the TCP connect and the key exchange;
                    # paramiko's own banner / auth waits would be 15 / 30 s,
                    # and opening a channel would wait up to an hour.
                    "timeout": self.connect_timeout,
                    "banner_timeout": self.connect_timeout,
                    "auth_timeout": self.connect_timeout,
                    "channel_timeout": self.connect_timeout,
                }
                if self.key_filename:
                    connect_kwargs["key_filename"] = self.key_filename
                else:
                    connect_kwargs["password"] = self.password
                if self.proxy_command:
                    self._apply_host_key_alias(connect_kwargs)
                    self._proxy_sock = ManagedProxyCommand(
                        expand_proxy_command(
                            self.proxy_command,
                            host=self.hostname,
                            port=self.port,
                            user=self.username,
                        )
                    )
                    connect_kwargs["sock"] = self._proxy_sock
                self.ssh_client.connect(**connect_kwargs)

            # Create SFTP client for file transfers. A stalled SFTP request
            # then raises instead of waiting forever (see ``sftp_guard``).
            self.sftp_client = self.ssh_client.open_sftp()
            self.sftp_client.get_channel().settimeout(self.command_timeout)

            # Create temp directory on server
            self.execute_command(f"mkdir -p {shlex.quote(self.temp_dir)}")

            if self.verbose:
                self.logger.info(f"Successfully connected to {self._target()}")
            return True

        except BaseException as e:
            proxy_stderr = self._proxy_sock.stderr_tail() if self._proxy_sock else ""
            self._close_transport()
            if not isinstance(e, Exception):
                raise  # KeyboardInterrupt etc.: proxy is reaped, now propagate
            if self._connect_timed_out(e, started):
                detail = "" if isinstance(e, TimeoutError) else f": {e}"
                e = TransportTimeoutError(
                    f"SSH connection to {self._target()} timed out after "
                    f"{self.connect_timeout:g} s (connect_timeout){detail}"
                )
            if proxy_stderr:
                e = ConnectionError(
                    f"{type(e).__name__}: {e}; ProxyCommand stderr:\n{proxy_stderr}"
                )
            self.logger.error(f"Failed to connect to {self._target()}: {e}")
            self._last_error = e
            return False

    def _connect_timed_out(self, error: Exception, started: float) -> bool:
        """Whether *error* ended :meth:`connect` because a limit passed.

        The TCP connect raises ``TimeoutError``. paramiko reports its other
        waits (banner, key exchange, authentication, channel open) as a plain
        ``SSHException``, so those count when the connect lasted at least
        ``connect_timeout``. A command that timed out after the connection
        was up is already a :class:`TransportTimeoutError` with its own text.
        """
        if isinstance(error, TransportTimeoutError):
            return False
        if isinstance(error, TimeoutError):
            return True
        return (
            isinstance(error, paramiko.SSHException)
            and time.monotonic() - started >= self.connect_timeout
        )

    def _known_hosts_override(self) -> list[str] | None:
        """``UserKnownHostsFile`` entries, used only on the ProxyCommand path."""
        if self.proxy_command and self.user_known_hosts_file:
            files = shlex.split(self.user_known_hosts_file)
            # ``none`` is OpenSSH's "no file": no keys are known, not a file
            # named ``none`` in the working directory.
            return [] if [f.lower() for f in files] == ["none"] else files
        return None

    def _apply_host_key_alias(self, connect_kwargs: dict[str, object]) -> None:
        """Look the host key up under ``HostKeyAlias`` for a proxied host.

        paramiko looks the server key up under the ``hostname`` passed to
        ``connect`` (``[host]:port`` off port 22) and, with ``sock`` given,
        uses that name for nothing else. Passing the alias there, with port
        22, reproduces OpenSSH's lookup of a ``HostKeyAlias`` (which ignores
        the port).
        """
        if self.host_key_alias:
            connect_kwargs["hostname"] = self.host_key_alias
            connect_kwargs["port"] = 22

    def _target(self) -> str:
        if self.proxy_jump:
            return f"{self.hostname} (via {self.proxy_jump})"
        if self.proxy_command:
            return f"{self.hostname} (via ProxyCommand)"
        return self.hostname

    def _close_transport(self) -> None:
        """Close SFTP, SSH, and any proxy (jump host or subprocess)."""
        if self.sftp_client:
            self.sftp_client.close()
            self.sftp_client = None
        if self.ssh_client:
            self.ssh_client.close()
            self.ssh_client = None
        if self.proxy_client:
            self.proxy_client.close_proxy()
            self.proxy_client = None
        if self._proxy_sock:
            # SSHClient.close() normally closes the sock already; this covers
            # a connect that failed before paramiko took ownership of it.
            self._proxy_sock.close()
            self._proxy_sock = None

    def disconnect(self) -> None:
        self._close_transport()
        self.logger.info(f"Disconnected from {self._target()}")

    # ------------------------------------------------------------------
    # Command execution
    # ------------------------------------------------------------------

    def execute_command(
        self, command: str, *, timeout: float | None = None
    ) -> tuple[str, str, int]:
        """Run *command* remotely; return ``(stdout, stderr, exit code)``.

        *timeout* (default :attr:`command_timeout`) is how long the command
        may go without sending output, and how long its exit status may take
        after the output ends; a command that keeps printing is never cut
        off. Opening the channel is bounded by :attr:`connect_timeout` too.

        Raises:
            TransportTimeoutError: A limit passed. The connection has been
                closed, so the next call reconnects.
        """
        if not self.ssh_client:
            raise ConnectionError("SSH client is not connected")
        limit = self.command_timeout if timeout is None else timeout
        open_limit = min(limit, self.connect_timeout)

        started = time.monotonic()
        try:
            _stdin, stdout, stderr = self.ssh_client.exec_command(
                command, timeout=open_limit
            )
        except paramiko.SSHException as exc:
            # paramiko gives up opening the channel with a plain SSHException
            # ("Timeout opening channel."); only the elapsed time says why.
            if time.monotonic() - started < open_limit:
                raise
            raise self._timed_out(
                "channel open", open_limit, "connect_timeout"
            ) from exc

        channel = stdout.channel
        try:
            channel.settimeout(limit)
            stdout_data = stdout.read().decode("utf-8", errors="replace")
            stderr_data = stderr.read().decode("utf-8", errors="replace")
            if not channel.status_event.wait(limit):
                raise TimeoutError("no exit status")
        except TimeoutError as exc:  # ``socket.timeout`` from a channel read
            raise self._timed_out("command", limit, "command_timeout") from exc
        exit_code = channel.recv_exit_status()

        return stdout_data, stderr_data, exit_code

    @contextlib.contextmanager
    def sftp_guard(self) -> Iterator[None]:
        """Report a stalled SFTP request inside the block as a timeout.

        The SFTP channel carries :attr:`command_timeout` (set in
        :meth:`connect`), so a request with no answer raises
        ``TimeoutError``; this closes the connection and raises
        :class:`TransportTimeoutError` instead.
        """
        try:
            yield
        except TimeoutError as exc:
            raise self._timed_out(
                "file transfer", self.command_timeout, "command_timeout"
            ) from exc

    def _timed_out(
        self, what: str, limit: float, setting: str
    ) -> TransportTimeoutError:
        """Close the connection after *what* passed *limit*; return the error.

        A transport whose peer stopped answering can still look active to
        paramiko, so it is closed here rather than left for the next call.
        """
        error = TransportTimeoutError(
            f"SSH {what} on {self._target()} timed out after {limit:g} s "
            f"({setting}); the connection was closed"
        )
        self._last_error = error
        self._close_transport()
        return error

    def _execute_with_environment(self, command: str) -> tuple[str, str, int]:
        """Execute command with full login environment."""
        return self.execute_command(f"bash -l -c {shlex.quote(command)}")

    # ------------------------------------------------------------------
    # Connection test
    # ------------------------------------------------------------------

    def test_connection(self) -> dict[str, str | bool]:
        """Test SSH connection and SLURM availability.

        Returns:
            Dictionary with test results including:
            - ssh_connected: Whether SSH connection succeeded
            - slurm_available: Whether SLURM commands are available
            - hostname: Remote hostname
            - user: Remote username
            - slurm_version: SLURM version if available
            - error: Error message if connection failed
        """
        result: dict[str, str | bool] = {
            "ssh_connected": False,
            "slurm_available": False,
            "hostname": "",
            "user": "",
            "slurm_version": "",
        }

        try:
            if not self.connect():
                cause = self._last_error
                reason = (
                    f"{type(cause).__name__}: {cause}" if cause else "unknown error"
                )
                result["error"] = f"Failed to establish SSH connection: {reason}"
                return result

            result["ssh_connected"] = True

            # Get hostname
            stdout_data, stderr_data, exit_code = self.execute_command("hostname")
            result["hostname"] = stdout_data.strip()

            # Get username
            stdout_data, stderr_data, exit_code = self.execute_command("whoami")
            result["user"] = stdout_data.strip()

            return result

        except Exception as e:
            result["error"] = str(e)
            return result
        finally:
            self.disconnect()

    # ------------------------------------------------------------------
    # Context manager
    # ------------------------------------------------------------------

    def __enter__(self) -> SSHConnection:
        if self.connect():
            return self
        cause = self._last_error
        target = self._target()
        reason = f"{type(cause).__name__}: {cause}" if cause else "unknown error"
        raise ConnectionError(
            f"Failed to establish SSH connection to {target}: {reason}"
        ) from cause

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.disconnect()
