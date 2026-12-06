"""SSH connection lifecycle management.

Handles connect, disconnect, command execution, and context manager
protocol.  SLURM-specific initialization is deliberately excluded --
that responsibility belongs to :class:`SlurmRemoteClient`.
"""

from __future__ import annotations

import getpass
import os
import shlex
from typing import TYPE_CHECKING

import paramiko  # type: ignore

from srunx.common.logging import get_logger

from .proxy_client import ProxySSHClient, create_proxy_aware_connection
from .proxy_command import ManagedProxyCommand, expand_proxy_command
from .utils import configure_host_key_verification

if TYPE_CHECKING:
    from srunx.ssh.core.ssh_config import KeyFilename

_logger = get_logger(__name__)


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

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def connect(self) -> bool:
        """Establish SSH + SFTP transport (no SLURM init)."""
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

            # Create SFTP client for file transfers
            self.sftp_client = self.ssh_client.open_sftp()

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
            if proxy_stderr:
                e = ConnectionError(
                    f"{type(e).__name__}: {e}; ProxyCommand stderr:\n{proxy_stderr}"
                )
            self.logger.error(f"Failed to connect to {self._target()}: {e}")
            self._last_error = e
            return False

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

    def execute_command(self, command: str) -> tuple[str, str, int]:
        if not self.ssh_client:
            raise ConnectionError("SSH client is not connected")

        stdin, stdout, stderr = self.ssh_client.exec_command(command)
        stdout_data = stdout.read().decode("utf-8", errors="replace")
        stderr_data = stderr.read().decode("utf-8", errors="replace")
        exit_code = stdout.channel.recv_exit_status()

        return stdout_data, stderr_data, exit_code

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
