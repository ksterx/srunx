"""Tests for srunx.ssh.core.connection.SSHConnection."""

import socket
import threading
import time
from typing import Any
from unittest.mock import MagicMock, Mock, patch

import paramiko
import pytest

from srunx.common.config import DEFAULT_COMMAND_TIMEOUT, DEFAULT_CONNECT_TIMEOUT
from srunx.common.exceptions import TransportTimeoutError
from srunx.ssh.core.client import SSHSlurmClient
from srunx.ssh.core.connection import LONG_COMMAND_TIMEOUT, SSHConnection


@pytest.fixture
def client():
    c = SSHSlurmClient(
        hostname="test.example.com",
        username="testuser",
        key_filename="/test/key",
    )
    c.connection.ssh_client = Mock()
    c.connection.sftp_client = Mock()
    c.connection.proxy_client = None
    return c


class TestExecuteWithEnvironment:
    def test_wraps_in_login_shell(self, client):
        client.connection.execute_command = Mock(return_value=("output", "error", 0))

        result = client.connection._execute_with_environment("echo hello")

        client.connection.execute_command.assert_called_once_with(
            "bash -l -c 'echo hello'"
        )
        assert result == ("output", "error", 0)


class TestKnownHostsOverride:
    def _conn(self, value: str) -> SSHConnection:
        return SSHConnection(
            hostname="h",
            username="u",
            proxy_command="nc %h %p",
            user_known_hosts_file=value,
        )

    def test_none_means_no_files(self):
        assert self._conn("none")._known_hosts_override() == []

    def test_files_are_split(self):
        assert self._conn("/a '/b c'")._known_hosts_override() == ["/a", "/b c"]


# ── timeouts (#282) ─────────────────────────────────────────────────


def _connect_with_fake_client(conn: SSHConnection) -> MagicMock:
    """Run ``conn.connect()`` against a fake paramiko client; return it."""
    fake = MagicMock()
    conn.execute_command = Mock(return_value=("", "", 0))  # type: ignore[method-assign]
    with patch("srunx.ssh.core.connection.paramiko.SSHClient", return_value=fake):
        assert conn.connect(), conn._last_error
    return fake


class TestConnectTimeout:
    def test_defaults(self):
        conn = SSHConnection(hostname="h", username="u")
        assert conn.connect_timeout == DEFAULT_CONNECT_TIMEOUT == 15
        assert conn.command_timeout == DEFAULT_COMMAND_TIMEOUT == 60

    def test_direct_connect_bounds_every_phase(self):
        conn = SSHConnection(hostname="h", username="u", connect_timeout=7.5)

        fake = _connect_with_fake_client(conn)

        kwargs = fake.connect.call_args.kwargs
        assert kwargs["timeout"] == 7.5  # TCP connect + key exchange
        assert kwargs["banner_timeout"] == 7.5
        assert kwargs["auth_timeout"] == 7.5
        assert kwargs["channel_timeout"] == 7.5  # session / SFTP channel open

    def test_default_connect_timeout_reaches_paramiko(self):
        fake = _connect_with_fake_client(SSHConnection(hostname="h", username="u"))

        assert fake.connect.call_args.kwargs["timeout"] == DEFAULT_CONNECT_TIMEOUT

    def test_proxy_command_connect_is_bounded_too(self):
        conn = SSHConnection(
            hostname="h", username="u", proxy_command="nc %h %p", connect_timeout=4
        )
        with patch("srunx.ssh.core.connection.ManagedProxyCommand"):
            fake = _connect_with_fake_client(conn)

        kwargs = fake.connect.call_args.kwargs
        assert kwargs["timeout"] == kwargs["banner_timeout"] == 4
        assert kwargs["auth_timeout"] == kwargs["channel_timeout"] == 4

    def test_proxy_jump_gets_the_timeout(self):
        conn = SSHConnection(
            hostname="h",
            username="u",
            key_filename="/k",
            proxy_jump="bastion",
            connect_timeout=3,
        )
        conn.execute_command = Mock(return_value=("", "", 0))  # type: ignore[method-assign]
        with patch(
            "srunx.ssh.core.connection.create_proxy_aware_connection",
            return_value=(MagicMock(), MagicMock()),
        ) as create:
            assert conn.connect(), conn._last_error

        assert create.call_args.kwargs["timeout"] == 3

    def test_sftp_channel_gets_the_command_timeout(self):
        conn = SSHConnection(hostname="h", username="u", command_timeout=9)

        fake = _connect_with_fake_client(conn)

        channel = fake.open_sftp.return_value.get_channel.return_value
        channel.settimeout.assert_called_with(9)

    def test_tcp_timeout_is_reported_with_host_and_limit(self):
        conn = SSHConnection(
            hostname="dgx.example.com", username="u", connect_timeout=2
        )
        fake = MagicMock()
        fake.connect.side_effect = TimeoutError("timed out")

        with patch("srunx.ssh.core.connection.paramiko.SSHClient", return_value=fake):
            assert conn.connect() is False

        err = conn._last_error
        assert isinstance(err, TransportTimeoutError)
        assert "dgx.example.com" in str(err)
        assert "timed out after 2 s" in str(err)
        assert conn.ssh_client is None
        fake.close.assert_called_once()

    def test_other_connect_errors_are_not_called_timeouts(self):
        conn = SSHConnection(hostname="h", username="u", connect_timeout=30)
        fake = MagicMock()
        fake.connect.side_effect = paramiko.AuthenticationException("bad key")

        with patch("srunx.ssh.core.connection.paramiko.SSHClient", return_value=fake):
            assert conn.connect() is False

        assert isinstance(conn._last_error, paramiko.AuthenticationException)

    def test_silent_server_fails_within_the_connect_timeout(self):
        """A host that accepts TCP but never speaks SSH (a dead tunnel)."""
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)  # the kernel completes the handshake; nobody answers
        port = listener.getsockname()[1]
        conn = SSHConnection(
            hostname="127.0.0.1",
            username="u",
            password="p",
            port=port,
            connect_timeout=0.5,
        )
        try:
            started = time.monotonic()
            assert conn.connect() is False
            elapsed = time.monotonic() - started
        finally:
            listener.close()

        # paramiko's own banner wait is 15 s; the configured limit wins.
        assert elapsed < 5
        assert isinstance(conn._last_error, TransportTimeoutError)
        assert "127.0.0.1" in str(conn._last_error)
        assert conn.ssh_client is None


def _channel() -> paramiko.Channel:
    """A real paramiko channel with no transport: reads wait on its buffers."""
    return paramiko.Channel(0)


class _FakeSSHClient:
    """Stands in for ``paramiko.SSHClient``; ``exec_command`` behaves like
    paramiko's: ``timeout`` becomes the channel timeout."""

    def __init__(self, channel: paramiko.Channel | None = None) -> None:
        self.channel = channel or _channel()
        self.exec_timeouts: list[float | None] = []
        self.closed = False

    def exec_command(self, command: str, timeout: float | None = None) -> Any:
        self.exec_timeouts.append(timeout)
        self.channel.settimeout(timeout)
        return (
            None,
            self.channel.makefile("rb"),
            self.channel.makefile_stderr("rb"),
        )

    def close(self) -> None:
        self.closed = True


def _run_in_thread(fn: Any, wait: float = 5.0) -> tuple[bool, Any, float]:
    """Run *fn*; return (finished, result or exception, elapsed seconds).

    A thread keeps the test from hanging when the call never returns (the
    behaviour before #282)."""
    box: dict[str, Any] = {}

    def target() -> None:
        try:
            box["value"] = fn()
        except BaseException as exc:  # noqa: BLE001 — inspected by the test
            box["value"] = exc

    started = time.monotonic()
    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(wait)
    return not thread.is_alive(), box.get("value"), time.monotonic() - started


class TestCommandTimeout:
    def _conn(self, fake: _FakeSSHClient, **kw: Any) -> SSHConnection:
        conn = SSHConnection(hostname="dgx.example.com", username="u", **kw)
        conn.ssh_client = fake  # type: ignore[assignment]
        conn.sftp_client = MagicMock()
        return conn

    def test_silent_command_times_out_and_drops_the_connection(self):
        fake = _FakeSSHClient()
        conn = self._conn(fake, command_timeout=0.3)
        sftp = conn.sftp_client

        finished, result, elapsed = _run_in_thread(
            lambda: conn.execute_command("sleep 999")
        )

        assert finished, "execute_command never returned"
        assert isinstance(result, TransportTimeoutError)
        assert "dgx.example.com" in str(result)
        assert "0.3 s" in str(result)
        assert elapsed < 3
        # The dead session is gone, so the next call opens a new one.
        assert fake.closed and sftp.close.called  # type: ignore[union-attr]
        assert conn.ssh_client is None and conn.sftp_client is None
        assert conn._last_error is result

    def test_missing_exit_status_times_out(self):
        channel = _channel()
        channel.in_buffer.close()  # stdout / stderr at EOF, no exit status
        channel.in_stderr_buffer.close()
        conn = self._conn(_FakeSSHClient(channel), command_timeout=0.3)

        finished, result, _elapsed = _run_in_thread(lambda: conn.execute_command("x"))

        assert finished, "execute_command never returned"
        assert isinstance(result, TransportTimeoutError)
        assert conn.ssh_client is None

    def test_per_call_timeout_overrides_the_default(self):
        fake = _FakeSSHClient()
        conn = self._conn(fake, command_timeout=60)

        finished, result, elapsed = _run_in_thread(
            lambda: conn.execute_command("sbatch x", timeout=0.3)
        )

        assert finished and isinstance(result, TransportTimeoutError)
        assert fake.exec_timeouts == [0.3]
        assert elapsed < 3

    def test_default_timeout_reaches_exec_command(self):
        channel = _channel()
        channel.in_buffer.feed(b"hello\n")
        channel.in_buffer.close()
        channel.in_stderr_buffer.close()
        channel.exit_status = 0
        channel.status_event.set()
        fake = _FakeSSHClient(channel)
        conn = self._conn(fake, command_timeout=12)

        assert conn.execute_command("echo hello") == ("hello\n", "", 0)
        assert fake.exec_timeouts == [12]
        assert conn.ssh_client is fake

    def test_channel_open_timeout_drops_the_connection(self):
        fake = _FakeSSHClient()

        def slow_open(command: str, timeout: float | None = None) -> Any:
            time.sleep(timeout or 0)
            raise paramiko.SSHException("Timeout opening channel.")

        fake.exec_command = slow_open  # type: ignore[method-assign]
        conn = self._conn(fake, command_timeout=0.2)

        with pytest.raises(TransportTimeoutError, match="dgx.example.com"):
            conn.execute_command("hostname")
        assert fake.closed and conn.ssh_client is None

    def test_other_channel_errors_pass_through(self):
        fake = _FakeSSHClient()

        def refused(command: str, timeout: float | None = None) -> Any:
            raise paramiko.SSHException("Channel closed.")

        fake.exec_command = refused  # type: ignore[method-assign]
        conn = self._conn(fake, command_timeout=30)

        with pytest.raises(paramiko.SSHException, match="Channel closed"):
            conn.execute_command("hostname")
        assert not fake.closed and conn.ssh_client is fake

    def test_long_command_timeout_has_a_floor(self):
        assert SSHConnection(hostname="h", username="u").long_command_timeout == (
            LONG_COMMAND_TIMEOUT
        )
        conn = SSHConnection(hostname="h", username="u", command_timeout=900)
        assert conn.long_command_timeout == 900


class TestSftpTimeout:
    def test_stalled_sftp_write_drops_the_connection(self, client):
        client.connection.command_timeout = 5
        ssh = client.connection.ssh_client
        client.connection.sftp_client.open.side_effect = TimeoutError()

        with pytest.raises(TransportTimeoutError, match="test.example.com"):
            client.files.write_remote_file("/r/job.sh", "x")
        ssh.close.assert_called_once()
        assert client.connection.ssh_client is None

    def test_stalled_sftp_upload_drops_the_connection(self, client, tmp_path):
        local = tmp_path / "job.sh"
        local.write_text("#!/bin/sh\n")
        client.connection.sftp_client.put.side_effect = TimeoutError()

        with pytest.raises(TransportTimeoutError):
            client.files.upload_file(str(local), "/r/job.sh")
        assert client.connection.ssh_client is None


class TestFacadeConnect:
    def test_connection_dropped_during_slurm_init_fails_connect(self, client):
        """A timeout while discovering SLURM closes the session: not connected."""
        timeout = TransportTimeoutError("SSH command on h timed out")

        def init() -> None:
            client.connection.ssh_client = None
            client.connection._last_error = timeout

        client.connection.connect = Mock(return_value=True)
        client.slurm.initialize = Mock(side_effect=init)

        assert client.connect() is False
        assert client.connection._last_error is timeout

    def test_timeouts_reach_the_connection(self):
        c = SSHSlurmClient(
            hostname="h", username="u", connect_timeout=5, command_timeout=90
        )
        assert c.connection.connect_timeout == 5
        assert c.connection.command_timeout == 90
