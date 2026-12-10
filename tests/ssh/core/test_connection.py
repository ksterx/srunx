"""Tests for srunx.ssh.core.connection.SSHConnection."""

import os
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

    def test_connect_does_not_open_sftp(self):
        """SFTP opens on first use (#282): squeue / sacct never need it."""
        fake = _connect_with_fake_client(SSHConnection(hostname="h", username="u"))

        fake.open_sftp.assert_not_called()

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

    def test_failed_connect_is_logged_at_debug_only(self):
        """Every poll of a monitored job reconnects during an outage, so an
        ERROR here repeated every few seconds; callers report ``_last_error``."""
        conn = SSHConnection(hostname="h", username="u", connect_timeout=2)
        conn.logger = Mock()
        fake = MagicMock()
        fake.connect.side_effect = TimeoutError("timed out")

        with patch("srunx.ssh.core.connection.paramiko.SSHClient", return_value=fake):
            assert conn.connect() is False

        conn.logger.error.assert_not_called()
        conn.logger.warning.assert_not_called()
        assert "timed out after 2 s" in str(conn.logger.debug.call_args)

    def test_other_connect_errors_are_not_called_timeouts(self):
        conn = SSHConnection(hostname="h", username="u", connect_timeout=30)
        fake = MagicMock()
        fake.connect.side_effect = paramiko.AuthenticationException("bad key")

        with patch("srunx.ssh.core.connection.paramiko.SSHClient", return_value=fake):
            assert conn.connect() is False

        assert isinstance(conn._last_error, paramiko.AuthenticationException)

    @pytest.mark.parametrize(
        "error",
        [
            paramiko.AuthenticationException("bad key"),
            paramiko.BadHostKeyException(
                "h", paramiko.RSAKey.generate(1024), paramiko.RSAKey.generate(1024)
            ),
        ],
        ids=["auth", "host-key"],
    )
    def test_slow_auth_or_host_key_failure_is_not_a_timeout(self, error):
        """Rejected after the limit passed: still a rejection, not a timeout."""
        conn = SSHConnection(hostname="h", username="u", connect_timeout=0.05)
        fake = MagicMock()

        def slow_reject(**_kw: Any) -> None:
            time.sleep(0.1)
            raise error

        fake.connect.side_effect = slow_reject
        with patch("srunx.ssh.core.connection.paramiko.SSHClient", return_value=fake):
            assert conn.connect() is False

        assert conn._last_error is error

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


class _Box:
    """Behaviour of the in-process SSH server, chosen by the command text.

    ``HANG``: accepted, never answered. ``NOREPLY``: the exec request itself
    is never answered. ``NOSTATUS``: output and EOF, but no exit status.
    ``STDOUT_STREAM`` / ``STDERR_STREAM``: a line every 0.15 s for 1.2 s on
    that stream, then exit 0. Anything else prints ``ok``.
    """

    def __init__(self) -> None:
        self.release = threading.Event()  # unblocks stalled server threads
        self.block_channels = False
        self.sftp = "normal"  # or "silent" (never speaks) / "noreply"
        self.port = 0

    def run(self, channel: paramiko.Channel, cmd: str) -> None:
        # Let the server answer the exec request before the command's output
        # and close reach the client (else paramiko sees "Channel closed.").
        time.sleep(0.05)
        if "HANG" in cmd:
            return
        if "NOSTATUS" in cmd:
            channel.sendall(b"x\n")
            channel.shutdown_write()
            return
        if "STREAM" in cmd:
            send = channel.sendall_stderr if "STDERR" in cmd else channel.sendall
            for i in range(8):
                send(f"line {i}\n".encode())
                time.sleep(0.15)
            if "STDERR" in cmd:
                channel.sendall(b"done\n")
        else:
            channel.sendall(b"ok\n")
        channel.send_exit_status(0)
        channel.close()


class _Iface(paramiko.ServerInterface):
    def __init__(self, box: _Box) -> None:
        self.box = box

    def get_allowed_auths(self, username: str) -> str:
        return "publickey"

    def check_auth_publickey(self, username: str, key: paramiko.PKey) -> int:
        return paramiko.AUTH_SUCCESSFUL

    def check_channel_request(self, kind: str, chanid: int) -> int:
        if self.box.block_channels:
            self.box.release.wait()  # the open is never answered
        return paramiko.OPEN_SUCCEEDED

    def check_channel_exec_request(
        self, channel: paramiko.Channel, command: bytes
    ) -> bool:
        cmd = command.decode()
        if "NOREPLY" in cmd:
            self.box.release.wait()
            return False
        threading.Thread(target=self.box.run, args=(channel, cmd), daemon=True).start()
        return True

    def check_channel_subsystem_request(
        self, channel: paramiko.Channel, name: str
    ) -> bool:
        if self.box.sftp == "noreply":
            self.box.release.wait()
            return False
        return bool(super().check_channel_subsystem_request(channel, name))


def _silent_sftp(box: _Box) -> type[paramiko.SubsystemHandler]:
    class Silent(paramiko.SubsystemHandler):
        def start_subsystem(self, name: str, transport: Any, channel: Any) -> None:
            box.release.wait()  # sftp-server stuck on a hung home directory

    return Silent


@pytest.fixture(scope="module")
def _keys(tmp_path_factory: pytest.TempPathFactory) -> tuple[paramiko.PKey, str]:
    client_key = tmp_path_factory.mktemp("ssh") / "id_rsa"
    paramiko.RSAKey.generate(1024).write_private_key_file(str(client_key))
    return paramiko.RSAKey.generate(1024), str(client_key)


@pytest.fixture
def server(_keys: tuple[paramiko.PKey, str], monkeypatch: pytest.MonkeyPatch) -> Any:
    """A localhost SSH server whose behaviour the test sets on ``_Box``."""
    monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "warn")
    host_key, _client_key = _keys
    box = _Box()
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)
    box.port = listener.getsockname()[1]
    transports: list[paramiko.Transport] = []

    def serve() -> None:
        while True:
            try:
                sock, _ = listener.accept()
            except OSError:
                return
            transport = paramiko.Transport(sock)
            transport.add_server_key(host_key)
            if box.sftp == "silent":
                transport.set_subsystem_handler("sftp", _silent_sftp(box))
            else:
                transport.set_subsystem_handler(
                    "sftp", paramiko.SFTPServer, paramiko.SFTPServerInterface
                )
            transport.start_server(server=_Iface(box))
            transports.append(transport)

    threading.Thread(target=serve, daemon=True).start()
    yield box
    box.release.set()
    listener.close()
    for transport in transports:
        transport.close()


def _connected(
    server: _Box, keys: tuple[paramiko.PKey, str], **kw: Any
) -> SSHConnection:
    conn = SSHConnection(
        hostname="127.0.0.1",
        username="u",
        key_filename=keys[1],
        port=server.port,
        **kw,
    )
    assert conn.connect(), conn._last_error
    return conn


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


@pytest.mark.filterwarnings("ignore:Unknown ssh-rsa host key")
class TestCommandTimeout:
    def test_silent_command_times_out_and_drops_the_connection(self, server, _keys):
        conn = _connected(server, _keys, command_timeout=0.3)

        finished, result, elapsed = _run_in_thread(lambda: conn.execute_command("HANG"))

        assert finished, "execute_command never returned"
        assert isinstance(result, TransportTimeoutError)
        assert "127.0.0.1" in str(result)
        assert "0.3 s" in str(result) and "command_timeout" in str(result)
        assert elapsed < 3
        # The dead session is gone, so the next call opens a new one.
        assert conn.ssh_client is None and conn.sftp_client is None
        assert conn._last_error is result

    @pytest.mark.parametrize("stream", ["STDOUT", "STDERR"])
    def test_output_on_either_stream_keeps_the_command_alive(
        self, server, _keys, stream
    ):
        """1.2 s of output, never 0.5 s of silence: not a stall."""
        conn = _connected(server, _keys, command_timeout=0.5)

        finished, result, elapsed = _run_in_thread(
            lambda: conn.execute_command(f"{stream}_STREAM")
        )

        assert finished, "execute_command never returned"
        assert not isinstance(result, BaseException), result
        stdout, stderr, code = result
        lines = "".join(f"line {i}\n" for i in range(8))
        if stream == "STDOUT":
            assert (stdout, stderr, code) == (lines, "", 0)
        else:
            assert (stdout, stderr, code) == ("done\n", lines, 0)
        assert elapsed > 1.0
        assert conn.ssh_client is not None

    def test_missing_exit_status_times_out(self, server, _keys):
        conn = _connected(server, _keys, command_timeout=0.3)

        finished, result, _elapsed = _run_in_thread(
            lambda: conn.execute_command("NOSTATUS")
        )

        assert finished, "execute_command never returned"
        assert isinstance(result, TransportTimeoutError)
        assert conn.ssh_client is None

    def test_per_call_timeout_overrides_the_default(self, server, _keys):
        conn = _connected(server, _keys, command_timeout=60)

        finished, result, elapsed = _run_in_thread(
            lambda: conn.execute_command("sbatch HANG", timeout=0.3)
        )

        assert finished and isinstance(result, TransportTimeoutError)
        assert "0.3 s" in str(result)
        assert elapsed < 3

    def test_unanswered_exec_request_times_out(self, server, _keys):
        """paramiko waits for the exec reply with no limit of its own."""
        conn = _connected(server, _keys, connect_timeout=0.3, command_timeout=60)

        finished, result, elapsed = _run_in_thread(
            lambda: conn.execute_command("NOREPLY")
        )

        assert finished, "execute_command never returned"
        assert isinstance(result, TransportTimeoutError)
        assert "connect_timeout" in str(result)
        assert elapsed < 3
        assert conn.ssh_client is None

    def test_unanswered_channel_open_times_out(self, server, _keys):
        conn = _connected(server, _keys, connect_timeout=0.3, command_timeout=60)
        server.block_channels = True

        finished, result, elapsed = _run_in_thread(
            lambda: conn.execute_command("hostname")
        )

        assert finished, "execute_command never returned"
        assert isinstance(result, TransportTimeoutError)
        assert "channel open" in str(result)
        assert elapsed < 3
        assert conn.ssh_client is None

    def test_answered_command_returns_its_output(self, server, _keys):
        conn = _connected(server, _keys)

        assert conn.execute_command("hostname") == ("ok\n", "", 0)

    def test_other_channel_errors_pass_through(self):
        conn = SSHConnection(hostname="h", username="u", command_timeout=30)
        ssh = MagicMock()
        ssh.get_transport.return_value.open_session.side_effect = paramiko.SSHException(
            "Administratively prohibited"
        )
        conn.ssh_client = ssh

        with pytest.raises(paramiko.SSHException, match="prohibited"):
            conn.execute_command("hostname")
        assert conn.ssh_client is ssh
        ssh.close.assert_not_called()

    def test_long_command_timeout_has_a_floor(self):
        assert SSHConnection(hostname="h", username="u").long_command_timeout == (
            LONG_COMMAND_TIMEOUT
        )
        conn = SSHConnection(hostname="h", username="u", command_timeout=900)
        assert conn.long_command_timeout == 900


class _PipeChannel:
    """A channel whose ``fileno()`` is a given descriptor and that never has
    data; :meth:`SSHConnection._read_until_eof` returns once EOF is set."""

    def __init__(self, fd: int) -> None:
        self._fd = fd
        self.eof_received = False
        self.closed = False

    def fileno(self) -> int:
        return self._fd

    def recv_ready(self) -> bool:
        return False

    def recv_stderr_ready(self) -> bool:
        return False


class TestReadUntilEof:
    def test_waits_on_a_descriptor_above_fd_setsize(self) -> None:
        """``select.select`` rejects descriptors >= 1024, which a long-running
        Web server with a raised ``ulimit -n`` hands out."""
        resource = pytest.importorskip("resource")
        high = 1500
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if hard != resource.RLIM_INFINITY and hard <= high:
            pytest.skip("the descriptor limit is too low for this test")
        raise_soft = soft != resource.RLIM_INFINITY and soft <= high
        if raise_soft:
            resource.setrlimit(resource.RLIMIT_NOFILE, (high + 1, hard))
        r, w = os.pipe()
        try:
            os.dup2(r, high)
            channel = _PipeChannel(high)

            def finish() -> None:
                time.sleep(0.05)  # let the reader start waiting first
                channel.eof_received = True
                os.write(w, b"x")

            writer = threading.Thread(target=finish)
            writer.start()
            try:
                assert SSHConnection._read_until_eof(channel, 5) == (b"", b"")  # type: ignore[arg-type]
            finally:
                writer.join()
        finally:
            for fd in (high, r, w):
                os.close(fd)
            if raise_soft:
                resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))


@pytest.mark.filterwarnings("ignore:Unknown ssh-rsa host key")
class TestLazySftp:
    def test_sftp_opens_on_first_use_with_the_command_timeout(self, server, _keys):
        conn = _connected(server, _keys, command_timeout=9)
        assert conn.sftp_client is None

        sftp = conn.sftp()

        assert isinstance(sftp, paramiko.SFTPClient)
        assert sftp.get_channel().gettimeout() == 9
        assert conn.sftp() is sftp

    @pytest.mark.parametrize("mode", ["silent", "noreply"])
    def test_stalled_sftp_start_times_out(self, server, _keys, mode):
        """A hung home directory stalls sftp-server; connect stays usable."""
        server.sftp = mode
        conn = _connected(server, _keys, connect_timeout=0.5, command_timeout=60)

        finished, result, elapsed = _run_in_thread(conn.sftp)

        assert finished, "opening SFTP never returned"
        assert isinstance(result, TransportTimeoutError)
        assert "SFTP start" in str(result) and "127.0.0.1" in str(result)
        assert elapsed < 3
        assert conn.ssh_client is None

    def test_sftp_without_a_connection(self):
        conn = SSHConnection(hostname="h", username="u")

        with pytest.raises(ConnectionError, match="not connected"):
            conn.sftp()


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
