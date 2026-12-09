"""End-to-end: a remote command that never answers (#282).

An in-process paramiko SSH server on localhost answers every command except
one containing ``HANG``, which it accepts and then leaves silent, as a host
behind a dropped VPN would. The SLURM SSH adapter must give up after the
cluster's command timeout, drop the dead session, and open a new one on the
next call.
"""

from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import paramiko
import pytest

from srunx.common.exceptions import TransportTimeoutError
from srunx.slurm.clients.ssh import SlurmSSHClient

# The test server's host key is fresh on every run (policy ``warn``).
pytestmark = pytest.mark.filterwarnings("ignore:Unknown ssh-rsa host key")


class _Server(paramiko.ServerInterface):
    def __init__(self) -> None:
        self.commands: list[str] = []

    def get_allowed_auths(self, username: str) -> str:
        return "publickey"

    def check_auth_publickey(self, username: str, key: paramiko.PKey) -> int:
        return paramiko.AUTH_SUCCESSFUL

    def check_channel_request(self, kind: str, chanid: int) -> int:
        if kind == "session":
            return paramiko.OPEN_SUCCEEDED
        return paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED

    def check_channel_exec_request(
        self, channel: paramiko.Channel, command: bytes
    ) -> bool:
        cmd = command.decode()
        self.commands.append(cmd)
        if "HANG" in cmd:
            return True  # accepted, then never a byte or an exit status

        def reply() -> None:
            channel.sendall(b"ok\n")
            channel.send_exit_status(0)
            channel.close()

        # The exec "success" reply goes out after this method returns.
        timer = threading.Timer(0.05, reply)
        timer.daemon = True
        timer.start()
        return True


@pytest.fixture
def ssh_server() -> Iterator[tuple[int, _Server, list[int]]]:
    host_key = paramiko.RSAKey.generate(2048)
    iface = _Server()
    accepted: list[int] = []
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(5)
    port = listener.getsockname()[1]
    transports: list[paramiko.Transport] = []
    stop = threading.Event()

    def serve() -> None:
        while not stop.is_set():
            try:
                conn, addr = listener.accept()
            except OSError:
                return
            accepted.append(addr[1])
            t = paramiko.Transport(conn)
            t.add_server_key(host_key)
            t.set_subsystem_handler(
                "sftp", paramiko.SFTPServer, paramiko.SFTPServerInterface
            )
            transports.append(t)
            try:
                t.start_server(server=iface)
            except (paramiko.SSHException, EOFError):
                continue

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield port, iface, accepted
    finally:
        stop.set()
        listener.close()
        for t in transports:
            t.close()


@pytest.fixture
def key_file(tmp_path: Path) -> Path:
    path = tmp_path / "id_rsa"
    paramiko.RSAKey.generate(2048).write_private_key_file(str(path))
    return path


@pytest.fixture(autouse=True)
def _accept_unknown_host_key(monkeypatch: pytest.MonkeyPatch) -> None:
    # The test server's key is not in known_hosts.
    monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "warn")


def test_hung_command_times_out_and_the_next_call_reconnects(
    ssh_server: tuple[int, _Server, list[int]], key_file: Path
) -> None:
    port, iface, accepted = ssh_server
    adapter = SlurmSSHClient(
        hostname="127.0.0.1",
        username="alice",
        key_filename=str(key_file),
        port=port,
        command_timeout=1.0,
    )
    try:
        assert adapter.connect(), adapter._connect_error()
        assert len(accepted) == 1

        started = time.monotonic()
        with pytest.raises(TransportTimeoutError, match="127.0.0.1"):
            adapter.run_slurm_command("HANG")
        assert time.monotonic() - started < 10
        assert not adapter.is_connected  # the dead session was dropped

        stdout, _stderr, code = adapter.run_slurm_command("echo ok")
        assert (stdout, code) == ("ok\n", 0)
        assert len(accepted) == 2  # a fresh connection, not the dead one
        assert any("echo ok" in c for c in iface.commands)
    finally:
        adapter.disconnect()
