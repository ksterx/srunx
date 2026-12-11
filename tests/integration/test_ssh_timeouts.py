"""End-to-end: a remote command that never answers (#282).

An in-process paramiko SSH server on localhost answers every command except
one containing ``HANG``, which it accepts and then leaves silent, as a host
behind a dropped VPN would. The SLURM SSH adapter must give up after the
cluster's command timeout, drop the dead session, and open a new one on the
next call.
"""

from __future__ import annotations

import re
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
        # The monitor's job-state query: ``squeue`` lists job 123 while
        # ``state`` is active, ``sacct`` answers ``state``; both after the
        # answer marker the command prints. With ``hang_status`` neither
        # answers. During an ``outage`` new connections are accepted by the
        # kernel but never spoken to (a dropped VPN).
        self.state = "RUNNING"
        self.hang_status = False
        self.outage = threading.Event()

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
        status = "squeue --local" in cmd or "sacct --jobs" in cmd
        if "HANG" in cmd or (status and self.hang_status):
            return True  # accepted, then never a byte or an exit status
        out = self._answer(cmd).encode() if status else b"ok\n"

        def reply() -> None:
            channel.sendall(out)
            channel.send_exit_status(0)
            channel.close()

        # The exec "success" reply goes out after this method returns.
        timer = threading.Timer(0.05, reply)
        timer.daemon = True
        timer.start()
        return True

    def _answer(self, cmd: str) -> str:
        marker = re.search(r"\b[0-9a-f]{16}\b", cmd)
        assert marker is not None, cmd
        out = f"\n{marker[0]}\n"
        if "squeue" in cmd:
            if self.state in {"PENDING", "RUNNING"}:
                out += f"123|{self.state}|N/A|0:10|n1|None|j\n"
            return out + "\nsrunx-squeue-exit=0 srunx-clusters=\n"
        return out + f"123|{self.state}|N/A|N/A|0:10|n1|0:0|j\n"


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
    silent: list[socket.socket] = []
    stop = threading.Event()

    def serve() -> None:
        while not stop.is_set():
            try:
                conn, addr = listener.accept()
            except OSError:
                return
            if iface.outage.is_set():
                silent.append(conn)
                continue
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
        for conn in silent:
            conn.close()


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


def test_outage_while_monitoring_does_not_end_the_monitor(
    ssh_server: tuple[int, _Server, list[int]], key_file: Path
) -> None:
    """A poll stalls, then the reconnect fails; the job is still running.

    Ending the monitor there made the workflow runner resubmit the job
    (#282 review). The monitor keeps polling and sees the job finish.
    """
    port, iface, _accepted = ssh_server
    adapter = SlurmSSHClient(
        hostname="127.0.0.1",
        username="alice",
        key_filename=str(key_file),
        port=port,
        connect_timeout=1.0,
        command_timeout=1.0,
    )
    polls: list[str] = []
    query_states = adapter.query_states

    def poll(job_ids: list[str], *, own_cluster: bool = False):
        if len(polls) == 1:
            iface.hang_status = True  # the link dies mid-command
        elif len(polls) == 2:
            iface.hang_status = False
            iface.outage.set()  # and the reconnect cannot get through
        elif len(polls) == 3:
            iface.outage.clear()
            iface.state = "COMPLETED"
        try:
            answer = query_states(job_ids, own_cluster=own_cluster)
        except Exception as exc:
            polls.append(type(exc).__name__)
            raise
        polls.append(answer.states["123"].status)
        return answer

    adapter.query_states = poll  # type: ignore[method-assign]
    try:
        assert adapter.connect(), adapter._connect_error()
        status = adapter._monitor_until_terminal("123", 0.05, timeout=60)
    finally:
        adapter.disconnect()

    assert status == "COMPLETED"
    # RUNNING, the stalled poll, the failed reconnect, the answer.
    assert polls == [
        "RUNNING",
        "TransportTimeoutError",
        "SSHConnectError",
        "COMPLETED",
    ]
