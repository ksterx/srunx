"""End-to-end: an SSH session carried by a ``ProxyCommand`` subprocess (#260).

An in-process paramiko SSH server listens on localhost. The client connects
to a host name that does not resolve (``*.invalid``), so the session can only
succeed if every byte goes through the proxy subprocess — a small Python relay
between its stdio and the server's TCP port, standing in for
``gcloud compute start-iap-tunnel ... --listen-on-stdin``.
"""

from __future__ import annotations

import os
import shlex
import signal
import socket
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import paramiko
import pytest

from srunx.ssh.core.connection import SSHConnection

RELAY = """\
import os, socket, sys, threading
sock = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
def pump_in():
    while (b := os.read(0, 65536)):
        sock.sendall(b)
    sock.shutdown(socket.SHUT_WR)
threading.Thread(target=pump_in, daemon=True).start()
while (b := sock.recv(65536)):
    os.write(1, b)
"""

UNRESOLVABLE = "srunx-proxy-target.invalid"


class _Server(paramiko.ServerInterface):
    def __init__(self, host_key: paramiko.PKey) -> None:
        self.commands: list[str] = []
        self.host_key = host_key

    def get_allowed_auths(self, username: str) -> str:
        return "password"

    def check_auth_password(self, username: str, password: str) -> int:
        if username == "alice" and password == "secret":
            return paramiko.AUTH_SUCCESSFUL
        return paramiko.AUTH_FAILED

    def check_channel_request(self, kind: str, chanid: int) -> int:
        if kind == "session":
            return paramiko.OPEN_SUCCEEDED
        return paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED

    def check_channel_exec_request(
        self, channel: paramiko.Channel, command: bytes
    ) -> bool:
        cmd = command.decode()
        self.commands.append(cmd)

        def reply() -> None:
            channel.sendall(f"ran:{cmd}\n".encode())
            channel.send_exit_status(0)
            channel.close()

        # paramiko sends the exec "success" reply only after this method
        # returns; closing the channel before then makes the client see
        # "Channel closed". Delay the reply slightly to stay behind it.
        timer = threading.Timer(0.05, reply)
        timer.daemon = True
        timer.start()
        return True


@pytest.fixture
def ssh_server() -> Iterator[tuple[int, _Server, list[int]]]:
    host_key = paramiko.RSAKey.generate(2048)
    iface = _Server(host_key)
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
                continue  # client went away mid-handshake (e.g. rejected key)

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
def relay_script(tmp_path: Path) -> Path:
    path = tmp_path / "relay.py"
    path.write_text(RELAY)
    return path


@pytest.fixture(autouse=True)
def _accept_unknown_host_key(monkeypatch: pytest.MonkeyPatch) -> None:
    # The test server's key is not in known_hosts; ``warn`` accepts it
    # without persisting anything. Tests of host-key checking override this.
    monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "warn")
    # The proxy runs as ``$SHELL -c "exec ..."``; pin it so the result does
    # not depend on the developer's login shell.
    monkeypatch.setenv("SHELL", "/bin/sh")


def _relay(relay_script: Path) -> str:
    return f"{shlex.quote(sys.executable)} {shlex.quote(str(relay_script))} %p"


def _wait_until(predicate: Callable[[], bool], timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return predicate()


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_proxy_subprocess_carries_ssh_and_is_reaped(
    ssh_server: tuple[int, _Server, list[int]], relay_script: Path
) -> None:
    port, iface, accepted = ssh_server
    proxy = _relay(relay_script)
    conn = SSHConnection(
        hostname=UNRESOLVABLE,
        username="alice",
        password="secret",
        port=port,
        proxy_command=proxy,
    )

    assert conn.connect(), conn._last_error
    proxy_sock = conn._proxy_sock
    assert proxy_sock is not None
    pid = proxy_sock.process.pid
    assert _alive(pid)
    assert len(accepted) == 1  # one TCP connection, opened by the relay

    stdout, _stderr, code = conn.execute_command("hostname")
    assert code == 0
    assert stdout == "ran:hostname\n"
    assert conn.sftp_client is not None  # SFTP rides the same proxied transport
    assert any(c.startswith("mkdir -p ") for c in iface.commands)

    conn.disconnect()

    assert proxy_sock.process.returncode is not None
    assert not _alive(pid)
    assert conn._proxy_sock is None


def test_context_manager_cleans_up(
    ssh_server: tuple[int, _Server, list[int]], relay_script: Path
) -> None:
    port, _iface, _accepted = ssh_server
    proxy = _relay(relay_script)
    with SSHConnection(
        hostname=UNRESOLVABLE,
        username="alice",
        password="secret",
        port=port,
        proxy_command=proxy,
    ) as conn:
        proxy_sock = conn._proxy_sock
        assert proxy_sock is not None
        assert conn.execute_command("whoami")[0] == "ran:whoami\n"
    assert proxy_sock.process.returncode is not None


def test_failing_proxy_reports_stderr_and_is_reaped() -> None:
    conn = SSHConnection(
        hostname=UNRESOLVABLE,
        username="alice",
        password="secret",
        proxy_command="sh -c 'echo \"ERROR: (gcloud) permission denied\" >&2; exit 1'",
    )

    assert conn.connect() is False
    assert "permission denied" in str(conn._last_error)
    assert conn._proxy_sock is None
    assert conn.ssh_client is None


def test_auth_failure_reaps_proxy(
    ssh_server: tuple[int, _Server, list[int]],
    relay_script: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port, _iface, _accepted = ssh_server
    proxy = _relay(relay_script)
    conn = SSHConnection(
        hostname=UNRESOLVABLE,
        username="alice",
        password="wrong",
        port=port,
        proxy_command=proxy,
    )
    spawned: list[paramiko.ProxyCommand] = []
    original = paramiko.SSHClient.connect

    def spy(self: paramiko.SSHClient, *args: Any, **kwargs: Any) -> None:
        sock = kwargs.get("sock")
        if isinstance(sock, paramiko.ProxyCommand):
            spawned.append(sock)
        original(self, *args, **kwargs)

    monkeypatch.setattr(paramiko.SSHClient, "connect", spy)
    assert conn.connect() is False

    assert len(spawned) == 1
    assert spawned[0].process.returncode is not None
    assert not _alive(spawned[0].process.pid)


def test_unknown_host_key_is_rejected_over_proxy(
    ssh_server: tuple[int, _Server, list[int]],
    relay_script: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port, _iface, _accepted = ssh_server
    monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "reject")
    conn = SSHConnection(
        hostname=UNRESOLVABLE,
        username="alice",
        password="secret",
        port=port,
        proxy_command=_relay(relay_script),
    )

    assert conn.connect() is False
    assert "not found in known_hosts" in str(conn._last_error)
    assert conn._proxy_sock is None


def _known_hosts(path: Path, name: str, key: paramiko.PKey) -> None:
    path.write_text(f"{name} {key.get_name()} {key.get_base64()}\n")


def test_host_key_alias_and_known_hosts_file(
    ssh_server: tuple[int, _Server, list[int]],
    relay_script: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Key recorded the way ``gcloud compute ssh --tunnel-through-iap`` does."""
    port, iface, _accepted = ssh_server
    monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "reject")
    known = tmp_path / "google_compute_known_hosts"
    _known_hosts(known, "compute.1234", iface.host_key)

    conn = SSHConnection(
        hostname=UNRESOLVABLE,
        username="alice",
        password="secret",
        port=port,  # non-22: the alias lookup must ignore it, like OpenSSH
        proxy_command=_relay(relay_script),
        host_key_alias="compute.1234",
        user_known_hosts_file=str(known),
    )
    assert conn.connect(), conn._last_error
    conn.disconnect()


def test_mismatched_host_key_is_rejected_over_proxy(
    ssh_server: tuple[int, _Server, list[int]],
    relay_script: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    port, _iface, _accepted = ssh_server
    monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "warn")  # mismatch beats policy
    known = tmp_path / "known"
    _known_hosts(known, "compute.1234", paramiko.RSAKey.generate(2048))

    conn = SSHConnection(
        hostname=UNRESOLVABLE,
        username="alice",
        password="secret",
        port=port,
        proxy_command=_relay(relay_script),
        host_key_alias="compute.1234",
        user_known_hosts_file=str(known),
    )
    assert conn.connect() is False
    assert "BadHostKey" in type(conn._last_error).__name__ or "does not match" in str(
        conn._last_error
    )
    assert conn._proxy_sock is None


def test_proxy_death_mid_session_then_reconnect(
    ssh_server: tuple[int, _Server, list[int]], relay_script: Path
) -> None:
    port, _iface, accepted = ssh_server
    conn = SSHConnection(
        hostname=UNRESOLVABLE,
        username="alice",
        password="secret",
        port=port,
        proxy_command=_relay(relay_script),
    )
    assert conn.connect(), conn._last_error
    first = conn._proxy_sock
    assert first is not None and conn.ssh_client is not None

    os.kill(first.process.pid, signal.SIGKILL)
    transport = conn.ssh_client.get_transport()
    assert transport is not None
    assert _wait_until(lambda: not transport.is_active())

    conn.disconnect()
    assert first.process.returncode is not None

    assert conn.connect(), conn._last_error
    second = conn._proxy_sock
    assert second is not None and second.process.pid != first.process.pid
    assert conn.execute_command("hostname")[0] == "ran:hostname\n"
    assert len(accepted) == 2
    conn.disconnect()
    assert not _alive(second.process.pid)


def test_user_known_hosts_file_replaces_default_file(
    ssh_server: tuple[int, _Server, list[int]],
    relay_script: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A stale entry in ~/.ssh/known_hosts must not shadow UserKnownHostsFile."""
    port, iface, _accepted = ssh_server
    monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "reject")
    home = tmp_path / "home"
    (home / ".ssh").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    _known_hosts(
        home / ".ssh" / "known_hosts", "compute.1234", paramiko.RSAKey.generate(2048)
    )
    known = tmp_path / "google_compute_known_hosts"
    _known_hosts(known, "compute.1234", iface.host_key)

    conn = SSHConnection(
        hostname=UNRESOLVABLE,
        username="alice",
        password="secret",
        port=port,
        proxy_command=_relay(relay_script),
        host_key_alias="compute.1234",
        user_known_hosts_file=str(known),
    )
    assert conn.connect(), conn._last_error
    conn.disconnect()


def test_accept_new_saves_to_first_known_hosts_file_only(
    ssh_server: tuple[int, _Server, list[int]],
    relay_script: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    port, iface, _accepted = ssh_server
    monkeypatch.setenv("SRUNX_SSH_HOST_KEY_POLICY", "accept-new")
    home = tmp_path / "home"
    (home / ".ssh").mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    default = home / ".ssh" / "known_hosts"
    _known_hosts(default, "unrelated.example", paramiko.RSAKey.generate(2048))
    default_before = default.read_text()
    first = tmp_path / "first_known_hosts"
    first.write_text("")
    second = tmp_path / "second_known_hosts"
    _known_hosts(second, "other.example", paramiko.RSAKey.generate(2048))
    second_before = second.read_text()

    conn = SSHConnection(
        hostname=UNRESOLVABLE,
        username="alice",
        password="secret",
        port=port,
        proxy_command=_relay(relay_script),
        host_key_alias="compute.1234",
        user_known_hosts_file=f"{first} {second}",
    )
    assert conn.connect(), conn._last_error
    conn.disconnect()

    assert "compute.1234" in first.read_text()
    assert "unrelated.example" not in first.read_text()  # default file not copied
    assert second.read_text() == second_before
    assert default.read_text() == default_before
