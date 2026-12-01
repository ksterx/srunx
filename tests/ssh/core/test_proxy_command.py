"""Unit tests for srunx.ssh.core.proxy_command."""

from __future__ import annotations

import os
import shlex
import sys

import pytest

from srunx.ssh.core.proxy_command import (
    ManagedProxyCommand,
    expand_proxy_command,
    is_disabled,
)


class TestExpand:
    def test_tokens(self):
        out = expand_proxy_command(
            "x %h:%p %r %n 100%%", host="h", port=2222, user="u", alias="a"
        )
        assert out == "x h:2222 u a 100%"

    def test_alias_defaults_to_host(self):
        assert expand_proxy_command("%n", host="h", port=22, user="u") == "h"

    @pytest.mark.parametrize("cmd", ["nc %x", "nc %"])
    def test_rejects_unknown_or_dangling(self, cmd):
        with pytest.raises(ValueError):
            expand_proxy_command(cmd, host="h", port=22, user="u")


@pytest.mark.parametrize(
    ("value", "expected"),
    [(None, True), ("", True), ("none", True), ("None", True), ("nc %h %p", False)],
)
def test_is_disabled(value, expected):
    assert is_disabled(value) is expected


@pytest.fixture(autouse=True)
def _pin_shell(monkeypatch):
    monkeypatch.setenv("SHELL", "/bin/sh")


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


class TestManagedProxyCommand:
    def test_echo_roundtrip_and_close_reaps(self):
        relay = "import os\nwhile (b := os.read(0, 4096)):\n    os.write(1, b)"
        proxy = ManagedProxyCommand(f"{sys.executable} -c {shlex.quote(relay)}")
        proxy.settimeout(5)
        assert proxy.send(b"ping") == 4
        got = b""
        while len(got) < 4:
            got += proxy.recv(4 - len(got))
        assert got == b"ping"
        proxy.close()
        assert proxy.process.returncode is not None
        assert proxy.closed
        proxy.close()  # idempotent

    def test_eof_is_reported_as_empty_read(self):
        # ``exec`` replaces the shell, so wrap a compound command in ``sh -c``.
        proxy = ManagedProxyCommand("sh -c 'echo boom >&2; exit 3'")
        proxy.settimeout(5)
        assert proxy.recv(10) == b""
        assert "boom" in proxy.stderr_tail()
        proxy.close()
        assert proxy.process.returncode == 3

    def test_runs_through_shell(self):
        proxy = ManagedProxyCommand("printf '%s' \"$HOME\" | tr -d '\\n'")
        proxy.settimeout(5)
        data = b""
        while chunk := proxy.recv(1024):
            data += chunk
        proxy.close()
        assert data.decode() and "$HOME" not in data.decode()

    def test_close_kills_ignoring_child(self):
        proxy = ManagedProxyCommand("sleep 60")
        proxy.close()
        assert proxy.process.returncode is not None

    def test_close_kills_grandchildren(self):
        # The shell backgrounds a long sleep (a helper the proxy spawned) and
        # reports its pid on stderr; close() must take the whole group down.
        proxy = ManagedProxyCommand("sh -c 'sleep 300 & echo $! >&2; wait'")
        deadline = __import__("time").monotonic() + 5
        while not proxy._stderr_tail and __import__("time").monotonic() < deadline:
            __import__("time").sleep(0.02)
        child = int(proxy._stderr_tail[0])
        assert _alive(child)
        proxy.close()
        deadline = __import__("time").monotonic() + 5
        while _alive(child) and __import__("time").monotonic() < deadline:
            __import__("time").sleep(0.02)
        assert not _alive(child)

    def test_finalizer_kills_dropped_proxy(self):
        import gc

        proxy = ManagedProxyCommand("sleep 300")
        process = proxy.process
        del proxy
        gc.collect()
        assert process.wait(timeout=5) is not None

    def test_close_kills_sigterm_ignoring_helper(self):
        # The leader exits on SIGTERM, its helper ignores it: close() must
        # still take the helper down.
        proxy = ManagedProxyCommand(
            'sh -c \'sh -c "trap \\"\\" TERM; echo \\$\\$ >&2; '
            "while :; do sleep 1; done\" & wait'"
        )
        import time

        deadline = time.monotonic() + 5
        while not proxy._stderr_tail and time.monotonic() < deadline:
            time.sleep(0.02)
        helper = int(proxy._stderr_tail[0])
        assert _alive(helper)
        proxy.close()
        deadline = time.monotonic() + 5
        while _alive(helper) and time.monotonic() < deadline:
            time.sleep(0.02)
        assert not _alive(helper)

    def test_recv_works_with_fd_above_1024(self):
        import resource

        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        want = 1200
        if hard != resource.RLIM_INFINITY and hard < want:
            pytest.skip("RLIMIT_NOFILE hard limit too low")
        resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, want), hard))
        fillers = []
        try:
            while True:
                fd = os.open(os.devnull, os.O_RDONLY)
                fillers.append(fd)
                if fd >= 1030:
                    break
            relay = "import os\nwhile (b := os.read(0, 4096)):\n    os.write(1, b)"
            proxy = ManagedProxyCommand(f"{sys.executable} -c {shlex.quote(relay)}")
            assert proxy.process.stdout.fileno() >= 1024
            proxy.settimeout(5)
            proxy.send(b"x")
            assert proxy.recv(1) == b"x"
            proxy.close()
        finally:
            for fd in fillers:
                os.close(fd)
            resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))

    def test_no_group_signal_after_leader_reaped_elsewhere(self, monkeypatch):
        proxy = ManagedProxyCommand("true")
        proxy.process.wait()  # reaped outside close(): pid may be reused
        calls = []
        monkeypatch.setattr(
            "srunx.ssh.core.proxy_command.os.killpg",
            lambda pid, sig: calls.append((pid, sig)),
        )
        proxy.close()
        assert calls == []

        from srunx.ssh.core.proxy_command import _kill_group

        _kill_group(proxy.process)
        assert calls == []
