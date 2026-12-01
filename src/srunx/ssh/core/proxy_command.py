"""OpenSSH-style ``ProxyCommand`` transport for paramiko.

A ``ProxyCommand`` (``~/.ssh/config``) names a local program whose stdin /
stdout carry the raw SSH byte stream — Google Cloud IAP
(``gcloud compute start-iap-tunnel ... --listen-on-stdin``), ``cloudflared
access ssh``, ``nc %h %p`` and the like. paramiko ships
:class:`paramiko.ProxyCommand`, but it falls short for a long-lived client:

- it ``shlex.split``s the command and runs it without a shell, so a command
  written for OpenSSH (which runs it as ``$SHELL -c "exec ..."``) using
  quoting, ``~`` or ``$VAR`` behaves differently;
- it never drains stderr, so a chatty proxy (gcloud prints progress there)
  can fill the pipe buffer and stall the tunnel;
- ``close()`` sends SIGTERM to the direct child only and never reaps it, so
  helpers the command spawned survive and the child stays a zombie;
- ``recv()`` spins on end-of-file instead of reporting it, so a proxy that
  exits early (no IAP permission, unknown instance) surfaces only as a banner
  timeout with none of the proxy's own error message.

:class:`ManagedProxyCommand` fixes those while keeping paramiko's socket-like
interface, so it can be handed to ``SSHClient.connect(sock=...)``.
"""

from __future__ import annotations

import collections
import os
import selectors
import shlex
import signal
import subprocess
import threading
import time
import weakref
from typing import IO

import paramiko

from srunx.common.logging import get_logger

_logger = get_logger(__name__)

# How long ``close()`` waits for the proxy to exit after SIGTERM before it
# escalates to SIGKILL.
_TERM_GRACE_SECONDS = 3.0
# Number of trailing stderr lines kept for error messages.
_STDERR_TAIL_LINES = 20


def is_disabled(proxy_command: str | None) -> bool:
    """Return True when *proxy_command* means "no proxy" (unset or ``none``)."""
    return proxy_command is None or proxy_command.strip().lower() in ("", "none")


def expand_proxy_command(
    command: str, *, host: str, port: int, user: str, alias: str | None = None
) -> str:
    """Expand the OpenSSH tokens srunx supports in a ``ProxyCommand``.

    ``%h`` host, ``%p`` port, ``%r`` remote user, ``%n`` *alias* (falls back
    to *host*; srunx's callers pass none, so it is the resolved HostName rather
    than the alias OpenSSH would use), ``%%`` a literal ``%``. Any other
    ``%x`` token is rejected rather than passed through, because OpenSSH would
    substitute something there and a silently different command is harder to
    debug than an error.

    Values are substituted verbatim, as OpenSSH does: the command is the
    user's own configuration and is run through their shell.
    """
    values = {
        "h": host,
        "p": str(port),
        "r": user,
        "n": alias or host,
        "%": "%",
    }
    out: list[str] = []
    i = 0
    while i < len(command):
        ch = command[i]
        if ch != "%":
            out.append(ch)
            i += 1
            continue
        if i + 1 >= len(command):
            raise ValueError(f"ProxyCommand ends with a lone '%': {command!r}")
        token = command[i + 1]
        if token not in values:
            raise ValueError(
                f"Unsupported token '%{token}' in ProxyCommand {command!r} "
                "(srunx expands %h, %p, %r, %n and %%)"
            )
        out.append(values[token])
        i += 2
    return "".join(out)


class ManagedProxyCommand(paramiko.ProxyCommand):
    """A ``ProxyCommand`` socket whose subprocess is drained and reaped.

    *command* must already be token-expanded (see
    :func:`expand_proxy_command`). It runs as ``$SHELL -c "exec <command>"``
    in a new session, like OpenSSH, so the whole process group can be
    signalled on close.
    """

    def __init__(self, command: str) -> None:
        shell = os.environ.get("SHELL") or "/bin/sh"
        # ``cmd`` is what paramiko puts in ``ProxyCommandFailure`` messages.
        self.cmd = [shell, "-c", f"exec {command}"]
        self.command = command
        self.timeout: float | None = None
        self._closed_lock = threading.Lock()
        self._close_called = False
        self._eof = False
        self._stderr_tail: collections.deque[str] = collections.deque(
            maxlen=_STDERR_TAIL_LINES
        )
        self.process = subprocess.Popen(
            self.cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            start_new_session=True,
        )
        self._stderr_thread = threading.Thread(
            # A plain function, not a bound method: the thread must not keep
            # ``self`` alive, or the finalizer below could never run.
            target=_drain_stderr,
            args=(self.process.stderr, self._stderr_tail),
            name=f"srunx-proxycommand-stderr-{self.process.pid}",
            daemon=True,
        )
        self._stderr_thread.start()
        # A selector rather than select.select(): the latter rejects file
        # descriptors >= 1024, which a long-running Web / MCP server holding
        # several pooled proxies can reach.
        self._selector = selectors.DefaultSelector()
        if self.process.stdout is not None:
            self._selector.register(self.process.stdout, selectors.EVENT_READ)
        # Safety net for a client that is dropped or an interpreter that exits
        # without close() (long-running Web / MCP servers): terminate the
        # group then. Holds only the Popen, not ``self``.
        self._finalizer = weakref.finalize(self, _kill_group, self.process)

    # ------------------------------------------------------------------
    # stderr
    # ------------------------------------------------------------------

    def stderr_tail(self) -> str:
        """Return the last lines the proxy wrote to stderr (may be empty)."""
        # Give the drain thread a moment to catch up when the proxy just
        # closed its stdout. Deliberately no poll(): reaping the leader here
        # would let its pid (= the group id) be reused before close() signals
        # the group.
        if self._eof:
            self._stderr_thread.join(timeout=1.0)
        return "\n".join(self._stderr_tail)

    # ------------------------------------------------------------------
    # Socket interface
    # ------------------------------------------------------------------

    def recv(self, size: int) -> bytes:
        """Read up to *size* bytes; ``b""`` means the proxy closed its stdout.

        Unlike paramiko's version this returns early with what it has instead
        of looping until *size* bytes arrive, and reports end-of-file as an
        empty read (which paramiko's packetizer turns into ``EOFError``).
        """
        stdout = self.process.stdout
        if stdout is None:
            return b""
        start = time.monotonic()
        while True:
            select_timeout: float | None = None
            if self.timeout is not None:
                elapsed = time.monotonic() - start
                if elapsed >= self.timeout:
                    raise TimeoutError()
                select_timeout = self.timeout - elapsed
            try:
                if self._selector.select(select_timeout):
                    data = os.read(stdout.fileno(), size)
                    if not data:
                        self._eof = True
                    return data
            except (OSError, ValueError) as exc:
                if self._close_called:
                    return b""
                raise paramiko.ProxyCommandFailure(
                    " ".join(self.cmd), getattr(exc, "strerror", str(exc))
                ) from exc

    def send(self, content: bytes) -> int:
        try:
            sent: int = super().send(content)
            return sent
        except ValueError as exc:  # write to a closed pipe object
            raise paramiko.ProxyCommandFailure(" ".join(self.cmd), str(exc)) from exc

    def close(self) -> None:
        """Terminate the proxy process group and reap it. Idempotent."""
        with self._closed_lock:
            if self._close_called:
                return
            self._close_called = True
        self._finalizer.detach()

        for stream in (self.process.stdin, self.process.stdout):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass

        # Only close() reaps the leader (no poll() elsewhere), so while
        # ``returncode`` is None its pid — the process group id — cannot have
        # been reused and the group may be signalled. If it was reaped some
        # other way, the id may belong to someone else now: leave it alone.
        if self.process.returncode is not None:
            self._finish_close()
            return

        # SIGTERM the whole group, then SIGKILL whatever is left of it after
        # the grace period. The leader exiting is not enough: a helper it
        # started may ignore SIGTERM and would outlive the connection. (After
        # wait() reaps the leader, a group that still has members keeps its
        # id, so the checks below cannot hit a reused id.)
        self._signal_group(signal.SIGTERM)
        deadline = time.monotonic() + _TERM_GRACE_SECONDS
        try:
            self.process.wait(timeout=_TERM_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            pass
        while _group_alive(self.process) and time.monotonic() < deadline:
            time.sleep(0.05)
        if self.process.poll() is None or _group_alive(self.process):
            self._signal_group(signal.SIGKILL)
        self.process.wait()
        self._finish_close()

    def _finish_close(self) -> None:
        self._selector.close()
        self._stderr_thread.join(timeout=1.0)
        if self.process.stderr is not None:
            try:
                self.process.stderr.close()
            except OSError:
                pass

    def _signal_group(self, sig: signal.Signals) -> None:
        _signal_group(self.process, sig)

    @property
    def closed(self) -> bool:
        # No poll() here: see close(). A proxy that died on its own shows up
        # as EOF in recv(), which ends the transport anyway.
        return self._close_called

    def __repr__(self) -> str:
        return (
            f"ManagedProxyCommand({shlex.quote(self.command)}, pid={self.process.pid})"
        )


def _drain_stderr(stream: IO[bytes] | None, tail: collections.deque[str]) -> None:
    if stream is None:
        return
    try:
        for raw in iter(stream.readline, b""):
            line = raw.decode("utf-8", errors="replace").rstrip()
            if line:
                tail.append(line)
                _logger.debug("proxycommand: {}", line)
    except (OSError, ValueError):
        # Pipe closed underneath us during close(); nothing left to read.
        return


def _signal_group(process: subprocess.Popen[bytes], sig: signal.Signals) -> None:
    try:
        os.killpg(process.pid, sig)
    except (ProcessLookupError, PermissionError):
        pass


def _group_alive(process: subprocess.Popen[bytes]) -> bool:
    """True while any process is left in the proxy's process group.

    Checked after the leader has been reaped (or while it still runs), so a
    live group still owns the id and it cannot have been reused.
    """
    try:
        os.killpg(process.pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _kill_group(process: subprocess.Popen[bytes]) -> None:
    if process.returncode is not None:
        return  # already reaped: the group id may have been reused
    _signal_group(process, signal.SIGKILL)
    try:
        process.wait(timeout=1.0)
    except subprocess.TimeoutExpired:
        pass


__all__ = [
    "ManagedProxyCommand",
    "expand_proxy_command",
    "is_disabled",
]
