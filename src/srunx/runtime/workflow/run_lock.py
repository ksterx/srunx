"""Per-run ownership locks for background workflow runs and sweeps.

A run started by the MCP server is owned by the process that holds its run
lock (an ``flock`` on ``<state_dir>/locks/run-<kind>-<id>.lock``). Two rules
make that ownership observable from other processes:

* **Ownership precedes visibility.** Rows are created while
  :func:`run_creation_lock` is held, and the creator takes the run lock before
  releasing it. Anyone that follows the same protocol (the sweep reconciler)
  therefore never sees a new run whose lock is still free.
* **Process death is visible.** The kernel drops an ``flock`` when its holder
  dies, so a non-terminal run whose lock can be acquired has no owner
  (:func:`is_run_lock_held` is ``False``). Lock files are never deleted:
  their absence means the run never had a lock (CLI and Web runs).

``flock`` locks belong to an open file description, so a lock taken in one
thread may be released from another (the background worker releases what
the tool call acquired) and two descriptors in the same process exclude each
other.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import os
import threading
import time
from collections.abc import Iterator
from pathlib import Path

from srunx.common import paths
from srunx.common.logging import get_logger
from srunx.runtime.workflow.control import RunKind

logger = get_logger(__name__)

_CREATION_LOCK_NAME = "run-create.lock"


class RunCreationLockTimeout(TimeoutError):
    """The run creation lock stayed busy longer than the timeout."""


class RunLock:
    """A held per-run ``flock``; :meth:`release` is idempotent and thread-safe."""

    def __init__(self, kind: RunKind, run_id: int, fd: int, path: Path) -> None:
        self.kind: RunKind = kind
        self.run_id = run_id
        self.path = path
        self._fd: int | None = fd
        self._lock = threading.Lock()

    def release(self) -> None:
        with self._lock:
            fd, self._fd = self._fd, None
        if fd is None:
            return
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            logger.debug("flock(LOCK_UN) failed for {}", self.path)
        finally:
            with contextlib.suppress(OSError):
                os.close(fd)


def run_lock_path(kind: RunKind, run_id: int) -> Path:
    return paths.locks_dir() / f"run-{kind}-{int(run_id)}.lock"


def _open(path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    return os.open(str(path), os.O_RDWR | os.O_CREAT, 0o600)


def _try_flock(fd: int) -> bool:
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
            return False
        raise
    return True


@contextlib.contextmanager
def run_creation_lock(
    timeout: float = 30.0, *, poll_interval: float = 0.05
) -> Iterator[None]:
    """Hold the process-wide lock under which runs are created and claimed.

    Raises:
        RunCreationLockTimeout: still busy after *timeout* seconds.
    """
    path = paths.locks_dir() / _CREATION_LOCK_NAME
    fd = _open(path)
    try:
        deadline = time.monotonic() + timeout
        while not _try_flock(fd):
            if time.monotonic() >= deadline:
                raise RunCreationLockTimeout(
                    f"run creation lock {path} still busy after {timeout:.0f}s"
                )
            time.sleep(poll_interval)
        try:
            yield
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        with contextlib.suppress(OSError):
            os.close(fd)


def try_acquire_run_lock(kind: RunKind, run_id: int) -> RunLock | None:
    """Take the run's lock without waiting; ``None`` when another holder has it."""
    path = run_lock_path(kind, run_id)
    fd = _open(path)
    try:
        acquired = _try_flock(fd)
    except BaseException:
        os.close(fd)
        raise
    if not acquired:
        os.close(fd)
        return None
    return RunLock(kind, run_id, fd, path)


def acquire_run_lock(
    kind: RunKind, run_id: int, *, timeout: float = 2.0, poll_interval: float = 0.01
) -> RunLock:
    """Take the lock of a run being created (call inside :func:`run_creation_lock`).

    A new id has no owner, but the rows are already visible, so a status
    probe (:func:`is_run_lock_held`) may hold the lock for an instant; that
    is waited out for up to *timeout* seconds.

    Raises:
        RuntimeError: the lock stayed held, which means the id is owned by
            someone else.
    """
    deadline = time.monotonic() + timeout
    while (lock := try_acquire_run_lock(kind, run_id)) is None:
        if time.monotonic() >= deadline:
            raise RuntimeError(f"run lock for {kind} run {run_id} is already held")
        time.sleep(poll_interval)
    return lock


def is_run_lock_held(kind: RunKind, run_id: int) -> bool | None:
    """Whether some process holds the run's lock; ``None`` when it never had one."""
    if not run_lock_path(kind, run_id).exists():
        return None
    lock = try_acquire_run_lock(kind, run_id)
    if lock is None:
        return True
    lock.release()
    return False


__all__ = [
    "RunCreationLockTimeout",
    "RunKind",
    "RunLock",
    "acquire_run_lock",
    "is_run_lock_held",
    "run_creation_lock",
    "run_lock_path",
    "try_acquire_run_lock",
]
