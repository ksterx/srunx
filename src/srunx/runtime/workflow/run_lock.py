"""Per-run ownership locks for workflow runs and sweeps.

Every plain run and sweep, whichever surface started it, is owned by the
process that holds its run lock (an ``flock`` on
``<state_dir>/locks/run-<kind>-<id>.lock``): the MCP server's background
worker, the CLI process running ``srunx flow run``, or the Web process (its
sweep task, or, for a plain run, the keeper that holds the lock until the
poller has finalized the run). Sweep cells are owned through their sweep
and have no lock of their own. :mod:`srunx.runtime.workflow.ownership` holds
the helpers the CLI and Web use. Three rules make that ownership observable
from other processes:

* **Ownership precedes visibility.** Rows are created while
  :func:`run_creation_lock` is held, and the creator takes the run lock before
  releasing it. Anyone that follows the same protocol (the sweep reconciler,
  Web run adoption) therefore never sees a new run whose lock is still free.
* **An owner finalizes before it releases.** The run's status is final
  before its lock is released, so a free lock on a non-terminal run means
  the owner is gone, not that the run just finished.
* **Process death is visible.** The kernel drops an ``flock`` when its holder
  dies, so a non-terminal run whose lock can be acquired has no owner
  (:func:`is_run_lock_held` is ``False``). Lock files of owned runs are
  never deleted. The absence of a lock file means the run never had an
  owner lock (it was created before every surface took one). A probe never
  creates one, and a lock :func:`claim_run_lock` had to create is removed
  when released.

Removal happens while the lock is still held, and every locker checks after
``flock`` that the path still names the file it locked (and retries
otherwise), so a locker that opened the file just before it was removed
never mistakes the stale file for the run's lock.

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

    def __init__(
        self,
        kind: RunKind,
        run_id: int,
        fd: int,
        path: Path,
        *,
        remove_on_release: bool = False,
    ) -> None:
        self.kind: RunKind = kind
        self.run_id = run_id
        self.path = path
        self._fd: int | None = fd
        self._remove_on_release = remove_on_release
        self._lock = threading.Lock()

    def release(self) -> None:
        with self._lock:
            fd, self._fd = self._fd, None
        if fd is None:
            return
        try:
            if self._remove_on_release and _is_current(self.path, fd):
                with contextlib.suppress(OSError):
                    os.unlink(self.path)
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


def _is_current(path: Path, fd: int) -> bool:
    """Whether *path* still names the file open as *fd*."""
    try:
        on_disk = os.stat(path)
    except FileNotFoundError:
        return False
    held = os.fstat(fd)
    return (on_disk.st_dev, on_disk.st_ino) == (held.st_dev, held.st_ino)


def _flock_run_file(path: Path, *, create: bool) -> tuple[int | None, bool]:
    """Lock the run lock file currently at *path* without waiting.

    Returns ``(fd, created)``; ``fd`` is ``None`` when another holder has
    the lock, ``created`` whether this call created the file.

    Raises:
        FileNotFoundError: no lock file and *create* is false.
    """
    while True:
        created = False
        try:
            fd = os.open(str(path), os.O_RDWR)
        except FileNotFoundError:
            if not create:
                raise
            path.parent.mkdir(parents=True, exist_ok=True)
            try:
                fd = os.open(str(path), os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
            except FileExistsError:
                continue
            created = True
        try:
            if not _try_flock(fd):
                os.close(fd)
                return None, False
            if _is_current(path, fd):
                return fd, created
        except BaseException:
            os.close(fd)
            raise
        os.close(fd)  # removed after we opened it: look again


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
    """Take the run's lock without waiting; ``None`` when another holder has it.

    The lock file is created if needed and kept after release: use this only
    for runs this process owns from creation.
    """
    path = run_lock_path(kind, run_id)
    fd, _ = _flock_run_file(path, create=True)
    if fd is None:
        return None
    return RunLock(kind, run_id, fd, path)


def claim_run_lock(kind: RunKind, run_id: int) -> RunLock | None:
    """Take an existing run's lock to own it for a while; ``None`` when held.

    For a run with a lock file (a run whose owner died) the file is kept
    after release, so the run stays orphan-detectable. For a run that never
    had one (created before every surface took a run lock) the file is
    created for the claim and removed on release, so the run looks lockless
    again afterwards instead of being reported orphaned while a process that
    predates run locks still runs it.
    """
    path = run_lock_path(kind, run_id)
    fd, created = _flock_run_file(path, create=True)
    if fd is None:
        return None
    return RunLock(kind, run_id, fd, path, remove_on_release=created)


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
    """Whether some process holds the run's lock; ``None`` when it never had one.

    Never creates the lock file.
    """
    try:
        fd, _ = _flock_run_file(run_lock_path(kind, run_id), create=False)
    except FileNotFoundError:
        return None
    if fd is None:
        return True
    RunLock(kind, run_id, fd, run_lock_path(kind, run_id)).release()
    return False


__all__ = [
    "RunCreationLockTimeout",
    "RunKind",
    "RunLock",
    "acquire_run_lock",
    "claim_run_lock",
    "is_run_lock_held",
    "run_creation_lock",
    "run_lock_path",
    "try_acquire_run_lock",
]
