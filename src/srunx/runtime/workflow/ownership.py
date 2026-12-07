"""Lock ownership for runs a caller creates and drives itself.

Every run is owned by the process that holds its run lock
(:mod:`srunx.runtime.workflow.run_lock`). The MCP server wires this up in
its tool call; the CLI runner, the sweep orchestrator and the Web services
use these two helpers to follow the same protocol:

* :func:`create_owned_run` creates the rows under
  :func:`~srunx.runtime.workflow.run_lock.run_creation_lock` and takes the
  run lock before releasing it (ownership precedes visibility).
* :func:`release_when_final` releases the lock only after the run's status
  is final: a return leaves the status to the run itself, a
  :class:`WorkflowCancelled` ends it ``cancelled`` and any other
  :class:`Exception` ends it ``failed``. A ``BaseException`` that is not an
  ``Exception`` (``KeyboardInterrupt``, ``SystemExit``, task cancellation
  at shutdown) is a teardown: the status is left as it is and the run
  reads as orphaned afterwards, like a run whose process was killed, so the
  sweep reconciler can still resume a sweep left that way.
"""

from __future__ import annotations

import contextlib
import functools
import time
from collections.abc import Callable, Iterator

from srunx.common.logging import get_logger
from srunx.runtime.workflow.control import RunKind, WorkflowCancelled
from srunx.runtime.workflow.run_lock import (
    RunLock,
    acquire_run_lock,
    run_creation_lock,
)

logger = get_logger(__name__)


def create_owned_run(kind: RunKind, create: Callable[[], int]) -> tuple[int, RunLock]:
    """Run *create* (which inserts the rows and returns the id) and own the run.

    Taking the run lock is part of creating the run: if it fails, the rows
    just created are finalized ``failed`` (a sweep's pending cells are
    drained) while the creation lock is still held, so nobody (the sweep
    reconciler included) ever picks up a run without its creator.

    Raises:
        RunCreationLockTimeout: the creation lock stayed busy.
        RuntimeError: the new id's lock is held by someone else.
        OSError: the lock file could not be created or locked.
    """
    with run_creation_lock():
        run_id = create()
        try:
            lock = acquire_run_lock(kind, run_id)
        except BaseException as exc:
            _finalize_failed(kind, run_id, f"could not take the run lock: {exc!r}")
            raise
        return run_id, lock


# A final-status write can fail transiently (``database is locked``).
FINALIZE_ATTEMPTS = 3
FINALIZE_BACKOFF_SECONDS = 0.1


def _with_retries(kind: RunKind, run_id: int, write: Callable[[], None]) -> None:
    """Run *write* up to :data:`FINALIZE_ATTEMPTS` times; log the last failure."""
    for attempt in range(1, FINALIZE_ATTEMPTS + 1):
        try:
            write()
            return
        except Exception as exc:  # noqa: BLE001 — never mask the original error
            if attempt == FINALIZE_ATTEMPTS:
                logger.warning(
                    "could not finalize {} run {} after {} tries: {!r}",
                    kind,
                    run_id,
                    attempt,
                    exc,
                )
                return
            time.sleep(FINALIZE_BACKOFF_SECONDS * attempt)


def _finalize_failed(kind: RunKind, run_id: int, error: str) -> None:
    from srunx.runtime.workflow import background

    _with_retries(
        kind, run_id, functools.partial(background.finalize_failed, kind, run_id, error)
    )


def finalize_after(kind: RunKind, run_id: int, exc: BaseException) -> None:
    """Record the final status a run gets when it stops with *exc* (best effort).

    Never overwrites a final status, so a ``failed`` the run recorded itself
    or a ``cancelled`` written by the cancel service stays. A failed write
    is retried; if every try fails the run is left as it is (and reads as
    orphaned once its lock is released).
    """
    from srunx.runtime.workflow import background

    if isinstance(exc, WorkflowCancelled):
        _with_retries(
            kind, run_id, functools.partial(background.finalize_cancelled, kind, run_id)
        )
    elif isinstance(exc, Exception):
        _finalize_failed(kind, run_id, str(exc) or repr(exc))


@contextlib.contextmanager
def release_when_final(kind: RunKind, run_id: int, lock: RunLock) -> Iterator[None]:
    """Finalize the run on an error (see :func:`finalize_after`), then release."""
    try:
        yield
    except BaseException as exc:
        finalize_after(kind, run_id, exc)
        raise
    finally:
        lock.release()


__all__ = ["create_owned_run", "finalize_after", "release_when_final"]
