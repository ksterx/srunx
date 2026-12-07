"""Run locks of Web plain runs, held until the run's row is final.

A Web plain run is submitted inside the request (every job goes to SLURM
with its dependencies); afterwards the run's status is driven by the
``ActiveWatchPoller`` of the Web process through the run's ``workflow_run``
watch. The request therefore creates the row while it holds the creation
lock, takes the run lock, and, when this process runs that poller, hands
the lock to :data:`RUN_LOCK_KEEPER` when it returns (otherwise it releases
it then). The keeper releases a lock once the row is final
(``completed`` / ``failed`` / ``cancelled``), so a free lock on a
non-terminal Web run means no Web process is following it.

At startup, :func:`adopt_open_web_runs` takes over the Web plain runs a
previous process left unfinished but whose watch is still open, since this
process's poller finalizes them; it runs only when that poller runs.
"""

from __future__ import annotations

import threading
import time

from srunx.common.logging import get_logger
from srunx.runtime.workflow.cancel import TERMINAL_STATUSES
from srunx.runtime.workflow.run_lock import (
    RunCreationLockTimeout,
    RunKind,
    RunLock,
    claim_run_lock,
    run_creation_lock,
)

logger = get_logger(__name__)

_TABLES: dict[RunKind, str] = {"workflow": "workflow_runs", "sweep": "sweep_runs"}


def _is_final(kind: RunKind, run_id: int) -> bool:
    """Whether the run's row is final (or gone); ``False`` when unreadable."""
    from srunx.observability.storage.connection import get_db_path, open_connection

    try:
        if not get_db_path().exists():
            return True
        conn = open_connection()
        try:
            row = conn.execute(
                f"SELECT status FROM {_TABLES[kind]} WHERE id = ?", (run_id,)
            ).fetchone()
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001 — keep the lock, look again later
        logger.debug("status read for {} run {} failed: {!r}", kind, run_id, exc)
        return False
    return row is None or row[0] in TERMINAL_STATUSES


class RunLockKeeper:
    """Holds run locks and releases each once its run's row is final.

    A daemon thread checks the held runs every ``poll_seconds`` and stops
    when it holds none.
    """

    def __init__(self, *, poll_seconds: float = 5.0) -> None:
        self._poll_seconds = poll_seconds
        self._lock = threading.Lock()
        self._held: dict[tuple[RunKind, int], RunLock] = {}
        self._thread: threading.Thread | None = None

    def keep(self, lock: RunLock) -> None:
        with self._lock:
            self._held[(lock.kind, lock.run_id)] = lock
            if self._thread is None:
                self._thread = threading.Thread(
                    target=self._loop, name="srunx-run-lock-keeper", daemon=True
                )
                self._thread.start()

    def is_keeping(self, kind: RunKind, run_id: int) -> bool:
        with self._lock:
            return (kind, run_id) in self._held

    def release_finished(self) -> int:
        """Release the locks of runs whose row is final; return how many."""
        with self._lock:
            keys = list(self._held)
        released = 0
        for kind, run_id in keys:
            if not _is_final(kind, run_id):
                continue
            with self._lock:
                lock = self._held.pop((kind, run_id), None)
            if lock is not None:
                lock.release()
                released += 1
        return released

    def release_all(self) -> None:
        """Release every lock as is (the process stops following the runs)."""
        with self._lock:
            locks = list(self._held.values())
            self._held.clear()
        for lock in locks:
            lock.release()

    def _loop(self) -> None:
        while True:
            time.sleep(self._poll_seconds)
            try:
                self.release_finished()
            except Exception as exc:  # noqa: BLE001 — keep watching
                logger.warning("run lock keeper pass failed: {!r}", exc)
            with self._lock:
                if not self._held:
                    self._thread = None
                    return


RUN_LOCK_KEEPER = RunLockKeeper()


def adopt_open_web_runs(keeper: RunLockKeeper = RUN_LOCK_KEEPER) -> list[int]:
    """Own the unfinished Web plain runs nobody holds; return their ids.

    Only runs with an open ``workflow_run`` watch are taken: those are the
    ones this process's poller will finalize. Claimed under the creation
    lock, like the sweep reconciler, so a run whose creator has not yet
    taken its lock is never seen unowned.
    """
    from srunx.observability.storage.connection import initialized_connection

    placeholders = ",".join("?" for _ in TERMINAL_STATUSES)
    adopted: list[int] = []
    try:
        with run_creation_lock():
            with initialized_connection() as conn:
                rows = conn.execute(
                    "SELECT wr.id FROM workflow_runs wr "
                    "WHERE wr.triggered_by = 'web' AND wr.sweep_run_id IS NULL "
                    f"AND wr.status NOT IN ({placeholders}) "
                    "AND EXISTS (SELECT 1 FROM watches w "
                    "WHERE w.kind = 'workflow_run' "
                    "AND w.target_ref = 'workflow_run:' || wr.id "
                    "AND w.closed_at IS NULL) "
                    "ORDER BY wr.id",
                    tuple(sorted(TERMINAL_STATUSES)),
                ).fetchall()
            for (run_id,) in rows:
                lock = claim_run_lock("workflow", int(run_id))
                if lock is None:
                    continue  # a live process still follows it
                keeper.keep(lock)
                adopted.append(int(run_id))
    except RunCreationLockTimeout as exc:
        logger.warning("no Web run adoption this time: {}", exc)
    return adopted


__all__ = ["RUN_LOCK_KEEPER", "RunLockKeeper", "adopt_open_web_runs"]
