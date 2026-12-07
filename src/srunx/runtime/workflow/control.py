"""Cooperative cancel for one workflow run or sweep.

A :class:`RunControl` is shared by everything that acts for one run: the
runner checks it before each submission and each retry, the executors submit
under its lock and poll it while monitoring, and the cancel service takes the
same lock before it collects job ids. That lock is what keeps a job submitted
in the middle of a cancel from escaping it (the cancel waits until the job
and its id are recorded).

A cancel is seen in two ways: the in-process event (set by
:meth:`RunControl.request_cancel`), and the run's DB row, read at most every
``db_poll_seconds`` (or at once with ``fresh=True``), so a cancel issued by
the Web UI or another MCP process stops the run too.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Literal

from srunx.common.exceptions import WorkflowError
from srunx.common.logging import get_logger

logger = get_logger(__name__)

RunKind = Literal["workflow", "sweep"]


class WorkflowCancelled(WorkflowError):
    """The run was cancelled; raised instead of submitting or waiting further."""


class RunControl:
    """Cancel signal, submission lock and submitted job ids of one run.

    ``kind="workflow"`` covers plain runs and sweep cells: the run's row is
    cancelled when its status is ``cancelled``. A sweep's
    ``cancel_requested_at`` does not count for a cell: it only asks for the
    pending cells to be drained (the CLI's first Ctrl+C), while a cancel
    that stops running cells marks their rows (or sets the shared event).
    ``kind="sweep"`` reads the sweep row.

    A cancel read from the DB is remembered by this control only; it never
    sets ``cancel_event``, which a sweep shares with all of its cells (one
    cell cancelled on its own must not stop the others).
    """

    def __init__(
        self,
        *,
        kind: RunKind,
        run_id: int,
        cancel_event: threading.Event | None = None,
        db_poll_seconds: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.kind: RunKind = kind
        self.run_id = run_id
        self._event = cancel_event if cancel_event is not None else threading.Event()
        self._db_poll_seconds = db_poll_seconds
        self._clock = clock
        self._last_db_read: float | None = None
        self._db_cancelled = False
        self._submission_lock = threading.Lock()
        self._ids_lock = threading.Lock()
        self._submitted: list[str] = []

    @property
    def cancel_event(self) -> threading.Event:
        return self._event

    def is_cancelled(self, *, fresh: bool = False) -> bool:
        """True once the event is set or the DB row says the run is cancelled.

        ``fresh=True`` reads the DB now instead of within ``db_poll_seconds``
        of the last read. Use it before treating a job failure as a failure:
        a cancel from another process is persisted before its ``scancel``, so
        a job ended by that ``scancel`` is always seen as the cancel.
        """
        if self._event.is_set() or self._db_cancelled:
            return True
        now = self._clock()
        if (
            not fresh
            and self._last_db_read is not None
            and now - self._last_db_read < self._db_poll_seconds
        ):
            return False
        self._last_db_read = now
        if self._read_db_cancelled():
            self._db_cancelled = True
        return self._db_cancelled

    def raise_if_cancelled(self, *, fresh: bool = False) -> None:
        if self.is_cancelled(fresh=fresh):
            raise WorkflowCancelled(f"{self.kind} run {self.run_id} was cancelled")

    def wait(self, seconds: float) -> bool:
        """Sleep up to *seconds*, returning early (True) on an in-process cancel.

        Returns whether the run is cancelled afterwards, which also covers a
        cancel recorded in the DB.
        """
        if seconds > 0:
            self._event.wait(seconds)
        return self.is_cancelled()

    @contextmanager
    def submission(self) -> Iterator[None]:
        """Hold the submission lock; refuse to start once the run is cancelled.

        Wrap "sbatch + DB record + :meth:`record_submitted`" in this so a
        concurrent :meth:`request_cancel` either prevents the submission or
        waits until its job id is recorded.
        """
        with self._submission_lock:
            self.raise_if_cancelled()
            yield

    def record_submitted(self, job_id: str) -> None:
        with self._ids_lock:
            if job_id not in self._submitted:
                self._submitted.append(job_id)

    @property
    def submitted_ids(self) -> tuple[str, ...]:
        with self._ids_lock:
            return tuple(self._submitted)

    def request_cancel(self) -> None:
        """Set the event, then wait out any submission already in progress."""
        self._event.set()
        with self._submission_lock:
            pass

    def _read_db_cancelled(self) -> bool:
        try:
            from srunx.observability.storage.connection import (
                get_db_path,
                open_connection,
            )

            if not get_db_path().exists():
                return False
            conn = open_connection()
            try:
                if self.kind == "sweep":
                    row = conn.execute(
                        "SELECT status, cancel_requested_at FROM sweep_runs "
                        "WHERE id = ?",
                        (self.run_id,),
                    ).fetchone()
                else:
                    row = conn.execute(
                        "SELECT status, NULL AS cancel_requested_at "
                        "FROM workflow_runs WHERE id = ?",
                        (self.run_id,),
                    ).fetchone()
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001 — a DB hiccup is not a cancel
            logger.debug("run control DB read failed: {!r}", exc)
            return False
        if row is None:
            return False
        return row["status"] == "cancelled" or row["cancel_requested_at"] is not None


__all__ = ["RunControl", "RunKind", "WorkflowCancelled"]
