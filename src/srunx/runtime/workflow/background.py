"""Background workflow runs owned by a long-lived process (the MCP server).

The tool call that starts a run does everything that can fail fast
(validation, approval, locks, rsync, row creation) and then hands the
transferable resources to :meth:`BackgroundRunRegistry.start`: the SSH pool /
adapter close, the mount locks and the run lock, in one ``ExitStack``. The
worker thread runs the target inside the copied context it was given and
closes those resources when the target ends, whatever the outcome.

ContextVar scopes (``project_scope`` / ``activate_config``) are never
handed over: a token created in the tool call's context cannot be reset from
another, so the target enters its own.

Outcome handling, in order, before the resources (and so the run lock) are
released:

* return: ``result`` is recorded.
* :class:`WorkflowCancelled`: ``on_cancelled`` (the row ends ``cancelled``
  unless the cancel service already wrote it); never ``on_failure``.
* any other exception: ``on_failure`` (the row ends ``failed``) and
  ``error``, so a handled failure is never reported as orphaned.

A finished run keeps its exception's type and message only (the traceback
and chained exceptions are dropped, since their frames would keep the
runner, workflow and SSH pool alive), and its entry is evicted once it has
been finished for ``finished_ttl_seconds`` or when more than
``max_finished`` finished entries exist; its status stays in the DB.

The registry also records which ``(cluster, mount)`` pairs a run holds, from
the moment each mount lock is acquired, so other tool calls can refuse at
once instead of waiting for the flock to time out.
"""

from __future__ import annotations

import contextlib
import contextvars
import functools
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from srunx.common.logging import get_logger
from srunx.runtime.workflow.control import RunControl, RunKind, WorkflowCancelled

logger = get_logger(__name__)


@dataclass
class MountOwner:
    """Who holds a mount; ``kind`` / ``run_id`` are filled in once rows exist."""

    tool: str
    kind: RunKind | None = None
    run_id: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {"tool": self.tool, "kind": self.kind, "run_id": self.run_id}


@dataclass
class BackgroundRun:
    kind: RunKind
    run_id: int
    cluster: str
    held_mounts: tuple[tuple[str, str], ...]
    control: RunControl
    done: threading.Event = field(default_factory=threading.Event)
    result: dict[str, Any] | None = None
    error: str | None = None
    exception: BaseException | None = None
    cancelled: bool = False
    thread: threading.Thread | None = None
    finished_at: float | None = None

    def is_alive(self) -> bool:
        return not self.done.is_set()


class BackgroundRunRegistry:
    """In-process registry of background runs and the mounts they hold."""

    def __init__(
        self,
        *,
        finished_ttl_seconds: float = 3600.0,
        max_finished: int = 64,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._lock = threading.Lock()
        self._runs: dict[tuple[str, int], BackgroundRun] = {}
        self._mounts: dict[tuple[str, str], MountOwner] = {}
        self._finished_ttl = finished_ttl_seconds
        self._max_finished = max_finished
        self._clock = clock

    # -- runs ---------------------------------------------------------------

    def start(
        self,
        *,
        kind: RunKind,
        run_id: int,
        cluster: str,
        held_mounts: tuple[tuple[str, str], ...],
        control: RunControl,
        resources: contextlib.ExitStack,
        target: Callable[[RunControl], dict[str, Any]],
        on_failure: Callable[[BaseException], None],
        on_cancelled: Callable[[], None],
        context: contextvars.Context,
    ) -> BackgroundRun:
        """Run *target* on a daemon thread inside *context*.

        *resources* holds only transferable resources; they are closed when
        the target ends, after the matching finalizer. If the thread cannot
        be started the failure finalizer runs and the resources are closed
        here before the error propagates.
        """
        run = BackgroundRun(
            kind=kind,
            run_id=run_id,
            cluster=cluster,
            held_mounts=held_mounts,
            control=control,
        )

        def work() -> None:
            try:
                run.result = target(control)
            except WorkflowCancelled:
                run.cancelled = True
                _guarded("on_cancelled", kind, run_id, on_cancelled)
            except BaseException as exc:  # noqa: BLE001 — every outcome is finalized
                run.exception = exc
                run.error = str(exc) or repr(exc)
                _guarded("on_failure", kind, run_id, functools.partial(on_failure, exc))
            finally:
                try:
                    resources.close()
                except Exception as exc:  # noqa: BLE001 — cleanup only
                    logger.warning(
                        "releasing resources of {} run {} failed: {!r}",
                        kind,
                        run_id,
                        exc,
                    )
                if run.exception is not None:
                    _drop_traceback(run.exception)
                run.finished_at = self._clock()
                run.done.set()

        thread = threading.Thread(
            target=context.run,
            args=(work,),
            name=f"srunx-{kind}-run-{run_id}",
            daemon=True,
        )
        run.thread = thread
        with self._lock:
            self._evict_finished()
            self._runs[(kind, run_id)] = run
        try:
            thread.start()
        except BaseException as exc:
            with self._lock:
                self._runs.pop((kind, run_id), None)
            _guarded("on_failure", kind, run_id, functools.partial(on_failure, exc))
            resources.close()
            raise
        return run

    def get(self, kind: RunKind, run_id: int) -> BackgroundRun | None:
        with self._lock:
            self._evict_finished()
            return self._runs.get((kind, run_id))

    def _evict_finished(self) -> None:
        """Drop finished runs past the TTL, then the oldest beyond the cap."""
        finished = sorted(
            (
                (run.finished_at, key)
                for key, run in self._runs.items()
                if run.finished_at is not None
            ),
        )
        expired_before = self._clock() - self._finished_ttl
        excess = len(finished) - self._max_finished
        for index, (finished_at, key) in enumerate(finished):
            if index < excess or finished_at <= expired_before:
                del self._runs[key]

    # -- held mounts --------------------------------------------------------

    def claim_mount(
        self, profile: str, mount: str, *, owner: MountOwner
    ) -> Callable[[], None]:
        """Record that *owner* holds ``(profile, mount)``; returns the release."""
        key = (profile, mount)
        with self._lock:
            self._mounts[key] = owner

        def release() -> None:
            with self._lock:
                if self._mounts.get(key) is owner:
                    del self._mounts[key]

        return release

    def holder_of(self, profile: str, mount: str) -> MountOwner | None:
        with self._lock:
            return self._mounts.get((profile, mount))


def _drop_traceback(exc: BaseException) -> None:
    """Keep *exc*'s type and message; drop the frames it would keep alive."""
    exc.__traceback__ = None
    exc.__cause__ = None
    exc.__context__ = None


def _guarded(what: str, kind: str, run_id: int, call: Callable[[], None]) -> None:
    try:
        call()
    except Exception as exc:  # noqa: BLE001 — must not prevent the cleanup
        logger.warning("{} of {} run {} failed: {!r}", what, kind, run_id, exc)


REGISTRY = BackgroundRunRegistry()


# -- DB finalizers ------------------------------------------------------------


def _current_status(conn: Any, table: str, row_id: int) -> str | None:
    row = conn.execute(f"SELECT status FROM {table} WHERE id = ?", (row_id,)).fetchone()
    return None if row is None else str(row[0])


def _transition_from_current(
    conn: Any, run_id: int, to_status: str, *, error: str | None = None
) -> None:
    """Move a workflow run from whatever non-terminal status it has (one retry)."""
    from srunx.observability.storage.connection import transaction
    from srunx.observability.storage.repositories.base import now_iso
    from srunx.runtime.sweep.state_service import WorkflowRunStateService
    from srunx.runtime.workflow.cancel import TERMINAL_STATUSES

    for _ in range(2):
        with transaction(conn, "IMMEDIATE"):
            status = _current_status(conn, "workflow_runs", run_id)
            if status is None or status in TERMINAL_STATUSES:
                return
            if WorkflowRunStateService.update(
                conn=conn,
                workflow_run_id=run_id,
                from_status=status,
                to_status=to_status,
                error=error,
                completed_at=now_iso(),
            ):
                return


def finalize_failed(kind: RunKind, run_id: int, error: str) -> None:
    """Leave a plain run or sweep ``failed`` with *error* (never over a final status).

    A sweep is first cancelled and drained (no pending cell is left, running
    cells end ``failed``), then marked ``failed``.
    """
    from srunx.observability.storage.connection import (
        initialized_connection,
        transaction,
    )
    from srunx.observability.storage.repositories.base import now_iso
    from srunx.observability.storage.repositories.sweep_runs import (
        SweepRunRepository,
    )

    with initialized_connection() as conn:
        if kind == "workflow":
            _transition_from_current(conn, run_id, "failed", error=error)
            return

        from srunx.runtime.sweep.orchestrator import drain_sweep_pending_cells

        with transaction(conn, "IMMEDIATE"):
            SweepRunRepository(conn).request_cancel(run_id)
        drain_sweep_pending_cells(run_id)
        running = [
            int(r[0])
            for r in conn.execute(
                "SELECT id FROM workflow_runs WHERE sweep_run_id = ? AND status = 'running'",
                (run_id,),
            ).fetchall()
        ]
        for cell_id in running:
            _transition_from_current(conn, cell_id, "failed", error=error)
        with transaction(conn, "IMMEDIATE"):
            conn.execute(
                "UPDATE sweep_runs SET status = 'failed', error = ?, "
                "completed_at = COALESCE(completed_at, ?) "
                "WHERE id = ? AND status NOT IN ('completed', 'failed')",
                (error, now_iso(), run_id),
            )


def finalize_cancelled(kind: RunKind, run_id: int) -> None:
    """Leave a run that stopped because of a cancel ``cancelled``.

    Conditional on the current status, so a ``cancelled`` written by the
    cancel service stays and nothing ever becomes ``failed`` here.
    """
    from srunx.observability.storage.connection import (
        initialized_connection,
        transaction,
    )
    from srunx.observability.storage.repositories.sweep_runs import (
        SweepRunRepository,
    )

    with initialized_connection() as conn:
        if kind == "workflow":
            _transition_from_current(conn, run_id, "cancelled")
            return
        from srunx.runtime.sweep.orchestrator import drain_sweep_pending_cells

        with transaction(conn, "IMMEDIATE"):
            SweepRunRepository(conn).request_cancel(run_id)
        drain_sweep_pending_cells(run_id)


__all__ = [
    "REGISTRY",
    "BackgroundRun",
    "BackgroundRunRegistry",
    "MountOwner",
    "finalize_cancelled",
    "finalize_failed",
]
