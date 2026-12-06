"""Bounded, event-loop-friendly waiting for a job to reach a terminal state.

Unlike ``srunx watch jobs`` (a blocking CLI loop with signal handlers) this is
a coroutine: it sleeps with :func:`anyio.sleep`, runs each scheduler query in
a worker thread, installs no signal handler and has a hard timeout cap, so an
MCP server can keep answering other requests while a wait is pending.
"""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import anyio
import anyio.to_thread

from srunx.common.logging import get_logger
from srunx.slurm.protocols import JobSnapshot
from srunx.slurm.states import SLURM_TERMINAL_JOB_STATES

logger = get_logger(__name__)

MAX_WAIT_SECONDS = 1800


@dataclass(frozen=True)
class WaitOutcome:
    job_id: str
    status: str | None
    terminal: bool
    timed_out: bool
    elapsed_seconds: float


async def wait_for_terminal(
    query: Callable[[], JobSnapshot | None],
    job_id: str,
    *,
    timeout: float,
    interval: float,
    sleep: Callable[[float], Awaitable[None]] = anyio.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> WaitOutcome:
    """Poll *query* until the job is terminal or *timeout* seconds have passed.

    ``query`` runs in a worker thread. ``UNKNOWN`` and a missing job are
    non-terminal. The first query's error propagates (a bad cluster or
    transport should fail at once); an error in a later poll is logged and the
    wait continues, so one SSH hiccup does not end a long wait. On timeout the
    last observed status is returned with ``timed_out=True``.

    Raises:
        ValueError: *timeout* is negative or above :data:`MAX_WAIT_SECONDS`,
            or *interval* is not positive.
    """
    if timeout < 0 or timeout > MAX_WAIT_SECONDS:
        raise ValueError(f"timeout must be between 0 and {MAX_WAIT_SECONDS} seconds")
    if interval <= 0:
        raise ValueError("interval must be positive")

    start = clock()
    status: str | None = None
    first = True
    while True:
        try:
            snap = await anyio.to_thread.run_sync(query)
        except Exception as exc:  # noqa: BLE001 - tolerated after the first poll
            if first:
                raise
            logger.warning("wait poll for job {} failed: {}", job_id, exc)
        else:
            if snap is not None:
                status = snap.status
        first = False

        elapsed = clock() - start
        if status in SLURM_TERMINAL_JOB_STATES:
            return WaitOutcome(job_id, status, True, False, elapsed)
        remaining = timeout - elapsed
        if remaining <= 0:
            return WaitOutcome(job_id, status, False, True, elapsed)
        await sleep(min(interval, remaining))
