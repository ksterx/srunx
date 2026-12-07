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

from srunx.common.exceptions import SchedulerCommandDeniedError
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


@dataclass(frozen=True)
class PollOutcome[T]:
    """Result of :func:`poll_until`: the last observed value and why it stopped."""

    value: T | None
    satisfied: bool
    timed_out: bool
    elapsed_seconds: float


async def poll_until[T](
    query: Callable[[], T | None],
    done: Callable[[T], bool],
    *,
    timeout: float,
    interval: float,
    sleep: Callable[[float], Awaitable[None]] = anyio.sleep,
    clock: Callable[[], float] = time.monotonic,
    what: str = "value",
) -> PollOutcome[T]:
    """Poll *query* (in a worker thread) until ``done(value)`` or *timeout*.

    A ``None`` result means "nothing observed yet" and never satisfies *done*.
    The first query's error propagates (a bad cluster or transport should
    fail at once), and so does a denied command on any poll (retrying cannot
    help); another error in a later poll is logged and the wait continues,
    so one SSH hiccup does not end a long wait. On timeout the last observed
    value is returned with ``timed_out=True``.

    Raises:
        ValueError: *timeout* is negative or above :data:`MAX_WAIT_SECONDS`,
            or *interval* is not positive.
    """
    if timeout < 0 or timeout > MAX_WAIT_SECONDS:
        raise ValueError(f"timeout must be between 0 and {MAX_WAIT_SECONDS} seconds")
    if interval <= 0:
        raise ValueError("interval must be positive")

    start = clock()
    last: T | None = None
    first = True
    while True:
        try:
            observed = await anyio.to_thread.run_sync(query)
        except Exception as exc:  # noqa: BLE001 - tolerated after the first poll
            if first or isinstance(exc, SchedulerCommandDeniedError):
                raise
            logger.warning("wait poll for {} failed: {}", what, exc)
        else:
            if observed is not None:
                last = observed
        first = False

        elapsed = clock() - start
        if last is not None and done(last):
            return PollOutcome(last, True, False, elapsed)
        remaining = timeout - elapsed
        if remaining <= 0:
            return PollOutcome(last, False, True, elapsed)
        await sleep(min(interval, remaining))


async def wait_for_terminal(
    query: Callable[[], JobSnapshot | None],
    job_id: str,
    *,
    timeout: float,
    interval: float,
    sleep: Callable[[float], Awaitable[None]] = anyio.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> WaitOutcome:
    """Poll until the job is terminal or *timeout* seconds have passed.

    ``UNKNOWN`` and a missing job are non-terminal; see :func:`poll_until`
    for error handling and the timeout cap.
    """
    outcome = await poll_until(
        query,
        lambda snap: snap.status in SLURM_TERMINAL_JOB_STATES,
        timeout=timeout,
        interval=interval,
        sleep=sleep,
        clock=clock,
        what=f"job {job_id}",
    )
    return WaitOutcome(
        job_id,
        outcome.value.status if outcome.value is not None else None,
        outcome.satisfied,
        outcome.timed_out,
        outcome.elapsed_seconds,
    )
