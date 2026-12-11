"""Active-watch producer poller.

The :class:`ActiveWatchPoller` walks every open row in ``watches``, asks
the SLURM backend for the current state of the referenced job(s), and
translates observed transitions into:

1. an append-only row in ``job_state_transitions`` (SSOT for status
   history, R6.1),
2. an ``UPDATE`` on ``jobs`` with the lifecycle timestamps,
3. a new row in ``events`` (``INSERT OR IGNORE`` on
   ``(kind, source_ref, payload_hash)`` — producer-side dedup),
4. zero-or-more rows in ``deliveries`` via
   :meth:`srunx.observability.notifications.service.NotificationService.fan_out`,
5. an automatic ``watches.close()`` once the job reaches a terminal
   state (so subsequent cycles do not re-query SLURM for jobs that
   have already finished).

Workflow-run watches are aggregated from their child jobs per R2
(any CANCELLED → ``cancelled``; any other end state but COMPLETED →
``failed``; all COMPLETED → ``completed``; any started and unfinished →
``running``; otherwise ``pending``). See
:meth:`ActiveWatchPoller._aggregate_workflow_status`.

Connection ownership
--------------------
The poller owns a short-lived sqlite3 connection per cycle. It opens
one at the top of :meth:`run_cycle`, routes all reads and writes
through it, and closes it in ``finally`` — this isolates the
producer from FastAPI request connections and keeps WAL fsyncs off
the hot web path.

Single-process assumption
-------------------------
Phase 1 deployment is single-process: exactly one
:class:`ActiveWatchPoller` instance (started from the FastAPI lifespan
or the CLI worker) drives all open watches. Running more than one
instance — e.g. scaling FastAPI to multiple worker processes without
disabling the poller on all but one — would double-process each watch
because there is no per-watch claim / lease yet.

TODO (Phase 2): add a ``leased_until`` / ``worker_id`` sweep on
``watches`` before shipping multi-worker deployments, mirroring the
pattern already in :class:`~srunx.observability.monitoring.pollers.delivery_poller.DeliveryPoller`.
"""

from __future__ import annotations

import re
import sqlite3
import time
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

import anyio

from srunx.common.exceptions import SchedulerCommandDeniedError
from srunx.common.logging import get_logger
from srunx.domain.job_ids import base_job_id, has_positive_base, try_parse_job_id
from srunx.observability.notifications.service import NotificationService
from srunx.observability.storage.connection import open_connection, transaction
from srunx.observability.storage.models import WorkflowRunJob
from srunx.observability.storage.repositories.base import now_iso
from srunx.observability.storage.repositories.deliveries import DeliveryRepository
from srunx.observability.storage.repositories.endpoints import EndpointRepository
from srunx.observability.storage.repositories.events import EventRepository
from srunx.observability.storage.repositories.job_state_transitions import (
    JobStateTransitionRepository,
)
from srunx.observability.storage.repositories.jobs import JobRepository
from srunx.observability.storage.repositories.subscriptions import (
    SubscriptionRepository,
)
from srunx.observability.storage.repositories.watches import WatchRepository
from srunx.observability.storage.repositories.workflow_run_jobs import (
    WorkflowRunJobRepository,
)
from srunx.observability.storage.repositories.workflow_runs import WorkflowRunRepository
from srunx.runtime.sweep.state_service import WorkflowRunStateService
from srunx.slurm.array_state import PENDING_STATES, TERMINAL_STATES
from srunx.slurm.protocols import Client, JobSnapshot, QueueAnswer
from srunx.slurm.states import SLURM_TERMINAL_JOB_STATES

if TYPE_CHECKING:
    from srunx.transport.registry import TransportRegistry

logger = get_logger(__name__)


# Terminal workflow_run statuses per our own domain model.
_TERMINAL_WORKFLOW_RUN_STATUSES: frozenset[str] = frozenset(
    {"completed", "failed", "cancelled"}
)

# Child end states that fail a run: every end state srunx knows except
# success and cancel (#298). ``SPECIAL_EXIT``, ``REVOKED`` and the requeue
# states are not end states, the job may run again.
_FAILED_CHILD_STATES: frozenset[str] = TERMINAL_STATES - {"COMPLETED", "CANCELLED"}


NotificationServiceFactory = Callable[
    [
        WatchRepository,
        SubscriptionRepository,
        EventRepository,
        DeliveryRepository,
        EndpointRepository,
    ],
    NotificationService,
]


def _default_notification_service_factory(
    watch_repo: WatchRepository,
    subscription_repo: SubscriptionRepository,
    event_repo: EventRepository,
    delivery_repo: DeliveryRepository,
    endpoint_repo: EndpointRepository,
) -> NotificationService:
    return NotificationService(
        watch_repo=watch_repo,
        subscription_repo=subscription_repo,
        event_repo=event_repo,
        delivery_repo=delivery_repo,
        endpoint_repo=endpoint_repo,
    )


def _close_open_watches(
    watch_repo: WatchRepository, kind: str, target_ref: str
) -> None:
    """Close every open watch on *target_ref* (no event, no delivery)."""
    for watch in watch_repo.list_by_target(
        kind=kind, target_ref=target_ref, only_open=True
    ):
        if watch.id is not None:
            watch_repo.close(watch.id)


def _dt_to_iso(value: object) -> str | None:
    """Return an ISO string for a ``datetime`` (or ``None``).

    ``JobSnapshot`` fields may be ``None`` or ``datetime`` — both
    the repository writes and the event payload need ``str | None``.
    """
    if value is None:
        return None
    # datetime has .isoformat(); any other type is coerced via str().
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return str(isoformat())
    return str(value)


# SLURM job IDs are allocated as monotonically increasing 32-bit
# integers; real-world ids are orders of magnitude below 10**12. We
# reject both 0-and-below (not a valid SLURM id) and values above the
# ceiling so a malicious ``target_ref`` cannot wedge the poller with
# a huge int parse + DB probe (F3).
_MAX_JOB_ID_DIGITS = 12

# Profile names are constrained so they can round-trip through the
# ``scheduler_key`` grammar (``ssh:<profile>``) unescaped. The same
# regex is applied at profile creation time (see
# ``srunx.ssh.core.config.validate_profile_name``) so a watch row can
# only ever reach this parser with a name that matches (F4).
_PROFILE_NAME_RE = re.compile(r"^[A-Za-z0-9_.\-]{1,64}$")


def _parse_target_ref(
    target_ref: str, expected_kind: str = "job"
) -> tuple[str, str] | None:
    """Parse a V5+ ``target_ref`` into ``(scheduler_key, job_id)``.

    Grammar accepted (REQ-8 / AC-8.2 / AC-8.3):

    - ``job:local:<id>``          → ``("local", id)``
    - ``job:ssh:<profile>:<id>``  → ``(f"ssh:{profile}", id)``

    ``<id>`` is a job id string: ``123``, ``123_4`` or ``123_[1-5]``.

    Returns ``None`` for:

    - legacy 2-segment refs (``job:<N>``) — V5 migration backfills every
      existing row to 3+ segments, so this should not appear in practice;
      returning ``None`` here keeps the parser strict (AC-8.4). An
      unexpected 2-segment row is logged at DEBUG so operators can spot
      a rogue writer without breaking the cycle (F7).
    - malformed refs (non-int tail, unknown kind prefix, empty segments).
    - numeric tails outside the accepted job-id range (F3).
    - profile names that fail :data:`_PROFILE_NAME_RE` (F3/F4).

    Phase 6 callers use the returned ``scheduler_key`` to group watches
    by transport and to write ``source_ref`` back with the correct
    transport segment.
    """
    parts = target_ref.split(":")
    if not parts or parts[0] != expected_kind:
        return None
    if len(parts) < 3:
        # Legacy 2-segment — after V5 migration these should not exist.
        logger.debug(
            "Skipping 2-segment target_ref {!r} (post-V5 should not occur)",
            target_ref,
        )
        return None

    job_id_str = parts[-1]
    # Ids stay strings so array task ids (``123_4``) survive. Anything that
    # is not ``<digits>`` / ``<digits>_<task>`` / ``<digits>_[range]`` is
    # rejected, and the base id is length-capped so pathological inputs
    # never reach the ``int`` cast below.
    job_id = try_parse_job_id(job_id_str)
    if job_id is None:
        return None
    base = base_job_id(job_id)
    if len(base) > _MAX_JOB_ID_DIGITS or not has_positive_base(job_id):
        return None

    middle = parts[1:-1]
    if middle == ["local"]:
        return ("local", job_id)
    if len(middle) == 2 and middle[0] == "ssh" and middle[1]:
        profile = middle[1]
        if not _PROFILE_NAME_RE.match(profile):
            return None
        return (f"ssh:{profile}", job_id)
    return None


def _parse_target_id(target_ref: str, expected_prefix: str) -> int | None:
    """Return the integer id encoded in a watch ``target_ref``.

    For the numeric run kinds (``workflow_run:<N>`` / ``sweep_run:<N>``),
    which never got the V5 scheduler segment. Job watches carry string ids
    and go through :func:`_parse_target_ref` instead.
    """
    if expected_prefix == "job":
        raise ValueError("job target_refs carry string ids; use _parse_target_ref")

    prefix, _, remainder = target_ref.partition(":")
    if prefix != expected_prefix or not remainder:
        return None
    tail = remainder.rsplit(":", 1)[-1]
    try:
        return int(tail)
    except ValueError:
        return None


class ActiveWatchPoller:
    """Producer side of the notification Outbox.

    One instance is registered with :class:`~srunx.observability.monitoring.pollers.supervisor.PollerSupervisor`
    at web-server start-up. Each ``run_cycle`` iteration:

    1. Opens a dedicated sqlite3 connection (caller-owned for the
       lifetime of the cycle).
    2. Loads every open watch.
    3. Batches a single ``query_states`` call per cluster against the
       SLURM backend; when ``squeue`` did not answer, ``sacct``'s answers
       are skipped this cycle, except on a cluster that denies ``squeue``
       to the user (:func:`_query_job_states`).
    4. For each observed transition, writes the transition row,
       updates ``jobs``, inserts the event, fans out to ``deliveries``,
       and closes the watch on terminal states — all inside a single
       ``BEGIN IMMEDIATE`` transaction.
    5. Closes the connection.
    """

    name: str = "active_watch_poller"

    def __init__(
        self,
        slurm_client: Client | None = None,
        *,
        registry: TransportRegistry | None = None,
        db_path: Path | None = None,
        notification_service_factory: NotificationServiceFactory | None = None,
        interval_seconds: float = 15.0,
    ) -> None:
        """Initialise the poller.

        Args:
            slurm_client: Legacy single-transport client kept for
                backward compatibility with existing tests and the Web
                app's single-profile lifespan. When provided without a
                ``registry`` the poller runs in single-transport mode
                and treats every job watch as belonging to that client
                (same semantics as pre-Phase 6).
            registry: V5 :class:`TransportRegistry`. When provided, the
                poller groups watches by ``scheduler_key`` and routes
                each group to the matching
                :class:`Client` implementation (REQ-8).
                Takes precedence over ``slurm_client``.
            db_path: Absolute path to the srunx state DB. ``None``
                resolves to :func:`srunx.observability.storage.connection.get_db_path` at
                connection time.
            notification_service_factory: Override the constructor
                used to build the per-cycle :class:`NotificationService`.
                Useful for tests that need to spy on fan-out; in
                production the default factory is sufficient.
            interval_seconds: Sleep between cycles. Default 15 s per
                R10.1 (``DeliveryPoller`` uses 10 s so the producer
                stays slower than the consumer to avoid hammering
                ``squeue``).

        Raises:
            ValueError: When neither ``registry`` nor ``slurm_client``
                is supplied.
        """
        if registry is None and slurm_client is None:
            raise ValueError(
                "ActiveWatchPoller requires either 'registry' (preferred) or "
                "'slurm_client' (backcompat)."
            )
        self._registry = registry
        self._slurm_client = slurm_client
        self._db_path = db_path
        self._notification_service_factory = (
            notification_service_factory or _default_notification_service_factory
        )
        self.interval_seconds = interval_seconds
        # Clusters already warned about denying ``squeue`` (once each).
        self._squeue_denied_warned: set[str] = set()

    # ------------------------------------------------------------------
    # Poller protocol entry point
    # ------------------------------------------------------------------

    async def run_cycle(self) -> None:
        """Execute one cycle end-to-end.

        The method re-raises any exception it encounters so that
        :class:`~srunx.observability.monitoring.pollers.supervisor.PollerSupervisor` can apply
        exponential backoff. Every handled path writes a structured
        log entry summarising the cycle.
        """
        started_at = time.monotonic()
        open_watches = 0
        transitions_detected = 0
        events_emitted = 0

        conn = open_connection(self._db_path)
        try:
            watch_repo = WatchRepository(conn)
            subscription_repo = SubscriptionRepository(conn)
            event_repo = EventRepository(conn)
            delivery_repo = DeliveryRepository(conn)
            endpoint_repo = EndpointRepository(conn)
            job_repo = JobRepository(conn)
            transition_repo = JobStateTransitionRepository(conn)
            workflow_run_repo = WorkflowRunRepository(conn)
            workflow_run_job_repo = WorkflowRunJobRepository(conn)

            notification_service = self._notification_service_factory(
                watch_repo,
                subscription_repo,
                event_repo,
                delivery_repo,
                endpoint_repo,
            )

            watches = watch_repo.list_open()
            open_watches = len(watches)

            # Group job watches by scheduler_key so each transport group
            # can be routed to its own queue_client. Each entry is
            # ``(watch_id, job_id)``; the outer dict key is the
            # ``scheduler_key`` parsed from ``target_ref`` (REQ-8).
            job_watches_by_scheduler: dict[str, list[tuple[int, str]]] = {}
            workflow_watches: list[tuple[int, int]] = []  # (watch_id, run_id)

            for watch in watches:
                if watch.id is None:
                    continue
                if watch.kind == "job":
                    parsed = _parse_target_ref(watch.target_ref, "job")
                    if parsed is None:
                        continue
                    scheduler_key, job_id = parsed
                    job_watches_by_scheduler.setdefault(scheduler_key, []).append(
                        (watch.id, job_id)
                    )
                elif watch.kind == "workflow_run":
                    run_id = _parse_target_id(watch.target_ref, "workflow_run")
                    if run_id is not None:
                        workflow_watches.append((watch.id, run_id))
                # Other kinds (resource_threshold, scheduled_report) are
                # TBD — Phase 1 ignores them here and lets the owning
                # pollers handle them once they land.

            # -- Job transitions (per scheduler_key) ---------------------------
            # Each scheduler_key gets its own ``queue_by_ids`` round-trip
            # against the matching transport, then produces events whose
            # ``source_ref`` carries the scheduler_key so downstream
            # notifications / dedup stay consistent across transports.
            for scheduler_key, pairs in job_watches_by_scheduler.items():
                queue_client = self._resolve_queue_client(scheduler_key)
                if queue_client is None:
                    logger.warning(
                        "Unknown scheduler_key {!r} in {} watch(es); skipping "
                        "this cycle (profile may have been removed). "
                        "Watches will be retried next cycle.",
                        scheduler_key,
                        len(pairs),
                    )
                    continue

                job_ids = [jid for _, jid in pairs]
                try:
                    partial_result: dict[
                        str, JobSnapshot
                    ] = await anyio.to_thread.run_sync(
                        _query_job_states,
                        queue_client,
                        job_ids,
                        scheduler_key,
                        self._squeue_denied_warned,
                    )
                except Exception as exc:  # noqa: BLE001 — transport failure
                    logger.warning(
                        "queue_by_ids failed for scheduler_key {!r}: {}; "
                        "skipping this group for this cycle.",
                        scheduler_key,
                        exc,
                    )
                    continue

                group_transitions, group_events = self._process_job_watches(
                    conn=conn,
                    job_watches=pairs,
                    queue_result=partial_result,
                    scheduler_key=scheduler_key,
                    job_repo=job_repo,
                    transition_repo=transition_repo,
                    event_repo=event_repo,
                    watch_repo=watch_repo,
                    notification_service=notification_service,
                )
                transitions_detected += group_transitions
                events_emitted += group_events

            # -- Workflow-run aggregation --------------------------------------
            wf_transitions, wf_events = self._process_workflow_watches(
                conn=conn,
                workflow_watches=workflow_watches,
                workflow_run_repo=workflow_run_repo,
                workflow_run_job_repo=workflow_run_job_repo,
                job_repo=job_repo,
                watch_repo=watch_repo,
            )
            transitions_detected += wf_transitions
            events_emitted += wf_events
        finally:
            conn.close()

        elapsed_ms = int((time.monotonic() - started_at) * 1000)
        logger.bind(
            poller=self.name,
            open_watches=open_watches,
            transitions_detected=transitions_detected,
            events_emitted=events_emitted,
            elapsed_ms=elapsed_ms,
        ).info(f"active_watch_poller cycle complete: {open_watches} open watches")

    # ------------------------------------------------------------------
    # Job branch
    # ------------------------------------------------------------------

    def _resolve_queue_client(self, scheduler_key: str) -> Client | None:
        """Resolve ``scheduler_key`` to a ``Client``.

        Preference order:

        1. If a :class:`TransportRegistry` was injected, delegate to
           :meth:`TransportRegistry.resolve` so SSH transports pick up
           their profile-specific adapter (REQ-8).
        2. Otherwise, fall back to the legacy single-transport
           ``slurm_client`` for ``scheduler_key == "local"`` — this
           keeps existing tests and single-profile Web lifespans
           working without changes.

        Returns ``None`` for unresolvable keys so the caller can log a
        warning and skip the affected group (AC-8.5) without aborting
        the entire cycle.
        """
        if self._registry is not None:
            handle = self._registry.resolve(scheduler_key)
            return handle.queue_client if handle is not None else None
        # Backcompat: single-transport mode. Only local watches are
        # served by the supplied client; SSH watches are skipped so the
        # poller does not mis-route remote jobs to a local SLURM.
        if scheduler_key == "local":
            return self._slurm_client
        return None

    def _process_job_watches(
        self,
        *,
        conn: sqlite3.Connection,
        job_watches: list[tuple[int, str]],
        queue_result: dict[str, JobSnapshot],
        scheduler_key: str,
        job_repo: JobRepository,
        transition_repo: JobStateTransitionRepository,
        event_repo: EventRepository,
        watch_repo: WatchRepository,
        notification_service: NotificationService,
    ) -> tuple[int, int]:
        """Process every job-kind watch. Returns (transitions, events).

        ``scheduler_key`` is the transport axis for every watch in the
        ``job_watches`` slice; it's used to write V5-grammar
        ``source_ref`` (``job:{scheduler_key}:{job_id}``) so
        notifications / dedup / Slack templating all see the same
        transport segment the watch was created with (REQ-8).
        """
        transitions_count = 0
        events_count = 0

        # De-duplicate job_ids — multiple watches can target the same
        # job, we only want to emit one transition/event per job per
        # cycle, then close every matching watch when terminal.
        seen_job_ids: set[str] = set()

        for _watch_id, job_id in job_watches:
            if job_id in seen_job_ids:
                continue
            seen_job_ids.add(job_id)

            status_info = queue_result.get(job_id)
            if status_info is None:
                # Job not visible in queue/sacct — skip. Either it has
                # not registered with SLURM yet, or it is older than
                # sacct's retention window.
                continue

            current_status = status_info.status
            latest = transition_repo.latest_for_job(job_id, scheduler_key=scheduler_key)

            if latest is None:
                # First observation of this job. Skip per design:
                # submission-time transitions are captured by the
                # submit router, not the poller, so the poller would
                # only emit noise for jobs that started before watch
                # creation.
                continue

            from_status = latest.to_status
            if from_status == current_status:
                if current_status in SLURM_TERMINAL_JOB_STATES:
                    # The end was recorded (and notified) before, but the
                    # watch stayed open: a poller that did not count
                    # BOOT_FAIL / DEADLINE as end states (#298). Close it
                    # without a second event.
                    with transaction(conn, "IMMEDIATE"):
                        _close_open_watches(
                            watch_repo, "job", f"job:{scheduler_key}:{job_id}"
                        )
                continue
            if current_status == "UNKNOWN":
                # State could not be read (e.g. array parent without
                # accounting). Non-terminal: record nothing, keep watching.
                continue

            # Transition detected — commit everything atomically.
            started_iso = _dt_to_iso(status_info.started_at)
            completed_iso = _dt_to_iso(status_info.completed_at)

            # Look up the job's human-friendly name so downstream adapters
            # (Slack, email, generic webhooks) can render informative
            # messages without having to re-query the DB or parse
            # source_ref themselves.
            existing_job = job_repo.get(job_id, scheduler_key=scheduler_key)
            job_name = existing_job.name if existing_job is not None else None

            with transaction(conn, "IMMEDIATE"):
                transition_repo.insert(
                    job_id=job_id,
                    from_status=from_status,
                    to_status=current_status,
                    source="poller",
                    scheduler_key=scheduler_key,
                )
                job_repo.update_status(
                    job_id,
                    current_status,
                    scheduler_key=scheduler_key,
                    started_at=started_iso,
                    completed_at=completed_iso,
                    duration_secs=status_info.duration_secs,
                    nodelist=status_info.nodelist,
                )
                transitions_count += 1

                payload: dict[str, object] = {
                    "job_id": job_id,
                    "job_name": job_name,
                    "from_status": from_status,
                    "to_status": current_status,
                    "started_at": started_iso,
                    "completed_at": completed_iso,
                }
                # V5 grammar: ``job:<scheduler_key>:<id>``. In Phase 6
                # the scheduler_key is threaded in from the watch row
                # so SSH-backed watches produce ``job:ssh:<profile>:<id>``
                # and local watches produce ``job:local:<id>``.
                source_ref = f"job:{scheduler_key}:{job_id}"
                event_id = event_repo.insert(
                    kind="job.status_changed",
                    source_ref=source_ref,
                    payload=payload,
                )
                if event_id is not None:
                    events_count += 1
                    event = event_repo.get(event_id)
                    if event is not None:
                        notification_service.fan_out(event, conn)

                # Close every matching watch once the job hits a
                # terminal state — a batch of N watches on the same
                # job collapses to a single transition + N closes.
                if current_status in SLURM_TERMINAL_JOB_STATES:
                    for closing_watch in watch_repo.list_by_target(
                        kind="job",
                        target_ref=source_ref,
                        only_open=True,
                    ):
                        if closing_watch.id is not None:
                            watch_repo.close(closing_watch.id)

        return transitions_count, events_count

    # ------------------------------------------------------------------
    # Workflow-run branch
    # ------------------------------------------------------------------

    def _process_workflow_watches(
        self,
        *,
        conn: sqlite3.Connection,
        workflow_watches: list[tuple[int, int]],
        workflow_run_repo: WorkflowRunRepository,
        workflow_run_job_repo: WorkflowRunJobRepository,
        job_repo: JobRepository,
        watch_repo: WatchRepository,
    ) -> tuple[int, int]:
        """Process every workflow_run-kind watch. Returns (transitions, events)."""
        transitions_count = 0
        events_count = 0
        seen_run_ids: set[int] = set()

        for _watch_id, run_id in workflow_watches:
            if run_id in seen_run_ids:
                continue
            seen_run_ids.add(run_id)

            run = workflow_run_repo.get(run_id)
            if run is None:
                continue

            memberships = workflow_run_job_repo.list_by_run(run_id)
            new_status = self._aggregate_workflow_status(
                memberships=memberships,
                job_repo=job_repo,
            )

            if run.status in _TERMINAL_WORKFLOW_RUN_STATUSES and (
                new_status == run.status
                or new_status not in _TERMINAL_WORKFLOW_RUN_STATUSES
            ):
                # Already finalized, by its owner, which sent the event. The
                # children agree, or are not finished (the state service
                # refuses terminal -> non-terminal), so there is nothing to
                # record: close the watch so it is not read every cycle.
                with transaction(conn, "IMMEDIATE"):
                    _close_open_watches(
                        watch_repo, "workflow_run", f"workflow_run:{run_id}"
                    )
                continue
            if new_status == run.status:
                continue

            source_ref = f"workflow_run:{run_id}"
            is_terminal = new_status in _TERMINAL_WORKFLOW_RUN_STATUSES
            completed_iso: str | None = now_iso() if is_terminal else None

            # Route through WorkflowRunStateService so status UPDATE,
            # workflow_run.status_changed event insert, delivery fan-out,
            # and (for sweep-backed runs) sweep aggregation all land in
            # one TX with consistent dedup semantics.
            with transaction(conn, "IMMEDIATE"):
                updated = WorkflowRunStateService.update(
                    conn=conn,
                    workflow_run_id=run_id,
                    from_status=run.status,
                    to_status=new_status,
                    completed_at=completed_iso,
                )
                if updated:
                    transitions_count += 1
                    events_count += 1

                    if is_terminal:
                        for closing_watch in watch_repo.list_by_target(
                            kind="workflow_run",
                            target_ref=source_ref,
                            only_open=True,
                        ):
                            if closing_watch.id is not None:
                                watch_repo.close(closing_watch.id)

        return transitions_count, events_count

    # ------------------------------------------------------------------
    # Pure helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _aggregate_workflow_status(
        *,
        memberships: list[WorkflowRunJob],
        job_repo: JobRepository,
    ) -> str:
        """Aggregate child-job statuses into a workflow-run status.

        R2 rules, evaluated in order:

        1. Any child CANCELLED → ``cancelled``.
        2. Any child in an end state (``TERMINAL_STATES``) other than
           COMPLETED: ``FAILED`` / ``TIMEOUT`` / ``NODE_FAIL`` /
           ``OUT_OF_MEMORY`` / ``PREEMPTED`` / ``BOOT_FAIL`` /
           ``DEADLINE`` → ``failed``.
        3. All children observed and COMPLETED → ``completed``.
        4. Any child started and not finished → ``running``: any state but
           ``UNKNOWN``, the waiting ones (``PENDING_STATES``: ``PENDING`` /
           ``REQUEUED`` / ``SPECIAL_EXIT`` / ...) and the terminal ones, so
           ``COMPLETING`` / ``CONFIGURING`` / ``SUSPENDED`` / ``STAGE_OUT``
           (stored from ``squeue`` by a ``srunx history`` refresh, #285)
           keep a run running.
        5. Otherwise → ``pending``.

        Memberships whose SLURM ``job_id`` is still ``NULL`` (jobs
        that haven't been submitted yet) count towards "not all
        completed" but don't force ``pending`` on their own.
        """
        if not memberships:
            return "pending"

        child_statuses: list[str | None] = []
        for membership in memberships:
            # V5+: ``workflow_run_jobs.jobs_row_id`` is the authoritative
            # FK to ``jobs.id``. Using ``jobs_row_id`` via
            # :meth:`JobRepository.get_by_row_id` avoids the pre-V5
            # ``scheduler_key='local'`` default, which would drop SSH
            # workflow children and leave the workflow stuck "not all
            # completed" forever.
            jobs_row_id = getattr(membership, "jobs_row_id", None)
            if jobs_row_id is None:
                child_statuses.append(None)
                continue
            job = job_repo.get_by_row_id(jobs_row_id)
            child_statuses.append(job.status if job is not None else None)

        # Rule 1 — any CANCELLED wins.
        if any(s == "CANCELLED" for s in child_statuses):
            return "cancelled"

        # Rule 2 — any other end state.
        if any(s in _FAILED_CHILD_STATES for s in child_statuses):
            return "failed"

        # Rule 3 — all COMPLETED (every membership resolved and every
        # child is COMPLETED).
        if all(s == "COMPLETED" for s in child_statuses):
            return "completed"

        # Rule 4 — any child started and not finished.
        if any(
            s is not None
            and s != "UNKNOWN"
            and s not in PENDING_STATES
            and s not in TERMINAL_STATES
            for s in child_statuses
        ):
            return "running"

        return "pending"


def _query_job_states(
    queue_client: Client,
    job_ids: list[str],
    scheduler_key: str,
    denied_warned: set[str] | None = None,
) -> dict[str, JobSnapshot]:
    """The states of *job_ids* this cycle may act on.

    A client with ``query_states`` (the local and SSH clients) says which
    answers are ``sacct``'s. When ``squeue`` did not answer, those are
    skipped this cycle, terminal ones too (#299): a requeued job's
    accounting record can still show the finished run, and only ``squeue``
    says the job left the queue. One warning per cluster names them. A
    client without it (test doubles) answers through ``queue_by_ids``.

    On a cluster that denies ``squeue`` to the user
    (:class:`~srunx.common.exceptions.SchedulerCommandDeniedError`) it never
    answers, so ``sacct``'s answers are used as they are (as before #304):
    the poller only records and notifies, it never resubmits. That is
    warned once per cluster (*denied_warned* holds the clusters warned).
    """
    query_states = getattr(queue_client, "query_states", None)
    if query_states is None:
        return queue_client.queue_by_ids(job_ids)
    answer: QueueAnswer = query_states(job_ids)
    if answer.squeue_answered:
        return answer.states
    if isinstance(answer.squeue_error, SchedulerCommandDeniedError):
        if denied_warned is None or scheduler_key not in denied_warned:
            logger.warning(
                "squeue is denied on scheduler_key {!r} ({}); job watches there "
                "use sacct's answers, which a requeued job's finished run can "
                "still show",
                scheduler_key,
                answer.squeue_error,
            )
            if denied_warned is not None:
                denied_warned.add(scheduler_key)
        return answer.states
    skipped = sorted(answer.from_accounting & answer.states.keys())
    if skipped:
        logger.warning(
            "squeue did not answer for scheduler_key {!r} ({}); the accounting "
            "answers for job(s) {} are skipped this cycle",
            scheduler_key,
            answer.squeue_error,
            ", ".join(skipped),
        )
    return {
        jid: snap
        for jid, snap in answer.states.items()
        if jid not in answer.from_accounting
    }
