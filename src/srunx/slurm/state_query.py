"""Current state of a batch of job ids: ``squeue`` first, then ``sacct`` (#285).

Used by the ``srunx history`` / MCP ``job_history`` refresh (#257).
``squeue`` asks the controller, which knows the current state of every job it
still lists. ``sacct`` reads the accounting database, which can lag behind
the controller: a job that already runs may still be PENDING there, and a job
submitted seconds ago may not be listed at all. So ``squeue`` answers every
job it lists as active (its default filter lists pending, running,
suspended and completing jobs), and ``sacct`` is asked only for the rest, the
jobs that left the queue; it gives their final state with start and end
times.

Since ``squeue`` lists every unfinished job, a job it does not list has
ended; if ``sacct`` still calls such a job unfinished, accounting has not
recorded its end yet. That answer is kept out of the result
(:attr:`JobStates.behind`), so it can neither be stored nor move the job
backwards. The rule lives in the shared resolver, which the clients'
``queue_by_ids`` applies too (#297). When ``sacct`` is needed but fails, the
``squeue`` answers stand and only the ids that needed ``sacct`` are
:attr:`JobStates.unavailable`.

Both answers go through :func:`srunx.slurm.array_state.resolve_queue_by_ids`,
the resolver the clients' ``queue_by_ids`` uses, so array parents, task ids
and range rows follow one set of rules, and both commands run with
:data:`srunx.common.slurm_env.FULL_ARRAY_ENV`, without inherited ``SQUEUE_*`` /
``SACCT_*`` variables, and with the ``squeue`` row parser the clients use.
Each command handles up to 500 ids and is limited by ``timeout`` where the
machine has it (:func:`srunx.slurm.accounting.state_query_argv`).
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import dataclass

from srunx.common.exceptions import SchedulerUnavailableError, TransportError
from srunx.domain.job_ids import normalize_job_id
from srunx.slurm.accounting import (
    STATE_QUERY_CHUNK,
    SlurmRunner,
    fetch_state_rows,
    state_query_argv,
)
from srunx.slurm.array_state import (
    PENDING_STATES,
    TERMINAL_STATES,
    Row,
    resolve_queue_by_ids,
)
from srunx.slurm.parsing import (
    SQUEUE_STATUS_FORMAT,
    is_invalid_job_id_error,
    parse_squeue_status_rows,
)
from srunx.slurm.protocols import JobSnapshot


@dataclass(frozen=True)
class JobStates:
    """What :func:`query_job_states` learned about the requested ids."""

    states: dict[str, JobSnapshot]
    """Requested ids that were answered; an id neither command listed is
    absent."""
    queued: frozenset[str] = frozenset()
    """Ids answered by ``squeue`` (still in the queue); the other answers
    came from ``sacct``."""
    behind: frozenset[str] = frozenset()
    """Ids ``squeue`` no longer lists that ``sacct`` still calls unfinished:
    the job ended and accounting has not recorded it yet. Not in
    :attr:`states`."""
    unavailable: frozenset[str] = frozenset()
    """Ids that needed ``sacct`` when it could not be queried. Not in
    :attr:`states`."""
    accounting_error: Exception | None = None
    """Why ``sacct`` could not be queried (set with :attr:`unavailable`)."""


def build_queue_query_argv(job_ids: Sequence[str]) -> list[str]:
    """``squeue`` argv asking for the queue rows of *job_ids* in one call.

    ``%S`` (start) comes as epoch seconds; ``%M`` is the time used so far.
    """
    return state_query_argv(
        "squeue",
        [
            "--noheader",
            "--jobs",
            ",".join(normalize_job_id(j) for j in job_ids),
            "--format",
            SQUEUE_STATUS_FORMAT,
        ],
    )


def _active_rows(
    run: SlurmRunner, job_ids: Sequence[str], *, unreadable: set[str]
) -> list[Row]:
    """The ``squeue`` rows of *job_ids* that are not finished.

    ``squeue`` exiting with ``Invalid job id`` when asked for one id is an
    answer: that job left the queue. Asked for several ids, ``squeue`` omits
    the unknown ones and exits 0, so there the error, like any other
    non-zero exit, means the queue could not be read.
    """
    rows: list[Row] = []
    for start in range(0, len(job_ids), STATE_QUERY_CHUNK):
        chunk = job_ids[start : start + STATE_QUERY_CHUNK]
        stdout, stderr, rc = run(build_queue_query_argv(chunk))
        if rc != 0:
            if len(chunk) == 1 and is_invalid_job_id_error(stderr):
                continue
            raise SchedulerUnavailableError(
                "the job queue (squeue) could not be queried",
                detail=(stderr or "").strip() or f"squeue exit {rc}",
            )
        for job_id, snap in parse_squeue_status_rows(stdout, unreadable=unreadable):
            if snap.status in TERMINAL_STATES:
                # Not printed by squeue's default filter; should one come,
                # sacct has the end time squeue lacks.
                continue
            if snap.status in PENDING_STATES:
                # ``%S`` of a waiting job is when it is expected to start.
                snap = snap.model_copy(update={"started_at": None})
            rows.append((job_id, snap))
    return rows


def query_job_states(
    run: SlurmRunner,
    job_ids: Sequence[str],
    *,
    recorded_arrays: Collection[str] = frozenset(),
) -> JobStates:
    """Ask ``squeue``, then ``sacct`` for the ids it does not list as active.

    ``recorded_arrays`` are the bare ids srunx recorded as ``--array``
    submissions (see :func:`resolve_queue_by_ids`). A requested bare id with
    a row that could not be read is ``UNKNOWN``. An unfinished ``sacct``
    answer goes to :attr:`JobStates.behind`; a failed ``sacct`` makes the
    ids that needed it :attr:`JobStates.unavailable`.

    Raises:
        SchedulerUnavailableError: ``squeue`` failed. That is never taken as
            "not in the queue": it would hand every job to a lagging
            ``sacct``.
        TransportError: the runner could not reach the cluster for ``squeue``.
    """
    if not job_ids:
        return JobStates({})
    ids = [normalize_job_id(j) for j in job_ids]
    unreadable: set[str] = set()
    active = _active_rows(run, ids, unreadable=unreadable)

    asked_accounting: set[str] = set()
    errors: list[Exception] = []

    def fetch_accounting(missing: list[str]) -> list[Row] | None:
        asked_accounting.update(missing)
        try:
            return fetch_state_rows(run, missing, unreadable=unreadable)
        except (SchedulerUnavailableError, TransportError) as exc:
            errors.append(exc)
            return None

    # ``_active_rows`` raised unless squeue answered, so its rows list every
    # unfinished job: the resolver's lagging-accounting rule applies.
    behind: set[str] = set()
    states = resolve_queue_by_ids(
        ids,
        active,
        fetch_accounting=fetch_accounting,
        recorded_arrays=recorded_arrays,
        unreadable=unreadable,
        behind=behind,
    )
    queued = frozenset(jid for jid in states if jid not in asked_accounting)
    if errors:
        unavailable = frozenset(asked_accounting)
        return JobStates(
            {jid: snap for jid, snap in states.items() if jid not in unavailable},
            queued=queued,
            unavailable=unavailable,
            accounting_error=errors[0],
        )
    return JobStates(
        {jid: snap for jid, snap in states.items() if jid not in behind},
        queued=queued,
        behind=frozenset(behind),
    )
