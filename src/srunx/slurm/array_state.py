"""Array job parent-state aggregation.

``sbatch --array`` prints the *parent* id, but ``squeue`` / ``sacct`` report
one row per task (``123_4``) plus range rows for tasks not yet started
(``123_[5-9]``). A query for the parent id therefore has to be answered from
those rows:

* any task or range row still active -> non-terminal (``RUNNING`` when a task
  runs, else ``PENDING``);
* none active and accounting rows all terminal -> the most severe state;
* none active and accounting unavailable -> ``UNKNOWN`` (non-terminal);
* no rows at all -> ``None`` (the caller decides; "not found" is never
  terminal for an id known to be an array);
* a row of the array could not be read (e.g. a range row cut short) ->
  ``UNKNOWN``, whatever the readable rows say.

A heterogeneous job is answered the same way: ``squeue`` / ``sacct`` print
one row per component (``123+0``, ``123+1``) and none for the id ``sbatch``
printed (``123``), so the component rows are folded into it like task rows.

:func:`aggregate_parent_state` is pure. :func:`resolve_queue_by_ids` is the
shared ``queue_by_ids`` driver for the local and SSH clients and the
``srunx history`` refresh: it takes the already-parsed ``squeue`` rows and
callables for the accounting and ``scontrol`` fallbacks, so every caller
applies the same rules, including the one for a lagging accounting DB
(#285, #297): a job ``squeue`` does not list has ended, so an unfinished
``sacct`` answer for it is answered ``UNKNOWN``.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Sequence

from srunx.domain.job_ids import array_task, base_job_id, het_job_id
from srunx.slurm.protocols import JobSnapshot
from srunx.slurm.states import SEVERITY, SLURM_TERMINAL_JOB_STATES

# ``SEVERITY`` (most severe first) and the end states are defined once, in
# ``srunx.slurm.states`` (#298); both names stay importable from here.
TERMINAL_STATES: frozenset[str] = SLURM_TERMINAL_JOB_STATES
PENDING_STATES: frozenset[str] = frozenset(
    {
        "PENDING",
        "REQUEUED",
        "REQUEUE_HOLD",
        "REQUEUE_FED",
        # Requeued and held until released: SPECIAL_EXIT is set (typically
        # by EpilogSlurmctld) after a particular exit code, RESV_DEL_HOLD
        # when the job's reservation was deleted.
        "SPECIAL_EXIT",
        "RESV_DEL_HOLD",
    }
)
"""States of a job that waits to (re)start: squeue's ``%S`` is then an
expected start time, and an array with only such rows is ``PENDING``."""

Row = tuple[str, JobSnapshot]


def _severity_index(status: str) -> int:
    try:
        return SEVERITY.index(status)
    except ValueError:
        return len(SEVERITY)


def aggregate_parent_state(
    *,
    active: Sequence[JobSnapshot],
    accounting: Sequence[JobSnapshot] | None,
) -> JobSnapshot | None:
    """Fold the task / range rows of one array into a single snapshot.

    ``active`` are the rows ``squeue`` returned (a row in a terminal state
    still counts as a finished task). ``accounting`` are the ``sacct`` rows,
    or ``None`` when accounting could not be queried.
    """
    rows = [*active, *(accounting or [])]

    live = [r for r in rows if r.status not in TERMINAL_STATES]
    if live:
        running = [r for r in live if r.status not in PENDING_STATES]
        starts = [r.started_at for r in running if r.started_at is not None]
        return JobSnapshot(
            status="RUNNING" if running else "PENDING",
            started_at=min(starts) if starts else None,
            nodelist=next((r.nodelist for r in running if r.nodelist), None),
        )

    if accounting is None:
        return JobSnapshot(status="UNKNOWN")

    if not rows:
        return None

    worst = min(rows, key=lambda r: _severity_index(r.status))
    starts = [r.started_at for r in rows if r.started_at is not None]
    ends = [r.completed_at for r in rows if r.completed_at is not None]
    # First task start to last task end, only when every task has both times
    # (a task cancelled before it started has no start, so the span would be
    # a guess). A parent still active gets no duration at all above: an
    # elapsed-so-far would need the cluster's clock.
    duration: int | None = None
    if starts and len(starts) == len(rows) and len(ends) == len(rows):
        duration = int((max(ends) - min(starts)).total_seconds())
    return JobSnapshot(
        status=worst.status,
        started_at=min(starts) if starts else None,
        completed_at=max(ends) if ends else None,
        duration_secs=duration,
    )


def _children(rows: Sequence[Row], parent: str) -> list[JobSnapshot]:
    """The rows that make up job *parent*: its array's task and range rows
    (``123_4``, ``123_[5-9]``) or its heterogeneous components (``123+1``)."""
    return [snap for rid, snap in rows if _group_of(rid) == parent]


def _group_of(row_id: str) -> str | None:
    if array_task(row_id) is not None:
        return base_job_id(row_id)
    return het_job_id(row_id)


def _exact(rows: Sequence[Row], job_id: str) -> JobSnapshot | None:
    return next((snap for rid, snap in rows if rid == job_id), None)


def resolve_queue_by_ids(
    job_ids: Sequence[str],
    squeue_rows: Sequence[Row],
    *,
    fetch_accounting: Callable[[list[str]], list[Row] | None],
    probe: Callable[[str], JobSnapshot | None] | None = None,
    recorded_arrays: Collection[str] = frozenset(),
    unreadable: Collection[str] = frozenset(),
    behind: set[str] | None = None,
) -> dict[str, JobSnapshot]:
    """Answer ``queue_by_ids`` from parsed rows.

    Keys of the result are exactly the requested ids. A task id (``123_4``)
    is answered only by its own row, so a range row never decides it. A bare
    id is an *array parent* when ``squeue`` / ``sacct`` show ``<id>_*`` rows
    (or a heterogeneous job's ``<id>+<n>`` component rows) or it is in
    ``recorded_arrays`` (srunx recorded an ``--array`` submission); it is
    then answered by :func:`aggregate_parent_state`. Any other id keeps the
    plain ``squeue`` -> ``sacct`` -> ``probe`` fallback.

    ``fetch_accounting(ids)`` returns parsed accounting rows (sub-steps
    already removed) or ``None`` when accounting is unavailable; ``probe(id)``
    is the optional last-resort per-id lookup (``scontrol``).

    ``unreadable`` holds the base ids of rows the parser could not read. It
    is read after ``fetch_accounting`` returned, so the fetcher may add to
    it. A requested bare id in it is answered ``UNKNOWN``: aggregating only
    the readable rows could call a still-running array finished.

    Pass ``behind`` (an empty set) only when ``squeue_rows`` list every
    unfinished requested job: ``squeue`` ran with its default state filter
    and answered (exit 0, or ``Invalid job id`` when asked for one id). A job
    it does not list has then ended, so an unfinished accounting answer
    (aggregated or not) means accounting has not recorded the end yet: that
    id is answered ``UNKNOWN`` (non-terminal, so it is neither stored nor
    notified) and added to ``behind``. An ``UNKNOWN`` answer for another
    reason and a ``probe`` answer (the controller's) are left alone. With
    ``behind=None`` (``squeue`` failed) accounting's answers stand.
    """
    results: dict[str, JobSnapshot] = {}
    needs_accounting: list[str] = []

    for jid in job_ids:
        if array_task(jid) is None:
            kids = _children(squeue_rows, jid)
            if kids or jid in recorded_arrays:
                if any(k.status not in TERMINAL_STATES for k in kids):
                    live = aggregate_parent_state(active=kids, accounting=None)
                    if live is not None:
                        results[jid] = live
                        continue
                needs_accounting.append(jid)
                continue
        exact = _exact(squeue_rows, jid)
        if exact is not None:
            results[jid] = exact
        else:
            needs_accounting.append(jid)

    if not needs_accounting:
        return _fail_closed(results, job_ids, unreadable)

    accounting = fetch_accounting(needs_accounting)
    from_accounting: list[str] = []

    for jid in needs_accounting:
        exact_ac = _exact(accounting or [], jid)
        if array_task(jid) is None:
            kids_sq = _children(squeue_rows, jid)
            kids_ac = _children(accounting or [], jid)
            if kids_sq or kids_ac or jid in recorded_arrays:
                acct: list[JobSnapshot] | None
                if accounting is None:
                    acct = None
                else:
                    acct = [*kids_ac, *([exact_ac] if exact_ac is not None else [])]
                agg = aggregate_parent_state(active=kids_sq, accounting=acct)
                if agg is None and jid in recorded_arrays:
                    # Not found is never terminal for a known array.
                    agg = JobSnapshot(status="UNKNOWN")
                if agg is not None:
                    results[jid] = agg
                    from_accounting.append(jid)
                continue
        if exact_ac is not None:
            results[jid] = exact_ac
            from_accounting.append(jid)
            continue
        if probe is not None:
            probed = probe(jid)
            if probed is not None:
                results[jid] = probed

    results = _fail_closed(results, job_ids, unreadable)
    if behind is not None:
        _mark_behind(results, from_accounting, behind)
    return results


def _mark_behind(
    results: dict[str, JobSnapshot], from_accounting: Sequence[str], behind: set[str]
) -> None:
    """Answer an unfinished accounting answer ``UNKNOWN`` (see
    :func:`resolve_queue_by_ids`); its states and times are the lagging
    ones, so only the name and the range flag are kept."""
    for jid in from_accounting:
        snap = results[jid]
        if snap.status in TERMINAL_STATES or snap.status == "UNKNOWN":
            continue
        results[jid] = JobSnapshot(
            status="UNKNOWN", name=snap.name, is_array_range=snap.is_array_range
        )
        behind.add(jid)


def _fail_closed(
    results: dict[str, JobSnapshot],
    job_ids: Sequence[str],
    unreadable: Collection[str],
) -> dict[str, JobSnapshot]:
    for jid in job_ids:
        if array_task(jid) is None and jid in unreadable:
            results[jid] = JobSnapshot(status="UNKNOWN")
    return results
