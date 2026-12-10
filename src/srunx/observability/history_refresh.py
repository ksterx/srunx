"""Refresh the state of non-terminal jobs in srunx's history (#257, #285).

``srunx history`` reads srunx's own SQLite, where a job keeps the status
recorded at submission until something observes it again. Before display,
the rows that are not terminal are grouped by cluster (``scheduler_key``) and
each cluster is asked via :func:`srunx.slurm.state_query.query_job_states`:
``squeue`` first, because the controller knows the current state of every job
it still lists, and ``sacct`` only for the jobs ``squeue`` does not list as
active (finished, or gone from the queue). The accounting database ``sacct``
reads can lag behind the controller, so asking it about a queued job could
move a RUNNING job back to PENDING or miss a job submitted seconds ago.
Both commands are batched (500 ids per call). Each query is bounded by its
transport: over SSH by the cluster's ``connect_timeout`` and
``command_timeout`` (#282), locally by the runner's subprocess timeout, and
on both by ``timeout`` around each command where the machine has it. What it
reports is stored back into the DB so later reads (and the Web UI) see it,
with compare-and-set: a row another observer changed since it was read keeps
(and shows) the stored value (see
:func:`srunx.observability.storage.cli_helpers.record_refreshed_states`).

What is shown when the state cannot be learned (never stored; the DB keeps
the recorded status):

* the cluster cannot be reached or queried in time (not configured, SSH
  failure, timeout, ``squeue`` failed): every row of the cluster is
  ``UNKNOWN``, with one warning per cluster. A failed ``squeue`` is never
  read as "not in the queue";
* ``sacct`` was needed and failed: the ``squeue`` answers are shown (and
  stored); the jobs ``squeue`` does not list are ``UNKNOWN``
  (``unavailable``), with one warning per cluster naming them;
* ``squeue`` no longer lists the job but ``sacct`` still calls it unfinished:
  the job ended and accounting has not recorded it yet. Storing that answer
  could move the job backwards (RUNNING to PENDING, COMPLETING to RUNNING), so
  the row is ``UNKNOWN`` (``accounting_behind``), with one warning per cluster
  naming the jobs;
* neither ``squeue`` nor ``sacct`` reported the job, or its rows could not be
  read (purged records, a cut array row): the row is ``UNKNOWN``, with one
  warning per cluster naming the jobs.

Each returned row gets ``state_source``: ``"history"`` (recorded value, not
refreshed), ``"squeue"`` or ``"sacct"`` (refreshed now, by that command),
``"unavailable"``, ``"accounting_behind"`` or ``"not_found"``.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from srunx.common.logging import get_logger
from srunx.observability.storage.cli_helpers import (
    record_refreshed_states,
    utc_iso,
)
from srunx.slurm.array_state import TERMINAL_STATES

if TYPE_CHECKING:
    from srunx.slurm.state_query import JobStates
    from srunx.transport import ResolvedTransport

logger = get_logger(__name__)

StateSource = Literal[
    "history", "squeue", "sacct", "unavailable", "accounting_behind", "not_found"
]
StateQuery = Callable[[str, list[str]], "JobStates"]
"""``(scheduler_key, job ids) -> JobStates``; raises when the cluster could
not be asked."""

_MAX_IDS_IN_WARNING = 10


@dataclass
class RefreshResult:
    rows: list[dict[str, Any]]
    warnings: list[str] = field(default_factory=list)


def cluster_label(scheduler_key: str) -> str:
    """``ssh:dgx`` -> ``dgx``; ``local`` stays ``local``."""
    return scheduler_key[4:] if scheduler_key.startswith("ssh:") else scheduler_key


def refresh_history_rows(
    rows: list[dict[str, Any]],
    query: StateQuery,
    *,
    persist: bool = True,
) -> RefreshResult:
    """Return *rows* with non-terminal states refreshed; see the module docstring.

    *rows* are :meth:`JobRepository.list_recent_as_dict` dicts (they carry
    ``scheduler_key``); they are copied, not modified. *query* is called once
    per ``scheduler_key`` that has non-terminal rows, in the caller's thread
    (the transport bounds how long it takes); an exception marks that cluster
    unavailable and is reported in ``warnings``.

    A row the DB changed between the read and the write (the poller or a CLI
    monitor stored a state meanwhile) keeps that stored state, shown with its
    stored end and duration and ``state_source: "history"``: it may be newer
    than this answer. A watched job is shown refreshed but not stored (the
    poller owns it).
    """
    out = [{**row, "state_source": "history"} for row in rows]
    pending: dict[str, list[dict[str, Any]]] = {}
    for row in out:
        if row.get("status") not in TERMINAL_STATES:
            pending.setdefault(str(row.get("scheduler_key") or "local"), []).append(row)

    warnings: list[str] = []
    for scheduler_key, group in pending.items():
        label = cluster_label(scheduler_key)
        read_status = {str(r["job_id"]): str(r.get("status")) for r in group}
        ids = list(read_status)
        try:
            answer = query(scheduler_key, ids)
        except Exception as exc:  # noqa: BLE001 — contained to this cluster
            warnings.append(
                f"Could not refresh job states on cluster {label!r}: "
                f"{_reason(exc)}. Their status is shown as UNKNOWN."
            )
            for row in group:
                _mark_unknown(row, "unavailable")
            continue

        states = answer.states
        kept: dict[str, dict[str, Any]] = {}
        if persist:
            kept = record_refreshed_states(
                scheduler_key,
                {
                    jid: (read_status[jid], snap)
                    for jid, snap in states.items()
                    if jid in read_status and snap.status != "UNKNOWN"
                },
            )

        missing: list[str] = []
        behind: list[str] = []
        unavailable: list[str] = []
        for row in group:
            jid = str(row["job_id"])
            snap = states.get(jid)
            if jid in kept:
                row.update(kept[jid])
                continue
            if jid in answer.unavailable:
                _mark_unknown(row, "unavailable")
                unavailable.append(jid)
                continue
            if jid in answer.behind:
                _mark_unknown(row, "accounting_behind")
                behind.append(jid)
                continue
            if snap is None or snap.status == "UNKNOWN":
                _mark_unknown(row, "not_found")
                missing.append(jid)
                continue
            row["status"] = snap.status
            row["state_source"] = "squeue" if jid in answer.queued else "sacct"
            if snap.duration_secs is not None:
                row["duration_seconds"] = snap.duration_secs
            if snap.completed_at is not None:
                row["completed_at"] = utc_iso(snap.completed_at)
        if unavailable:
            error = answer.accounting_error
            reason = _reason(error) if error is not None else "sacct failed"
            warnings.append(
                f"Could not refresh job(s) {_shown(unavailable)} on cluster "
                f"{label!r}, which squeue no longer lists: {reason}. Shown as "
                "UNKNOWN (the recorded status is kept)."
            )
        if behind:
            warnings.append(
                f"Job(s) {_shown(behind)} on cluster {label!r} are no longer "
                "queued, but accounting (sacct) has not recorded their end "
                "yet; shown as UNKNOWN (the recorded status is kept)."
            )
        if missing:
            warnings.append(
                f"Neither squeue nor sacct on cluster {label!r} reported "
                f"job(s) {_shown(missing)}, or their rows could not be read; "
                "shown as UNKNOWN (the recorded status is kept)."
            )

    return RefreshResult(rows=out, warnings=warnings)


def _shown(job_ids: list[str]) -> str:
    shown = ", ".join(job_ids[:_MAX_IDS_IN_WARNING])
    more = len(job_ids) - _MAX_IDS_IN_WARNING
    return f"{shown} (+{more} more)" if more > 0 else shown


def _mark_unknown(row: dict[str, Any], source: StateSource) -> None:
    row["status"] = "UNKNOWN"
    row["state_source"] = source


def _reason(exc: Exception) -> str:
    detail = str(getattr(exc, "detail", "") or "").strip()
    text = str(exc).strip().rstrip(".") or type(exc).__name__
    return f"{text} ({detail})" if detail else text


def query_states_via_transport(rt: ResolvedTransport, job_ids: list[str]) -> JobStates:
    """Batched ``squeue``, then ``sacct``, for *job_ids* on *rt*'s cluster."""
    from srunx.domain.job_ids import array_task
    from srunx.observability.storage.cli_helpers import recorded_array_ids
    from srunx.slurm.state_query import query_job_states
    from srunx.transport import slurm_runner_for

    recorded = recorded_array_ids(
        [j for j in job_ids if array_task(j) is None], scheduler_key=rt.scheduler_key
    )
    return query_job_states(slurm_runner_for(rt), job_ids, recorded_arrays=recorded)


def cluster_for_scheduler_key(scheduler_key: str) -> str:
    """The configured cluster a history ``scheduler_key`` belongs to.

    ``ssh:<name>`` is cluster ``<name>``; ``local`` is the (single) cluster
    with ``transport = 'local'``. Raises :class:`LookupError` when there is
    none.
    """
    if scheduler_key.startswith("ssh:"):
        return scheduler_key[4:]
    from srunx.common.config import load_settings

    for name, cfg in load_settings(reload=True).clusters.items():
        if cfg.transport == "local":
            return name
    raise LookupError("no cluster with transport = 'local' is configured")


def query_states_by_scheduler_key(scheduler_key: str, job_ids: list[str]) -> JobStates:
    """:data:`StateQuery` for the CLI: open the cluster, ask once, close.

    Raises whatever prevents asking (unknown cluster, SSH failure, ``squeue``
    failed, ``sacct`` unavailable); :func:`refresh_history_rows` turns it
    into a warning.
    """
    from srunx.transport import open_transport

    name = cluster_for_scheduler_key(scheduler_key)
    rt, close = open_transport(cluster=name, banner=False)
    try:
        if rt.scheduler_key != scheduler_key:
            raise LookupError(
                f"cluster {name!r} is now configured as {rt.scheduler_key!r}, "
                f"not {scheduler_key!r}"
            )
        return query_states_via_transport(rt, job_ids)
    finally:
        close()
        if rt.transport_type == "ssh":
            disconnect = getattr(rt.job_ops, "disconnect", None)
            if callable(disconnect):
                try:
                    disconnect()
                except Exception as exc:  # noqa: BLE001 — best-effort cleanup
                    logger.debug("SSH disconnect after refresh failed: {}", exc)
