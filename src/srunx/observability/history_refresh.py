"""Refresh the state of non-terminal jobs in srunx's history (#257).

``srunx history`` reads srunx's own SQLite, where a job keeps the status
recorded at submission until something observes it again. Before display,
the rows that are not terminal are grouped by cluster (``scheduler_key``) and
each cluster is asked via :func:`srunx.slurm.accounting.query_job_states`
(batched: one ``sacct`` per 500 jobs), within :data:`REFRESH_TIMEOUT_SECONDS`
and never while an earlier query to it that timed out is still running. What it
reports is stored back into the DB so later reads (and the Web UI) see it,
with compare-and-set: a row another observer changed since it was read keeps
(and shows) the stored value (see
:func:`srunx.observability.storage.cli_helpers.record_refreshed_states`).

What is shown when the state cannot be learned (never stored):

* the cluster cannot be reached or queried in time (not configured, SSH
  failure, timeout, ``sacct`` unavailable): every such row is ``UNKNOWN``,
  with one warning per cluster;
* ``sacct`` answered but did not report the job, or its rows could not be
  read (accounting lag right after submission, purged records): the row is ``UNKNOWN`` and the DB keeps the
  recorded status, with one warning per cluster naming the jobs.

Each returned row gets ``state_source``: ``"history"`` (recorded value, not
refreshed), ``"sacct"`` (refreshed now), ``"unavailable"`` or ``"not_found"``.
"""

from __future__ import annotations

import contextvars
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from srunx.common.logging import get_logger
from srunx.observability.storage.cli_helpers import (
    record_refreshed_states,
    utc_iso,
)
from srunx.slurm.array_state import SEVERITY
from srunx.slurm.states import SLURM_TERMINAL_JOB_STATES

if TYPE_CHECKING:
    from srunx.slurm.protocols import JobSnapshot
    from srunx.transport import ResolvedTransport

logger = get_logger(__name__)

StateSource = Literal["history", "sacct", "unavailable", "not_found"]
StateQuery = Callable[[str, list[str]], "dict[str, JobSnapshot]"]
"""``(scheduler_key, job ids) -> {job id: snapshot}``; raises when the
cluster could not be asked."""

TERMINAL_STATES: frozenset[str] = frozenset(SEVERITY) | SLURM_TERMINAL_JOB_STATES

_MAX_IDS_IN_WARNING = 10
# Wall-clock budget per cluster for connecting and running its ``sacct`` calls
# (which is itself bounded remotely by STATE_QUERY_TIMEOUT, see accounting).
REFRESH_TIMEOUT_SECONDS = 30.0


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
    timeout: float = REFRESH_TIMEOUT_SECONDS,
) -> RefreshResult:
    """Return *rows* with non-terminal states refreshed; see the module docstring.

    *rows* are :meth:`JobRepository.list_recent_as_dict` dicts (they carry
    ``scheduler_key``); they are copied, not modified. *query* is called once
    per ``scheduler_key`` that has non-terminal rows and is given *timeout*
    seconds; an exception or the deadline marks that cluster unavailable and
    is reported in ``warnings``.

    A row the DB changed between the read and the write (the poller or a CLI
    monitor stored a state meanwhile) keeps that stored state, shown with its
    stored end and duration and ``state_source: "history"``: it may be newer
    than this ``sacct`` answer. A watched job is shown refreshed but not
    stored (the poller owns it).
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
            states = _call_with_deadline(query, scheduler_key, ids, timeout)
        except Exception as exc:  # noqa: BLE001 — contained to this cluster
            warnings.append(
                f"Could not refresh job states on cluster {label!r}: "
                f"{_reason(exc)}. Their status is shown as UNKNOWN."
            )
            for row in group:
                _mark_unknown(row, "unavailable")
            continue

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
        for row in group:
            jid = str(row["job_id"])
            snap = states.get(jid)
            if jid in kept:
                row.update(kept[jid])
                continue
            if snap is None or snap.status == "UNKNOWN":
                _mark_unknown(row, "not_found")
                missing.append(jid)
                continue
            row["status"] = snap.status
            row["state_source"] = "sacct"
            if snap.duration_secs is not None:
                row["duration_seconds"] = snap.duration_secs
            if snap.completed_at is not None:
                row["completed_at"] = utc_iso(snap.completed_at)
        if missing:
            shown = ", ".join(missing[:_MAX_IDS_IN_WARNING])
            more = len(missing) - _MAX_IDS_IN_WARNING
            if more > 0:
                shown += f" (+{more} more)"
            warnings.append(
                f"sacct on cluster {label!r} did not report job(s) {shown}, "
                "or their rows could not be read; shown as UNKNOWN (the "
                "recorded status is kept)."
            )

    return RefreshResult(rows=out, warnings=warnings)


# Scheduler keys with a refresh query that passed its deadline and has not
# ended yet, with how many such queries there are. A long-lived MCP server
# would otherwise start a new thread and SSH connection on every call against
# a hung cluster. Queries still within their deadline do not count, so
# concurrent healthy calls to one cluster all run.
_hung: dict[str, int] = {}
_hung_lock = threading.Lock()


def _call_with_deadline(
    query: StateQuery, scheduler_key: str, ids: list[str], timeout: float
) -> dict[str, JobSnapshot]:
    """Run *query* in a daemon thread and give up after *timeout* seconds.

    The SSH connect has no timeout of its own, so a black-holed host would
    otherwise hold the command for the OS TCP timeout. A query cut off here
    keeps running in its daemon thread (it cannot be interrupted) but its
    answer is discarded and it does not keep the process alive. Until it
    ends, new calls for the same cluster fail at once and the cluster is
    reported unavailable.
    """
    with _hung_lock:
        if _hung.get(scheduler_key):
            raise RuntimeError(
                "an earlier query to this cluster timed out and is still running"
            )

    box: dict[str, Any] = {}
    marked_hung = False
    done = threading.Event()
    ctx = contextvars.copy_context()

    def target() -> None:
        try:
            box["value"] = ctx.run(query, scheduler_key, ids)
        except BaseException as exc:  # noqa: BLE001 — re-raised by the caller
            box["error"] = exc
        finally:
            # ``done`` is set under the lock so the caller's "still running?"
            # check and this release cannot interleave.
            with _hung_lock:
                if marked_hung:
                    left = _hung.get(scheduler_key, 0) - 1
                    if left > 0:
                        _hung[scheduler_key] = left
                    else:
                        _hung.pop(scheduler_key, None)
                done.set()

    threading.Thread(
        target=target, name=f"history-refresh-{scheduler_key}", daemon=True
    ).start()
    if not done.wait(timeout):
        with _hung_lock:
            if not done.is_set():
                marked_hung = True
                _hung[scheduler_key] = _hung.get(scheduler_key, 0) + 1
                raise TimeoutError(f"timed out after {timeout:g} s")
    if "error" in box:
        raise box["error"]
    return box["value"]  # type: ignore[no-any-return]


def _mark_unknown(row: dict[str, Any], source: StateSource) -> None:
    row["status"] = "UNKNOWN"
    row["state_source"] = source


def _reason(exc: Exception) -> str:
    detail = str(getattr(exc, "detail", "") or "").strip()
    text = str(exc).strip().rstrip(".") or type(exc).__name__
    return f"{text} ({detail})" if detail else text


def query_states_via_transport(
    rt: ResolvedTransport, job_ids: list[str]
) -> dict[str, JobSnapshot]:
    """One batched ``sacct`` for *job_ids* on *rt*'s cluster."""
    from srunx.domain.job_ids import array_task
    from srunx.observability.storage.cli_helpers import recorded_array_ids
    from srunx.slurm.accounting import query_job_states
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


def query_states_by_scheduler_key(
    scheduler_key: str, job_ids: list[str]
) -> dict[str, JobSnapshot]:
    """:data:`StateQuery` for the CLI: open the cluster, ask once, close.

    Raises whatever prevents asking (unknown cluster, SSH failure, ``sacct``
    unavailable); :func:`refresh_history_rows` turns it into a warning.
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
