"""Low-level SLURM output parsing — regex + datetime parsers."""

from __future__ import annotations

import re
from collections.abc import Callable, Collection, Iterable
from datetime import UTC, datetime

from srunx.common.slurm_env import (  # re-exported
    FULL_ARRAY_ENV,
    QUERY_ENV_PREFIXES,
    query_env,
)
from srunx.domain.job_ids import (
    array_task,
    base_job_id,
    het_job_id,
    is_array_range,
    try_parse_job_id,
)
from srunx.slurm.protocols import (
    JobSnapshot,
    parse_slurm_datetime,
    parse_slurm_duration,
)

# ``%i|%T|%S|%M|%N|%r|%j``: the job name is last because it may contain ``|``.
SQUEUE_STATUS_FORMAT = "%i|%T|%S|%M|%N|%r|%j"
# sacct counterpart; again the name is last.
SACCT_STATUS_FORMAT = "JobID,State,Start,End,Elapsed,NodeList,ExitCode,JobName"

# Shared regex for parsing GPU counts from SLURM TRES/Gres strings.
# Matches: "gpu:8", "gres/gpu=8", "gpu:NVIDIA-A100:8", "gpu/4", etc.
GPU_TRES_RE = re.compile(r"gpu[:/=](?:[^:]+:)?(\d+)", re.IGNORECASE)


def _clean(value: str) -> str | None:
    value = value.strip()
    return value or None


def _slurm_time(value: str) -> datetime | None:
    """A SLURM time field: epoch seconds (``SLURM_TIME_FORMAT=%s``, UTC) or
    the default ISO form in the cluster's local time (naive). Digits that are
    no epoch time (a user format such as ``%Y%m%d%H%M%S``) are no time."""
    value = value.strip()
    if value.isdigit():
        try:
            return datetime.fromtimestamp(int(value), tz=UTC) if int(value) else None
        except (ValueError, OverflowError, OSError):
            return None
    return parse_slurm_datetime(value)


def squeue_status_snapshot(job_id: str, parts: list[str]) -> JobSnapshot:
    """Build a snapshot from a ``SQUEUE_STATUS_FORMAT`` row (5+ fields)."""
    return JobSnapshot(
        status=parts[1].strip(),
        started_at=_slurm_time(parts[2]),
        duration_secs=parse_slurm_duration(parts[3]),
        nodelist=_clean(parts[4]),
        reason=_clean(parts[5]) if len(parts) > 5 else None,
        name=_clean("|".join(parts[6:])) if len(parts) > 6 else None,
        is_array_range=is_array_range(job_id),
    )


def sacct_status_snapshot(job_id: str, parts: list[str]) -> JobSnapshot:
    """Build a snapshot from a ``SACCT_STATUS_FORMAT`` row (6+ fields)."""
    raw_state = parts[1].strip()
    words = raw_state.split()
    return JobSnapshot(
        status=words[0] if words else "UNKNOWN",
        # ``CANCELLED by 1000`` carries who cancelled it.
        reason=" ".join(words[1:]) or None,
        started_at=parse_slurm_datetime(parts[2]),
        completed_at=parse_slurm_datetime(parts[3]),
        duration_secs=parse_slurm_duration(parts[4]),
        nodelist=_clean(parts[5]),
        exit_code=_clean(parts[6]) if len(parts) > 6 else None,
        name=_clean("|".join(parts[7:])) if len(parts) > 7 else None,
        is_array_range=is_array_range(job_id),
    )


STEP_ID_RE = re.compile(r"^\d+(?:_\d+|\+\d+)?\.")
# The job of an array's task / range row or a heterogeneous job's component
# row (``123_4``, ``123+1``).
_GROUPED_ROW_RE = re.compile(r"^(\d+)[_+]")


def _status_rows(
    stdout: str,
    *,
    min_fields: int,
    snapshot: Callable[[str, list[str]], JobSnapshot],
    unreadable: set[str],
) -> list[tuple[str, JobSnapshot]]:
    rows: list[tuple[str, JobSnapshot]] = []
    for line in stdout.strip().splitlines():
        parts = line.split("|")
        raw_id = parts[0].strip()
        if STEP_ID_RE.match(raw_id):
            continue
        jid = try_parse_job_id(raw_id)
        if jid is None and het_job_id(raw_id) is not None:
            jid = raw_id
        if jid is None or len(parts) < min_fields:
            grouped = _GROUPED_ROW_RE.match(raw_id)
            if grouped is not None:
                unreadable.add(grouped.group(1))
            continue
        rows.append((jid, snapshot(jid, parts)))
    return rows


def parse_squeue_status_rows(
    stdout: str, *, unreadable: set[str]
) -> list[tuple[str, JobSnapshot]]:
    """``(job id, snapshot)`` for each ``SQUEUE_STATUS_FORMAT`` row.

    A heterogeneous job's component rows keep their ids (``123+0``,
    ``123+1``; ``resolve_queue_by_ids`` folds them into ``123``). A row of
    an array or a heterogeneous job (``<id>_...``, ``<id>+...``) that cannot
    be read adds ``<id>`` to *unreadable* (see ``resolve_queue_by_ids``).
    Other unreadable rows are skipped.
    """
    return _status_rows(
        stdout, min_fields=5, snapshot=squeue_status_snapshot, unreadable=unreadable
    )


def parse_sacct_status_rows(
    stdout: str, *, unreadable: set[str]
) -> list[tuple[str, JobSnapshot]]:
    """:func:`parse_squeue_status_rows` for ``SACCT_STATUS_FORMAT``; step rows
    (``123.batch``, ``123_4.extern``, ``123+1.0``) are skipped."""
    return _status_rows(
        stdout, min_fields=6, snapshot=sacct_status_snapshot, unreadable=unreadable
    )


__all__ = [
    "FULL_ARRAY_ENV",
    "GPU_TRES_RE",
    "QUERY_ENV_PREFIXES",
    "SACCT_STATUS_FORMAT",
    "SQUEUE_STATUS_FORMAT",
    "parse_sacct_status_rows",
    "parse_slurm_datetime",
    "parse_slurm_duration",
    "parse_squeue_status_rows",
    "query_env",
    "sacct_status_snapshot",
    "squeue_status_snapshot",
]


def is_invalid_job_id_error(stderr: str | None) -> bool:
    """``squeue`` answers ``Invalid job id`` for ids it no longer remembers.

    That is an answer ("not in the queue"), not a failure to ask.
    """
    return bool(stderr) and "invalid job id" in str(stderr).lower()


# The workflow monitors' squeue (#299) asks only the cluster srunx talks to
# (``--local``: in a federation a sibling cluster must not answer for the
# job). Over SSH its exit status and the shell's ``SLURM_CLUSTERS`` come
# back on a line printed after it, so its rows count only when squeue
# finished (the line is the last one) and the cluster it asked is known.
SQUEUE_EXIT_MARKER = "srunx-squeue-exit"
SQUEUE_TRAILER = (
    f"; printf '\\n{SQUEUE_EXIT_MARKER}=%s srunx-clusters=%s\\n' "
    '"$?" "${SLURM_CLUSTERS-}"'
)
_SQUEUE_TRAILER_RE = re.compile(rf"^{SQUEUE_EXIT_MARKER}=(\d+) srunx-clusters=(.*)$")
# getopt refusing ``--local`` (Slurm older than 17.11): squeue stopped
# before asking the controller. glibc prints ``'--local'`` (older releases
# a backtick for the first quote), musl ``: local``. Only this option, so a
# login file's rejection of another option never counts.
_LOCAL_REJECTED_RE = re.compile(
    r"unrecognized option(?: [`']--local'|: local)$", re.MULTILINE
)


def split_squeue_trailer(stdout: str) -> tuple[str, int, str] | None:
    """``(rows, squeue's exit status, SLURM_CLUSTERS)`` from the output of a
    command ending in :data:`SQUEUE_TRAILER`; ``None`` when its last
    non-empty line is not that line (the shell stopped before it)."""
    lines = stdout.rstrip("\n").split("\n")
    match = _SQUEUE_TRAILER_RE.match(lines[-1]) if lines else None
    if match is None:
        return None
    return "\n".join(lines[:-1]), int(match.group(1)), match.group(2)


def names_several_clusters(value: str) -> bool:
    """``SLURM_CLUSTERS`` naming several clusters (a ``,``) or ``all``: the
    rule scancel uses (see :mod:`srunx.slurm.scancel`)."""
    return "," in value or value.strip().lower() == "all"


def squeue_rejected_local(stderr: str) -> bool:
    """squeue's getopt rejected ``--local`` (see :data:`_LOCAL_REJECTED_RE`)."""
    return _LOCAL_REJECTED_RE.search(stderr) is not None


def ids_without_rows(
    job_ids: Iterable[str],
    row_ids: Iterable[str],
    *,
    records: Collection[str] = (),
    unreadable: Collection[str] = (),
) -> frozenset[str]:
    """The *job_ids* no command had a row or record for
    (:attr:`~srunx.slurm.protocols.QueueAnswer.unseen`).

    A row speaks for its own id, a task or range row (``123_4``,
    ``123_[5-9]``) also for its array's id, and a heterogeneous job's
    component row (``123+1``) for that job's id. *records* are ids an
    ``scontrol`` record answered; *unreadable* holds the base ids of rows
    that could not be read, which speak for that job and its tasks.
    """
    seen = set(records)
    for rid in row_ids:
        seen.add(rid)
        if array_task(rid) is not None:
            seen.add(base_job_id(rid))
        elif (het := het_job_id(rid)) is not None:
            seen.add(het)
    return frozenset(
        jid for jid in job_ids if jid not in seen and base_job_id(jid) not in unreadable
    )


def scontrol_job_snapshot(job_id: str, output: str) -> JobSnapshot | None:
    """*job_id*'s state from ``scontrol show job <job_id>``; ``None`` when the
    output has no ``JobState=``.

    It counts only as the job's own record: several records, or for a bare
    id an array's (``ArrayJobId=<job_id>``: the array, or its one remaining
    task), are ``UNKNOWN``, because the first ``JobState=`` is then one
    task's (also when they have all ended: :func:`scontrol_array_ended`
    tells the monitors' query to count such an array as unseen). A task
    id's record is its own. The
    records of a heterogeneous job's components (each ``HetJobId=<job_id>``)
    are that job's, folded as its ``squeue`` / ``sacct`` rows are (see
    :func:`~srunx.slurm.array_state.aggregate_parent_state`).
    """
    from srunx.ssh.core.utils import parse_scontrol_job_state

    state = parse_scontrol_job_state(output)
    if state is None:
        return None
    if array_task(job_id) is None:
        het = _het_records_state(job_id, output)
        if het is not None:
            return het
    if output.count("JobState=") != 1 or (
        array_task(job_id) is None
        and re.search(rf"\bArrayJobId={re.escape(job_id)}\b", output) is not None
    ):
        return JobSnapshot(status="UNKNOWN")
    return JobSnapshot(status=state, is_array_range=is_array_range(job_id))


def scontrol_array_ended(job_id: str, output: str) -> bool:
    """``scontrol show job <job_id>`` printed only records of array *job_id*
    (each ``ArrayJobId=<job_id>``), and every one of them has ended.

    The controller drops each task's record ``MinJobAge`` after it ended, so
    the records left do not say how the array ended (the worst task may be
    gone): only that it did. Such a record still answers ``UNKNOWN`` (see
    :func:`scontrol_job_snapshot`), but the clients' query leaves the id in
    :attr:`~srunx.slurm.protocols.QueueAnswer.unseen`, so the monitors end
    it as ``NOT_FOUND`` (#299).
    """
    from srunx.slurm.states import SLURM_TERMINAL_JOB_STATES
    from srunx.ssh.core.utils import parse_scontrol_job_state

    if array_task(job_id) is not None:
        return False
    records = [r for r in re.split(r"\n\s*\n", output) if "JobState=" in r]
    own = re.compile(rf"\bArrayJobId={re.escape(job_id)}\b")
    return bool(records) and all(
        own.search(record) is not None
        and record.count("JobState=") == 1
        and parse_scontrol_job_state(record) in SLURM_TERMINAL_JOB_STATES
        for record in records
    )


def accounting_disabled(error: str | None) -> bool:
    """*error* (a failed ``sacct``'s message) says the cluster keeps no
    accounting: ``Slurm accounting storage is disabled``, sacct's answer
    when ``AccountingStorageType`` is not set. No later ``sacct`` can
    answer there."""
    return error is not None and "slurm accounting storage is disabled" in (
        error.lower()
    )


def _het_records_state(job_id: str, output: str) -> JobSnapshot | None:
    """The folded state of several ``scontrol`` records that are all
    components of heterogeneous job *job_id*; ``None`` when they are not."""
    from srunx.slurm.array_state import aggregate_parent_state
    from srunx.ssh.core.utils import parse_scontrol_job_state

    records = [r for r in re.split(r"\n\s*\n", output) if "JobState=" in r]
    own = re.compile(rf"\bHetJobId={re.escape(job_id)}\b")
    if len(records) < 2 or not all(own.search(r) for r in records):
        return None
    components: list[JobSnapshot] = []
    for record in records:
        state = parse_scontrol_job_state(record)
        if state is None or record.count("JobState=") != 1:
            return JobSnapshot(status="UNKNOWN")
        components.append(JobSnapshot(status=state))
    return aggregate_parent_state(active=components, accounting=[]) or JobSnapshot(
        status="UNKNOWN"
    )
