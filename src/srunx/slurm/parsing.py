"""Low-level SLURM output parsing — regex + datetime parsers."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime

from srunx.domain.job_ids import is_array_range, try_parse_job_id
from srunx.slurm.protocols import (
    JobSnapshot,
    parse_slurm_datetime,
    parse_slurm_duration,
)

# ``%i|%T|%S|%M|%N|%r|%j``: the job name is last because it may contain ``|``.
SQUEUE_STATUS_FORMAT = "%i|%T|%S|%M|%N|%r|%j"
# sacct counterpart; again the name is last.
SACCT_STATUS_FORMAT = "JobID,State,Start,End,Elapsed,NodeList,ExitCode,JobName"
# Without it a long array task expression no longer parses: sacct cuts it at
# 64 bytes and marks the cut with ``...``, squeue's ``%i`` is cut at 31 bytes
# and loses its ``]``. Only 0 prints it in full: a positive N still cuts it at
# N bytes (any value lifts squeue's 31-byte ``%i`` limit).
FULL_ARRAY_ENV: Mapping[str, str] = {"SLURM_BITSTR_LEN": "0"}
# Variables squeue / sacct read as default options (squeue: SQUEUE_STATES,
# SQUEUE_USERS, SQUEUE_ARRAY, SQUEUE_FORMAT, ...; sacct: SACCT_FEDERATION,
# SACCT_LOCAL). A login profile setting one would filter or reshape the rows
# of srunx's own state queries (``SQUEUE_STATES=PENDING`` hides a running
# task, so its array looks pending), so they are removed for those queries.
QUERY_ENV_PREFIXES: tuple[str, ...] = ("SQUEUE_", "SACCT_")


def query_env(environ: Mapping[str, str]) -> dict[str, str]:
    """*environ* for srunx's own squeue / sacct state queries: without
    :data:`QUERY_ENV_PREFIXES` variables, plus :data:`FULL_ARRAY_ENV`."""
    kept = {k: v for k, v in environ.items() if not k.startswith(QUERY_ENV_PREFIXES)}
    return {**kept, **FULL_ARRAY_ENV}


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


STEP_ID_RE = re.compile(r"^\d+(?:_\d+)?\.")
_ARRAY_ROW_RE = re.compile(r"^(\d+)_")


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
        if jid is None or len(parts) < min_fields:
            array = _ARRAY_ROW_RE.match(raw_id)
            if array is not None:
                unreadable.add(array.group(1))
            continue
        rows.append((jid, snapshot(jid, parts)))
    return rows


def parse_squeue_status_rows(
    stdout: str, *, unreadable: set[str]
) -> list[tuple[str, JobSnapshot]]:
    """``(job id, snapshot)`` for each ``SQUEUE_STATUS_FORMAT`` row.

    A row of an array (``<id>_...``) that cannot be read adds ``<id>`` to
    *unreadable* (see ``resolve_queue_by_ids``). Other unreadable rows, such
    as the heterogeneous ``123+0`` the id parser does not model, are skipped.
    """
    return _status_rows(
        stdout, min_fields=5, snapshot=squeue_status_snapshot, unreadable=unreadable
    )


def parse_sacct_status_rows(
    stdout: str, *, unreadable: set[str]
) -> list[tuple[str, JobSnapshot]]:
    """:func:`parse_squeue_status_rows` for ``SACCT_STATUS_FORMAT``; step rows
    (``123.batch``, ``123_4.extern``) are skipped."""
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
