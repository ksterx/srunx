"""Low-level SLURM output parsing — regex + datetime parsers."""

from __future__ import annotations

import re

from srunx.domain.job_ids import is_array_range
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


def squeue_status_snapshot(job_id: str, parts: list[str]) -> JobSnapshot:
    """Build a snapshot from a ``SQUEUE_STATUS_FORMAT`` row (5+ fields)."""
    return JobSnapshot(
        status=parts[1].strip(),
        started_at=parse_slurm_datetime(parts[2]),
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


__all__ = [
    "GPU_TRES_RE",
    "SACCT_STATUS_FORMAT",
    "SQUEUE_STATUS_FORMAT",
    "parse_slurm_datetime",
    "parse_slurm_duration",
    "sacct_status_snapshot",
    "squeue_status_snapshot",
]


def is_invalid_job_id_error(stderr: str | None) -> bool:
    """``squeue`` answers ``Invalid job id`` for ids it no longer remembers.

    That is an answer ("not in the queue"), not a failure to ask.
    """
    return bool(stderr) and "invalid job id" in str(stderr).lower()
