"""SLURM job id helpers.

Job ids are strings end to end so array task ids (``123_4``) survive intact
instead of being collapsed into ``1234`` by ``int()``. Accepted shapes:
``123``, ``123_4`` and range rows ``123_[1-5]`` / ``123_[1-5%2]``.
Heterogeneous-job ids (``123+0``) are not modelled.
"""

from __future__ import annotations

import re

JOB_ID_RE = re.compile(r"\d+(_(\d+|\[[0-9,\-:%]+\]))?")


def normalize_job_id(value: int | str) -> str:
    """Return *value* as a validated job id string; raise ``ValueError`` if malformed."""
    if isinstance(value, bool):
        raise ValueError(f"Invalid job id: {value!r}")
    if isinstance(value, int):
        if value < 0:
            raise ValueError(f"Invalid job id: {value!r}")
        return str(value)
    if not isinstance(value, str) or not JOB_ID_RE.fullmatch(value):
        raise ValueError(f"Invalid job id: {value!r}")
    return value


def try_parse_job_id(text: str) -> str | None:
    """Parser-side variant of :func:`normalize_job_id`: ``None`` instead of raising."""
    try:
        return normalize_job_id(text)
    except ValueError:
        return None


def base_job_id(job_id: str) -> str:
    """``"123_4"`` -> ``"123"``."""
    return job_id.split("_", 1)[0]


def has_positive_base(job_id: str) -> bool:
    """True when the base id is greater than zero (``"0"`` / ``"00_1"`` are not)."""
    return base_job_id(job_id).strip("0") != ""


def array_task(job_id: str) -> str | None:
    """``"123_4"`` -> ``"4"``, ``"123_[1-5]"`` -> ``"[1-5]"``, ``"123"`` -> ``None``."""
    _, sep, task = job_id.partition("_")
    return task if sep else None


_HET_COMPONENT_RE = re.compile(r"(\d+)\+\d+")


def het_job_id(row_id: str) -> str | None:
    """``"123+1"`` -> ``"123"``: the job a heterogeneous job's component row
    belongs to. ``squeue`` / ``sacct`` print one such row per component and
    none for the job id ``sbatch`` printed. ``None`` for any other id; a
    component id is not a job id srunx takes (see :func:`normalize_job_id`)."""
    match = _HET_COMPONENT_RE.fullmatch(row_id)
    return match.group(1) if match else None


def is_array_range(job_id: str) -> bool:
    """True for a range row such as ``123_[1-5]``."""
    task = array_task(job_id)
    return task is not None and task.startswith("[")


_RANGE_ELEMENT_RE = re.compile(r"(\d+)(?:-(\d+))?")


def is_well_formed_task_range(task: str) -> bool:
    """True for ``[1-3]`` / ``[1,4-6]``: comma-separated ids or ``start-end`` with start <= end."""
    if not (task.startswith("[") and task.endswith("]")):
        return False
    for element in task[1:-1].split(","):
        match = _RANGE_ELEMENT_RE.fullmatch(element)
        if match is None:
            return False
        if match[2] is not None and int(match[1]) > int(match[2]):
            return False
    return True


# Slurm keeps job and task ids in uint32_t: NO_VAL (0xfffffffe) and INFINITE
# (0xffffffff) are reserved, and a larger number wraps to another job's id.
# Federated ids use bits 26-31, so the job id bound is just below NO_VAL.
SLURM_MAX_JOB_ID = 0xFFFFFFFD
# MaxArraySize may not exceed 4000001, so no task id is above 4000000.
SLURM_MAX_ARRAY_TASK_ID = 4_000_000
_NUMBER_RE = re.compile(r"\d+")


def _canonical_within(text: str, low: int, high: int) -> bool:
    if not _NUMBER_RE.fullmatch(text) or (len(text) > 1 and text[0] == "0"):
        return False
    return low <= int(text) <= high


def is_slurm_job_id_in_range(job_id: str) -> bool:
    """True when every number in *job_id* is one Slurm job / task id.

    Job id 1..:data:`SLURM_MAX_JOB_ID`, task ids 0..:data:`SLURM_MAX_ARRAY_TASK_ID`
    (single or in a ``[a-b,c]`` range), no leading zeros (``0123`` and ``123``
    would name the same job). Shape is checked elsewhere; a non-number fails.
    """
    base, sep, task = job_id.partition("_")
    if not _canonical_within(base, 1, SLURM_MAX_JOB_ID):
        return False
    if not sep:
        return True
    if not task.startswith("["):
        return _canonical_within(task, 0, SLURM_MAX_ARRAY_TASK_ID)
    if not is_well_formed_task_range(task):
        return False
    bounds = re.split(r"[,\-]", task[1:-1])
    return all(_canonical_within(b, 0, SLURM_MAX_ARRAY_TASK_ID) for b in bounds)
