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
