"""Queue filters shared by ``srunx squeue`` and the MCP ``list_jobs`` tool."""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from typing import Any


def compile_patterns(patterns: Iterable[str] | None) -> list[re.Pattern[str]]:
    """Compile repeatable ``--include`` / ``--exclude`` regexes.

    Raises:
        ValueError: a pattern is not a valid regular expression.
    """
    try:
        return [re.compile(p) for p in patterns or []]
    except re.error as exc:
        raise ValueError(f"Invalid regular expression: {exc}") from None


def filter_by_job_ids(jobs: list[Any], job_ids: Sequence[str] | None) -> list[Any]:
    """Keep only jobs whose (string) id is in *job_ids*; empty means no filter."""
    if not job_ids:
        return jobs
    wanted = set(job_ids)
    return [j for j in jobs if j.job_id in wanted]


def filter_queue_jobs(
    jobs: list[Any],
    include_patterns: list[re.Pattern[str]],
    exclude_patterns: list[re.Pattern[str]],
) -> list[Any]:
    """Apply repeatable regex filters across the queue's useful location fields."""

    def matches(job: Any, patterns: list[re.Pattern[str]]) -> bool:
        values = (
            getattr(job, "name", None),
            getattr(job, "partition", None),
            getattr(job, "nodelist", None),
            getattr(job, "requested_nodelist", None),
        )
        return any(
            pattern.search(str(value))
            for pattern in patterns
            for value in values
            if value
        )

    return [
        job
        for job in jobs
        if (not include_patterns or matches(job, include_patterns))
        and not matches(job, exclude_patterns)
    ]
