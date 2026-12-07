"""Typer callbacks that validate job id arguments and options.

Job ids are strings (``123``, array task ``123_4``, range ``123_[1-5]``), so
Click must not convert them with ``int()``. A malformed id exits 2 like any
other bad parameter.
"""

from __future__ import annotations

import typer

from srunx.domain.job_ids import normalize_job_id


def parse_job_id(value: str) -> str:
    try:
        return normalize_job_id(value)
    except ValueError:
        raise typer.BadParameter(
            f"invalid job id {value!r} (expected 123, 123_4 or 123_[1-5])"
        ) from None


def parse_job_ids(values: list[str] | None) -> list[str] | None:
    if values is None:
        return None
    return [parse_job_id(v) for v in values]
