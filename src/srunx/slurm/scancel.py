"""One native ``scancel`` call for several job ids, and what it did to each.

``scancel 1 2 3`` cancels every id it can and reports the others on stderr
(``scancel: error: Kill job error on job id 2: Invalid job id specified``),
exiting 1 if any failed. :func:`classify_scancel` turns that answer back into
one :class:`CancelOutcome` per requested id:

* ``cancelled`` - scancel named no error for the id;
* ``not_found`` - ``Invalid job id`` (unknown, or purged from the controller);
* ``refused`` - another error for the id (already finished, not your job, ...);
* ``failed`` - scancel failed without naming the id (controller unreachable,
  ``scancel`` missing), so whether the id was cancelled is not known.

An error line naming an array task (``5_2``) belongs to the only requested id
with the same base (``5`` or ``5_[1-3]``). A request for a single id takes
every ``scancel:`` line, because some Slurm versions omit the id from the
message. Other stderr lines (a login banner over SSH) only matter when the exit
code is non-zero.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from srunx.domain.job_ids import base_job_id, normalize_job_id

CancelStatus = Literal["cancelled", "not_found", "refused", "failed"]

# Native scancel's ``--state`` accepts only these (scancel(1)).
SCANCEL_STATES = frozenset({"PENDING", "PD", "RUNNING", "R", "SUSPENDED", "S"})

# ``job id <id>: <reason>``; the id ends at the first ": " so a range with a
# step (``7_[1-9:2]``) stays whole.
_ERROR_RE = re.compile(r"\bjob (?:step )?id (?P<id>\S+?):\s+(?P<reason>.*\S)")


@dataclass(frozen=True)
class CancelOutcome:
    job_id: str
    status: CancelStatus
    detail: str = ""


@dataclass(frozen=True)
class ScancelResult:
    """``outcomes`` has one entry per requested id (empty for a filter-only call)."""

    outcomes: list[CancelOutcome]
    returncode: int
    stderr: str


def normalize_state_filter(value: str) -> str:
    """Upper-cased ``--state`` value; ``ValueError`` unless scancel accepts it."""
    state = value.strip().upper()
    if state not in SCANCEL_STATES:
        raise ValueError(
            f"invalid state {value!r} (expected PENDING, RUNNING or SUSPENDED)"
        )
    return state


def scancel_argv(
    job_ids: Sequence[str],
    *,
    name: str | None = None,
    state: str | None = None,
) -> list[str]:
    """``scancel`` argv for *job_ids* and filters; ``ValueError`` on bad input."""
    ids = [normalize_job_id(j) for j in job_ids]
    if not ids and name is None and state is None:
        raise ValueError("scancel needs a job id, a name or a state")
    argv = ["scancel"]
    if name is not None:
        argv.append(f"--name={name}")
    if state is not None:
        argv.append(f"--state={normalize_state_filter(state)}")
    return [*argv, *ids]


def _owner(error_id: str, job_ids: Sequence[str]) -> str | None:
    if error_id in job_ids:
        return error_id
    same_base = [j for j in job_ids if base_job_id(j) == base_job_id(error_id)]
    return same_base[0] if len(same_base) == 1 else None


def classify_scancel(
    job_ids: Sequence[str], returncode: int, stderr: str
) -> list[CancelOutcome]:
    """One outcome per id in *job_ids* from a ``scancel`` exit code and stderr."""
    reasons: dict[str, list[str]] = {}
    unattributed: list[str] = []
    for raw in stderr.splitlines():
        line = raw.strip()
        if not line:
            continue
        match = _ERROR_RE.search(line)
        owner = _owner(match["id"], job_ids) if match else None
        if match and owner is not None:
            reason = match["reason"]
            if owner != match["id"]:
                reason = f"{match['id']}: {reason}"
            reasons.setdefault(owner, []).append(reason)
        elif len(job_ids) == 1 and line.startswith("scancel:"):
            reasons.setdefault(job_ids[0], []).append(
                line.removeprefix("scancel: ").removeprefix("error: ")
            )
        else:
            unattributed.append(line)

    unexplained = returncode != 0 and (bool(unattributed) or not reasons)
    failure = "; ".join(unattributed) or f"scancel exited {returncode}"
    outcomes: list[CancelOutcome] = []
    for job_id in job_ids:
        own = reasons.get(job_id)
        if own:
            not_found = all("invalid job id" in r.lower() for r in own)
            status: CancelStatus = "not_found" if not_found else "refused"
            outcomes.append(CancelOutcome(job_id, status, "; ".join(own)))
        elif unexplained:
            outcomes.append(CancelOutcome(job_id, "failed", failure))
        else:
            outcomes.append(CancelOutcome(job_id, "cancelled"))
    return outcomes
