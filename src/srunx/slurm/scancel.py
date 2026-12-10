"""One native ``scancel -v`` call for several job ids, and what it did to each.

Formats are those of SchedMD's ``src/scancel/scancel.c`` (21.08 through master)
printed through ``src/common/log.c``:

* ``scancel: Terminating job <id>`` - logged by ``-v`` for every job scancel
  signals, *before* the kill request is sent;
* ``scancel: error: Kill job error on job id <id>: <reason>`` - the request
  failed. Without ``-v`` scancel hides ``Invalid job id specified`` and
  ``Job/step already completing or completed`` and still exits 0, which is
  why srunx always passes ``-v``.

:func:`classify_scancel` gives one :class:`CancelOutcome` per requested id:

* ``not_found`` / ``refused`` - an error line names the id (``Invalid job id``
  / any other reason, e.g. already finished or not your job);
* ``cancelled`` - a ``Terminating`` line names the id, no error line does, and
  scancel ran to completion;
* ``unknown`` - scancel confirmed nothing for the id (controller unreachable,
  ``scancel`` missing, an id it never reported, or scancel did not finish).

The exit status does not tell whether scancel finished: scancel exits with the
low 8 bits of the worst Slurm errno it met (``Access/permission denied``, 2002,
gives 210), so any value is possible after a normal run. Completion is decided
separately: locally a negative return code (killed by a signal) means it did
not finish; over SSH the remote shell prints :data:`SCANCEL_EXIT_MARKER` after
scancel returns, and a missing marker means it did not finish. A scancel
killed while its shell survives (exit 128+n) still looks finished; that gap
is accepted.

A line naming an array task (``5_2``, as ``scancel --ctld`` reports them)
belongs to the only requested id with the same base (``5`` or ``5_[1-3]``).

Filters (``--name`` / ``--state``) always carry ``--user=<uid>``: native
scancel only limits filters to the caller with ``--me`` / ``--user`` (``--me``
needs Slurm 22.05; ``--user`` with a numeric uid is what ``--me`` sends).

scancel runs without ``SCANCEL_*`` variables, with one inherited
``SLURM_CLUSTERS`` cluster kept (sbatch used it too), and is not run at all
when the variable names several clusters
(:class:`~srunx.common.exceptions.AmbiguousClustersError`); see
:data:`SCANCEL_ENV_PREFIXES` and :data:`SCANCEL_CLUSTERS_CHECK`.

The single-id ``cancel()`` of both clients runs the same call for one id and
turns its outcome into an exception with :func:`raise_unless_cancelled`.
"""

from __future__ import annotations

import re
import shlex
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from srunx.common.exceptions import (
    AmbiguousClustersError,
    JobAlreadyTerminalError,
    JobCancelRefusedError,
    JobNotFoundError,
    SchedulerUnavailableError,
)
from srunx.domain.job_ids import (
    base_job_id,
    is_slurm_job_id_in_range,
    normalize_job_id,
    try_parse_job_id,
)

CancelStatus = Literal["cancelled", "not_found", "refused", "unknown"]

# Native scancel's ``--state`` accepts only these (scancel(1)).
SCANCEL_STATES = frozenset({"PENDING", "PD", "RUNNING", "R", "SUSPENDED", "S"})

# What scancel's own id parser accepts (opt.c ``_xlate_job_step_ids``): a range
# is a hostlist expression, so squeue's ``[1-9:2]`` / ``[1-5%2]`` are invalid.
_SCANCEL_ID_RE = re.compile(r"\d+(_(\d+|\[[0-9,\-]+\]))?")
_TERMINATING_RE = re.compile(r"^scancel: Terminating (?:\w+ )?job (?P<id>\S+)$")
_KILL_ERROR_RE = re.compile(
    r"^scancel: error: Kill job error on job id (?P<id>\S+?): (?P<reason>.*\S)$"
)
_UID_RE = re.compile(r"\d+")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")


# ``SCANCEL_*`` add filters (NAME, USER, STATE, ...) or change behaviour
# (INTERACTIVE prompts, BATCH, FULL, CTLD, ...); none selects clusters. They
# are removed for scancel, by prefix: locally from its environment
# (:func:`scancel_env`), over SSH by the shared unset loop after srunx's
# environment setup (the SSH client's ``unset_env_prefixes``), where one that
# cannot be unset (read-only) stops the command before scancel runs.
SCANCEL_ENV_PREFIXES: tuple[str, ...] = ("SCANCEL_",)
# ``SLURM_CLUSTERS`` picks the clusters scancel acts on (opt.c ``_opt_env``),
# and sbatch / squeue / sacct honour it too, so one cluster is kept: it is
# where sbatch put the job. Several (``a,b``) or ``all`` would make scancel act
# on each of them while the job's cluster is unknown, so srunx refuses
# (:class:`AmbiguousClustersError`); an empty value is dropped.
# Remote form (bash, as commands run under ``bash -l -c``): runs after srunx's
# environment setup (secrets file, login profile) and the unset loop, so it
# judges what scancel would see. A refusal prints :data:`SCANCEL_REFUSED_MARKER`
# and exits instead of running scancel; an empty value that cannot be unset
# makes the check fail, which stops the command (see
# :func:`remote_scancel_command`).
# Every marker srunx prints is preceded by a newline, so it starts a line of
# its own even after a login file that left its last line unfinished.
SCANCEL_REFUSED_MARKER = "srunx-scancel-refused"
SCANCEL_CLUSTERS_CHECK = (
    'case "${SLURM_CLUSTERS-}" in '
    f"*,*|[Aa][Ll][Ll]) printf '\\n{SCANCEL_REFUSED_MARKER}=SLURM_CLUSTERS\\n'; "
    "exit 0;; '') unset SLURM_CLUSTERS;; esac"
)
_REFUSED_LINE_RE = re.compile(rf"{SCANCEL_REFUSED_MARKER}=(\w+)")
SCANCEL_EXIT_MARKER = "srunx-scancel-exit"
_EXIT_LINE_RE = re.compile(rf"{SCANCEL_EXIT_MARKER}=(\d+)")

# ``id -u`` behind a marker: ``bash -l`` may print profile output to stdout.
UID_COMMAND = "printf '\\nsrunx-uid=%s\\n' \"$(id -u)\""
_UID_LINE_RE = re.compile(r"srunx-uid=(\d+)")


def scancel_env(environ: Mapping[str, str]) -> dict[str, str]:
    """*environ* for scancel: without ``SCANCEL_*`` and an empty ``SLURM_CLUSTERS``.

    Raises :class:`AmbiguousClustersError` when ``SLURM_CLUSTERS`` names
    several clusters (or ``all``).
    """
    clusters = environ.get("SLURM_CLUSTERS")
    if clusters is not None and ("," in clusters or clusters.lower() == "all"):
        raise AmbiguousClustersError(clusters)
    return {
        key: value
        for key, value in environ.items()
        if not key.startswith("SCANCEL_") and (key != "SLURM_CLUSTERS" or value)
    }


@dataclass(frozen=True)
class CancelOutcome:
    job_id: str
    status: CancelStatus
    detail: str = ""


@dataclass(frozen=True)
class ScancelResult:
    """``outcomes`` has one entry per requested id (empty for a filter-only call).

    ``completed`` is False when scancel may have stopped before sending its
    kill requests (see the module docstring). ``not_run`` says why scancel was
    never started, when srunx knows (over SSH: a ``SCANCEL_*`` variable it
    cannot unset); every outcome is then ``unknown`` with it as the detail.
    """

    outcomes: list[CancelOutcome]
    returncode: int
    stderr: str
    completed: bool
    not_run: str | None = None


def validate_scancel_job_id(value: str) -> str:
    """*value* if scancel can act on it as a job id; ``ValueError`` otherwise.

    Checked before any scancel runs, so a bad id never leaves a multi-cluster
    cancel half done: job id 1..4294967293, task ids 0..4000000 (a larger
    number wraps in Slurm's uint32 and names another job), no leading zeros,
    and a task range of comma-separated ids or ``start-end`` with start <= end.
    """
    job_id = normalize_job_id(value)
    if not _SCANCEL_ID_RE.fullmatch(job_id) or not is_slurm_job_id_in_range(job_id):
        raise ValueError(f"Invalid job id for scancel: {value!r}")
    return job_id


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
    user: str | None = None,
) -> list[str]:
    """``scancel -v`` argv for *job_ids* and filters; ``ValueError`` on bad input.

    *user* (a numeric uid) is required with a filter, so a filter never
    reaches other users' jobs.
    """
    ids = [validate_scancel_job_id(j) for j in job_ids]
    if name is not None and _CONTROL_RE.search(name):
        # scancel echoes the name into its own stderr lines, so a newline
        # could forge a "Terminating job" line.
        raise ValueError("--name must not contain control characters")
    has_filter = name is not None or state is not None
    if not ids and not has_filter:
        raise ValueError("scancel needs a job id, a name or a state")
    if has_filter and (user is None or not _UID_RE.fullmatch(user)):
        raise ValueError(f"a filter needs the owner's numeric uid, got {user!r}")
    argv = ["scancel", "-v"]
    if name is not None:
        argv.append(f"--name={name}")
    if state is not None:
        argv.append(f"--state={normalize_state_filter(state)}")
    if has_filter:
        argv.append(f"--user={user}")
    return [*argv, *ids]


def parse_uid(stdout: str) -> str:
    """The uid from :data:`UID_COMMAND`'s stdout; ``ValueError`` unless exactly
    one ``srunx-uid=<number>`` line is there (other lines are profile output).
    """
    uids = [
        match[1]
        for line in stdout.splitlines()
        if (match := _UID_LINE_RE.fullmatch(line.strip()))
    ]
    if len(uids) != 1:
        raise ValueError(f"could not read the uid from {stdout!r}")
    return uids[0]


def remote_scancel_command(argv: Sequence[str]) -> str:
    """Shell command for *argv* on the cluster, run after the unset loop of
    :data:`SCANCEL_ENV_PREFIXES`: :data:`SCANCEL_CLUSTERS_CHECK`, then scancel
    and :data:`SCANCEL_EXIT_MARKER` with scancel's exit status on stdout.

    The steps are joined with ``&&`` and the marker is in one group with
    scancel, so a step that fails first (the check, or the setup and loop
    this command is chained to) runs neither: the marker means scancel ran.
    A newline goes to stderr before scancel and to stdout before the marker,
    so scancel's first line and the marker each start a line of their own.
    """
    return (
        f"{SCANCEL_CLUSTERS_CHECK} && {{ printf '\\n' >&2; {shlex.join(argv)}; "
        f"printf '\\n{SCANCEL_EXIT_MARKER}=%s\\n' \"$?\"; }}"
    )


def parse_scancel_exit(stdout: str) -> int | None:
    """scancel's exit status from the marker; ``None`` unless exactly one marker."""
    codes = [
        match[1]
        for line in stdout.splitlines()
        if (match := _EXIT_LINE_RE.fullmatch(line.strip()))
    ]
    return int(codes[0]) if len(codes) == 1 else None


def parse_scancel_refusal(stdout: str) -> str | None:
    """The variable the remote shell refused to run scancel with
    (:data:`SCANCEL_REFUSED_MARKER` on a line of its own), or ``None``."""
    for line in stdout.splitlines():
        if match := _REFUSED_LINE_RE.fullmatch(line.strip()):
            return match[1]
    return None


@dataclass
class _Parsed:
    terminating: list[str]
    errors: dict[str, list[str]]
    other_errors: list[str]


def _parse(stderr: str) -> _Parsed:
    parsed = _Parsed([], {}, [])
    for raw in stderr.splitlines():
        line = raw.strip()
        if not line:
            continue
        if (match := _TERMINATING_RE.match(line)) and try_parse_job_id(match["id"]):
            parsed.terminating.append(match["id"])
        elif match := _KILL_ERROR_RE.match(line):
            parsed.errors.setdefault(match["id"], []).append(match["reason"])
        elif not line.startswith("scancel: ") or line.startswith("scancel: error: "):
            # Other ``scancel:`` lines are ``-v`` chatter (plugin loading etc.).
            parsed.other_errors.append(line.removeprefix("scancel: "))
    return parsed


def _owner(reported_id: str, job_ids: Sequence[str]) -> str | None:
    if reported_id in job_ids:
        return reported_id
    same_base = [j for j in job_ids if base_job_id(j) == base_job_id(reported_id)]
    return same_base[0] if len(same_base) == 1 else None


def classify_scancel(
    job_ids: Sequence[str], returncode: int, stderr: str, *, completed: bool
) -> list[CancelOutcome]:
    """One outcome per id in *job_ids* from a ``scancel -v`` run.

    *completed* says whether scancel ran to completion; when it did not, a
    ``Terminating`` line confirms nothing (it precedes the kill request).
    """
    parsed = _parse(stderr)
    confirmed: set[str] = set()
    for reported in parsed.terminating:
        if (owner := _owner(reported, job_ids)) is not None:
            confirmed.add(owner)
    reasons: dict[str, list[str]] = {}
    for reported, own in parsed.errors.items():
        owner = _owner(reported, job_ids)
        if owner is None:
            parsed.other_errors.extend(f"{reported}: {r}" for r in own)
            continue
        prefix = "" if owner == reported else f"{reported}: "
        reasons.setdefault(owner, []).extend(prefix + r for r in own)

    if not completed:
        confirmed.clear()
        unconfirmed = "; ".join(
            [*parsed.other_errors, f"scancel did not finish ({returncode})"]
        )
    elif parsed.other_errors:
        unconfirmed = "; ".join(parsed.other_errors)
    elif returncode != 0:
        unconfirmed = f"scancel exited {returncode}"
    else:
        unconfirmed = "scancel did not confirm the job"

    outcomes: list[CancelOutcome] = []
    for job_id in job_ids:
        if errors := reasons.get(job_id):
            not_found = all("invalid job id" in r.lower() for r in errors)
            status: CancelStatus = "not_found" if not_found else "refused"
            outcomes.append(CancelOutcome(job_id, status, "; ".join(errors)))
        elif job_id in confirmed:
            outcomes.append(CancelOutcome(job_id, "cancelled"))
        else:
            outcomes.append(CancelOutcome(job_id, "unknown", unconfirmed))
    return outcomes


_ALREADY_DONE = "already completing or completed"
# slurm_strerror texts for a kill request that may not have reached slurmctld.
_NOT_REACHED = (
    "unable to contact slurm controller",
    "socket timed out",
    "backup controller in standby mode",
    "zero bytes were transmitted or received",
)


def raise_unless_cancelled(outcome: CancelOutcome) -> None:
    """Return only when scancel confirmed the cancel of ``outcome.job_id``.

    Raises:
        JobNotFoundError: scancel does not know the id.
        JobAlreadyTerminalError: every error for the id says it already ended.
        JobCancelRefusedError: scancel refused for another reason.
        SchedulerUnavailableError: scancel confirmed nothing, or an error says
            the controller was not reached (``detail`` says why); the job may
            or may not have been cancelled.
    """
    # Messages read like ``srunx scancel``'s per-id lines.
    job_id, detail = outcome.job_id, outcome.detail
    if outcome.status == "cancelled":
        return
    if outcome.status == "not_found":
        raise JobNotFoundError(f"Job {job_id} not found")
    # ``detail`` of a refusal joins one reason per error line with "; ".
    reasons = detail.lower().split("; ")
    if outcome.status == "refused":
        if all(_ALREADY_DONE in r for r in reasons):
            raise JobAlreadyTerminalError(f"Job {job_id} not cancelled: {detail}")
        if not any(text in r for r in reasons for text in _NOT_REACHED):
            raise JobCancelRefusedError(f"Job {job_id} not cancelled: {detail}")
    raise SchedulerUnavailableError(
        f"Job {job_id} may not be cancelled: {detail}", detail=detail
    )


def terminated_job_ids(stderr: str) -> list[str]:
    """Job ids / array ranges a filter-only ``scancel -v`` signalled with no
    error reported for them (a range such as ``123_[0-99]`` is one entry)."""
    parsed = _parse(stderr)
    seen = dict.fromkeys(parsed.terminating)
    return [j for j in seen if j not in parsed.errors]


def kill_errors(stderr: str) -> list[tuple[str, str]]:
    """``(job id, reason)`` for every ``Kill job error`` line."""
    return [
        (job_id, reason)
        for job_id, reasons in _parse(stderr).errors.items()
        for reason in reasons
    ]


def other_errors(stderr: str) -> list[str]:
    """Error lines that name no job (``-v`` chatter is left out)."""
    return _parse(stderr).other_errors
