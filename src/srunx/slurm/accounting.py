"""Native SLURM ``sacct`` wrapper for the ``srunx sacct`` CLI.

This module is the complement to :mod:`srunx.slurm.partitions`: it
wraps the real SLURM ``sacct`` binary so ``srunx sacct`` can answer
"what happened on this cluster" queries. ``srunx history`` remains the
view into srunx's own SQLite (submissions this client made) — these
two are deliberately separate axes (cluster-wide accounting vs.
srunx's own record).

The parser and fetchers mirror the structure of
:mod:`srunx.slurm.partitions`: a transport-agnostic parser plus
subprocess / SSH fetchers that share the same row shape.
"""

from __future__ import annotations

import re
import subprocess
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from srunx.common.exceptions import SchedulerUnavailableError
from srunx.domain.job_ids import (
    het_job_id,
    is_array_range,
    normalize_job_id,
    try_parse_job_id,
)
from srunx.slurm.parsing import FULL_ARRAY_ENV, QUERY_ENV_PREFIXES, STEP_ID_RE
from srunx.slurm.protocols import JobSnapshot, parse_slurm_duration

if TYPE_CHECKING:
    from srunx.slurm.clients.ssh import SlurmSSHClient


# The column set is deliberately wider than the default ``sacct``
# output so the JSON emitter has every field a power user might want
# without a second call. ``AllocTRES`` is included so a downstream
# caller can extract GPU counts the same way ``_list_active_jobs``
# does from ``%b`` (gpu:N inside the TRES string).
_SACCT_COLUMNS: tuple[str, ...] = (
    "JobID",
    "JobName",
    "User",
    "Partition",
    "Account",
    "State",
    "ExitCode",
    "Elapsed",
    "Submit",
    "Start",
    "End",
    "AllocCPUS",
    "AllocTRES",
)
_SACCT_FORMAT = ",".join(_SACCT_COLUMNS)

# ``--parsable2`` = pipe-delimited, no trailing pipe. Combined with
# ``--noheader`` the parser sees one row per line with exactly
# ``len(_SACCT_COLUMNS)`` fields. Safer than whitespace splitting
# because JobName and AllocTRES can contain spaces or commas.
_SACCT_BASE_FLAGS: tuple[str, ...] = (
    "--parsable2",
    "--noheader",
    f"--format={_SACCT_FORMAT}",
)


@dataclass(frozen=True)
class SacctRow:
    """One line from ``sacct --parsable2``.

    ``job_id`` stays a string because SLURM uses ``.batch`` / ``.N``
    suffixes for job steps (e.g. ``"12345.batch"``) — stripping those
    would collapse distinct accounting rows. :attr:`is_step` is the
    convenience predicate the CLI uses to hide steps by default.
    """

    job_id: str
    job_name: str
    user: str | None
    partition: str | None
    account: str | None
    state: str
    exit_code: str
    elapsed: str | None
    submit: str | None
    start: str | None
    end: str | None
    alloc_cpus: int | None
    alloc_tres: str | None

    @property
    def is_step(self) -> bool:
        """True for sub-step rows (``12345.batch`` / ``12345.0`` / ...).

        Useful for the CLI's default "hide sub-steps" behaviour — real
        ``sacct`` shows them, but the median srunx user wants the
        parent job summary.
        """
        return "." in self.job_id

    def to_dict(self) -> dict[str, object]:
        return {
            "job_id": self.job_id,
            "job_name": self.job_name,
            "user": self.user,
            "partition": self.partition,
            "account": self.account,
            "state": self.state,
            "exit_code": self.exit_code,
            "elapsed": self.elapsed,
            "submit": self.submit,
            "start": self.start,
            "end": self.end,
            "alloc_cpus": self.alloc_cpus,
            "alloc_tres": self.alloc_tres,
            "is_step": self.is_step,
        }


def parse_sacct_rows(stdout: str) -> list[SacctRow]:
    """Parse the output of ``sacct --parsable2 --noheader --format=...``.

    Malformed lines (wrong field count) are skipped rather than
    raising — a single bad row shouldn't sink the whole listing, and
    ``sacct`` can emit partial data under slurmdbd hiccups.
    ``state`` is normalised to the first word so ``CANCELLED by 1000``
    becomes ``CANCELLED`` (the parent status).
    """
    rows: list[SacctRow] = []
    for raw in stdout.splitlines():
        line = raw.rstrip("\n")
        if not line.strip():
            continue
        parts = line.split("|")
        if len(parts) != len(_SACCT_COLUMNS):
            continue
        (
            job_id,
            job_name,
            user,
            partition,
            account,
            state,
            exit_code,
            elapsed,
            submit,
            start,
            end,
            alloc_cpus,
            alloc_tres,
        ) = (p.strip() for p in parts)
        cpus: int | None
        try:
            cpus = int(alloc_cpus) if alloc_cpus else None
        except ValueError:
            cpus = None
        # ``CANCELLED by 1000`` → keep just ``CANCELLED`` so the
        # downstream colour map / filter logic sees the canonical
        # state name. Full reason stays one split away if ever needed.
        state_norm = state.split()[0] if state else ""
        rows.append(
            SacctRow(
                job_id=job_id,
                job_name=job_name,
                user=user or None,
                partition=partition or None,
                account=account or None,
                state=state_norm,
                exit_code=exit_code,
                elapsed=elapsed or None,
                submit=submit or None,
                start=start or None,
                end=end or None,
                alloc_cpus=cpus,
                alloc_tres=alloc_tres or None,
            )
        )
    return rows


def build_sacct_filter_args(
    *,
    job_ids: Sequence[str] | None = None,
    user: str | None = None,
    all_users: bool = False,
    start_time: str | None = None,
    end_time: str | None = None,
    state: str | None = None,
    partition: str | None = None,
) -> list[str]:
    """Translate CLI filter options into ``sacct`` flag strings.

    Shared by the local and SSH fetchers so the two transports can't
    drift on which filters they forward. Omits validation that only
    SLURM itself can judge (e.g. state name spelling) — if the flag
    is bogus, ``sacct`` exits non-zero and the CLI surfaces the
    error as-is.
    """
    from srunx.slurm.clients._ssh_helpers import _validate_identifier

    args: list[str] = []
    # ``-a`` and ``-u`` are independent flags in native ``sacct`` — passing
    # both is valid and means "scan all users but filter to <user>" (``-a``
    # only overrides the implicit self-filter default). Emit both when the
    # caller provides both so srunx matches real sacct's semantics instead
    # of silently dropping the narrower filter.
    if all_users:
        args.append("--allusers")
    if user:
        _validate_identifier(user, "user")
        args += ["--user", user]
    if job_ids:
        # sacct accepts a comma-separated list on ``--jobs``. Each id is
        # validated (digits, optional ``_<task>`` / ``_[range]`` suffix) so
        # array task ids pass through intact and the argument stays
        # shell-safe on the SSH path.
        args += ["--jobs", ",".join(normalize_job_id(j) for j in job_ids)]
    if start_time:
        args += ["--starttime", start_time]
    if end_time:
        args += ["--endtime", end_time]
    if state:
        args += ["--state", state]
    if partition:
        _validate_identifier(partition, "partition")
        args += ["--partition", partition]
    return args


def fetch_sacct_rows_local(
    *,
    job_ids: Sequence[str] | None = None,
    user: str | None = None,
    all_users: bool = False,
    start_time: str | None = None,
    end_time: str | None = None,
    state: str | None = None,
    partition: str | None = None,
    timeout: float = 60.0,
) -> list[SacctRow]:
    """Run local ``sacct`` with the requested filters and parse the output.

    Raises the underlying :class:`subprocess.CalledProcessError` /
    :class:`FileNotFoundError` / :class:`subprocess.TimeoutExpired`
    so the CLI layer can render a transport-appropriate error
    message consistent with :mod:`srunx.slurm.partitions`.
    """
    cmd = ["sacct", *_SACCT_BASE_FLAGS]
    cmd += build_sacct_filter_args(
        job_ids=job_ids,
        user=user,
        all_users=all_users,
        start_time=start_time,
        end_time=end_time,
        state=state,
        partition=partition,
    )
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=True,
    )
    return parse_sacct_rows(result.stdout)


def fetch_sacct_rows_ssh(
    adapter: SlurmSSHClient,
    *,
    job_ids: Sequence[str] | None = None,
    user: str | None = None,
    all_users: bool = False,
    start_time: str | None = None,
    end_time: str | None = None,
    state: str | None = None,
    partition: str | None = None,
) -> list[SacctRow]:
    """Run ``sacct`` on the remote cluster via the SSH adapter.

    Uses the same ``_run_slurm_cmd`` path as
    :mod:`srunx.slurm.partitions` so login-shell env + SLURM PATH
    resolution + the adapter's I/O lock all apply uniformly.
    """
    from srunx.slurm.clients._ssh_helpers import _run_slurm_cmd

    parts: list[str] = ["sacct", *_SACCT_BASE_FLAGS]
    parts += build_sacct_filter_args(
        job_ids=job_ids,
        user=user,
        all_users=all_users,
        start_time=start_time,
        end_time=end_time,
        state=state,
        partition=partition,
    )
    # Shell-quote nothing because every element has already been
    # validated (_validate_identifier) or is a simple literal; the
    # identifiers can't contain whitespace or metacharacters.
    cmd = " ".join(_shell_quote(p) for p in parts)
    # A long date range can keep sacct silent for minutes (#282).
    stdout = _run_slurm_cmd(adapter, cmd, timeout=adapter.long_command_timeout)
    return parse_sacct_rows(stdout)


def _shell_quote(arg: str) -> str:
    """Minimal shell quoting for ``_run_slurm_cmd`` argv → string.

    ``_run_slurm_cmd`` takes a single command string (runs through
    ``bash -lc`` on the remote). Fields like ``--format=JobID,...``
    need no quoting but date strings like ``2026-04-01 00:00:00``
    do. Single-quote everything that contains whitespace or a
    shell meta-character — identifiers are already ASCII-safe by
    construction (validated upstream).
    """
    if arg and all(c.isalnum() or c in "-_=:/," for c in arg):
        return arg
    escaped = arg.replace("'", "'\\''")
    return f"'{escaped}'"


def filter_out_steps(rows: Iterable[SacctRow]) -> list[SacctRow]:
    """Return only the parent job rows (drop ``.batch`` / ``.N`` steps).

    Small helper used by the CLI default view; kept here so the
    tests can exercise it directly without spinning up the CLI.
    """
    return [row for row in rows if not row.is_step]


# --- Batched state query (``srunx history`` refresh, #257) -----------------
# The ``sacct`` half; :mod:`srunx.slurm.state_query` asks ``squeue`` first.

SlurmRunner = Callable[[Sequence[str]], tuple[str, str, int]]
"""Argv runner returning ``(stdout, stderr, exit code)``; see
:func:`srunx.transport.registry.slurm_runner_for`."""

STATE_QUERY_CHUNK = 500
_STATE_QUERY_FORMAT = "JobID,State,Start,End,Elapsed"


STATE_QUERY_TIMEOUT = 20
# POSIX sh (the local runner has no shell of its own, so no ``compgen``):
# unset every exported :data:`QUERY_ENV_PREFIXES` variable. Names are taken
# only from ``env`` lines that start with a prefix and a well-formed name, so
# a line of a multi-line value can at most name a variable that is not set
# (unsetting it does nothing), never an invalid name (an error that ends
# ``sh``), and a name holds no blank or glob character. No ``!``: a csh /
# tcsh login shell expands it as a history event even inside single quotes
# (#272). The ``sh`` is a new process, so a variable a login profile made
# read-only reaches it as a plain exported one and is unset as well; the
# ``|| exit 1`` is only a guard and does not trigger in practice.
_DROP_QUERY_ENV = (
    'for v in $(env | grep -E "^('
    + "|".join(QUERY_ENV_PREFIXES)
    + ')[A-Za-z0-9_]*=" | cut -d= -f1); do unset "$v" || exit 1; done; '
)
# Then run the command under coreutils ``timeout`` when the machine has it
# (the snapshot code does the same); without it the command runs unbounded
# here and only the caller's own deadline applies.
_BOUNDED = _DROP_QUERY_ENV + (
    "if command -v timeout >/dev/null 2>&1; "
    f'then exec timeout {STATE_QUERY_TIMEOUT} "$@"; else exec "$@"; fi'
)


def state_query_argv(command: str, args: Sequence[str]) -> list[str]:
    """Argv running SLURM *command* for a state query.

    Limited to :data:`STATE_QUERY_TIMEOUT` seconds (exit 124) where
    ``timeout`` exists. Inherited ``SQUEUE_*`` / ``SACCT_*`` variables
    (:data:`~srunx.common.slurm_env.QUERY_ENV_PREFIXES`) are removed first, so
    a login profile cannot filter the rows. ``SLURM_TIME_FORMAT=%s`` prints times as epoch
    seconds, so they do not depend on the cluster's time zone, and
    :data:`~srunx.common.slurm_env.FULL_ARRAY_ENV` prints array task
    expressions (``123_[5-9,...]``) in full; a cut expression no longer
    parses.
    """
    env = [f"{key}={value}" for key, value in FULL_ARRAY_ENV.items()]
    return [
        "sh",
        "-c",
        _BOUNDED,
        "sh",
        "env",
        "SLURM_TIME_FORMAT=%s",
        *env,
        command,
        *args,
    ]


def build_state_query_argv(job_ids: Sequence[str]) -> list[str]:
    """``sacct`` argv asking for the state of *job_ids* in one call.

    See :func:`state_query_argv` (``Start`` / ``End`` as epoch seconds).
    ``--allocations`` drops job steps; array tasks are allocations of their
    own and stay.
    """
    return state_query_argv(
        "sacct",
        [
            "--noheader",
            "--parsable2",
            "--allocations",
            "--jobs",
            ",".join(normalize_job_id(j) for j in job_ids),
            f"--format={_STATE_QUERY_FORMAT}",
        ],
    )


def _epoch(value: str) -> datetime | None:
    value = value.strip()
    if not value.isdigit() or int(value) == 0:
        return None
    return datetime.fromtimestamp(int(value), tz=UTC)


_LEADING_ID_RE = re.compile(r"^(\d+)")


def parse_state_rows(
    stdout: str, *, unreadable: set[str] | None = None
) -> list[tuple[str, JobSnapshot]]:
    """Parse :func:`build_state_query_argv` output into ``(job id, snapshot)``.

    Step rows are skipped. A heterogeneous job's component rows keep their
    ids (``123+0``; the resolver folds them into ``123``). A row that cannot
    be read (wrong field count, no state, an id the job id parser does not
    model such as a cut-off range ``123_[5-9,1``) is skipped too, and the
    leading numeric id it starts with is added to *unreadable* so the caller
    can fail closed for that job.
    """
    rows: list[tuple[str, JobSnapshot]] = []
    for line in stdout.splitlines():
        if not line.strip():
            continue
        parts = [p.strip() for p in line.split("|")]
        if STEP_ID_RE.match(parts[0]):
            continue
        job_id = try_parse_job_id(parts[0])
        if job_id is None and het_job_id(parts[0]) is not None:
            job_id = parts[0]
        if (
            len(parts) != len(_STATE_QUERY_FORMAT.split(","))
            or job_id is None
            or not parts[1]
        ):
            lead = _LEADING_ID_RE.match(parts[0])
            if unreadable is not None and lead is not None:
                unreadable.add(lead.group(1))
            continue
        _, state, start, end, elapsed = parts
        rows.append(
            (
                job_id,
                JobSnapshot(
                    # ``CANCELLED by 1000`` -> ``CANCELLED``.
                    status=state.split()[0],
                    started_at=_epoch(start),
                    completed_at=_epoch(end),
                    duration_secs=parse_slurm_duration(elapsed),
                    is_array_range=is_array_range(job_id),
                ),
            )
        )
    return rows


def fetch_state_rows(
    run: SlurmRunner, job_ids: Sequence[str], *, unreadable: set[str]
) -> list[tuple[str, JobSnapshot]]:
    """Ask ``sacct`` for *job_ids*: one command per 500 ids.

    Returns the parsed allocation rows (task and range rows of an array
    included; folding them into a parent is the resolver's job, see
    :func:`srunx.slurm.state_query.query_job_states`). A row that cannot be
    read adds its job id to *unreadable*.

    Raises:
        SchedulerUnavailableError: ``sacct`` exited non-zero (not installed,
            no slurmdbd, permission denied, timed out). Nothing is guessed
            then.
    """
    ids = [normalize_job_id(j) for j in job_ids]
    rows: list[tuple[str, JobSnapshot]] = []
    for start in range(0, len(ids), STATE_QUERY_CHUNK):
        chunk = ids[start : start + STATE_QUERY_CHUNK]
        stdout, stderr, rc = run(build_state_query_argv(chunk))
        if rc != 0:
            raise SchedulerUnavailableError(
                "SLURM accounting (sacct) is unavailable",
                detail=(stderr or "").strip() or f"sacct exit {rc}",
            )
        rows.extend(parse_state_rows(stdout, unreadable=unreadable))
    return rows
