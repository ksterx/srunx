"""Job listing / detail queries (squeue + sacct) for the SSH SLURM client.

Free functions that take the :class:`SlurmSSHClient` as the first
argument. The client's bound methods (``list_jobs``, ``queue_by_ids``,
``get_job``, ``_list_active_jobs``) are 1-line forwards into here.

SLURM CLI output parsing dominates these functions; isolating them
makes the parsing rules independently reviewable and testable.
"""

from __future__ import annotations

import re
import shlex
from typing import TYPE_CHECKING, Any

from srunx.common.exceptions import (
    SchedulerCommandDeniedError,
    TransportConnectionError,
    TransportError,
)
from srunx.common.logging import get_logger
from srunx.domain.job_ids import (
    array_task,
    is_array_range,
    normalize_job_id,
    try_parse_job_id,
)
from srunx.slurm.clients._ssh_helpers import (
    _execute_slurm_cmd,
    _run_slurm_cmd,
    _validate_identifier,
)
from srunx.slurm.parsing import (
    FULL_ARRAY_ENV,
    GPU_TRES_RE,
    QUERY_ENV_PREFIXES,
    SACCT_STATUS_FORMAT,
    SQUEUE_STATUS_FORMAT,
    ids_without_rows,
    parse_sacct_status_rows,
    parse_slurm_datetime,
    parse_squeue_status_rows,
)
from srunx.slurm.protocols import JobSnapshot, QueueAnswer
from srunx.slurm.states import SLURM_TERMINAL_JOB_STATES

if TYPE_CHECKING:
    from srunx.slurm.clients.ssh import SlurmSSHClient

logger = get_logger(__name__)


def list_active_jobs(
    client: SlurmSSHClient, user: str | None = None, me: bool = False
) -> tuple[list[dict[str, Any]], set[str]]:
    """Return active (PENDING / RUNNING / ...) jobs from ``squeue`` only.

    Split out from :func:`list_jobs` so :meth:`SlurmSSHClient.queue` (the
    CLI ``srunx squeue`` path) can call this without triggering the
    ``sacct -S now-6hours`` merge that would otherwise inject
    terminal-state rows from the past 6 hours — that asymmetry
    with the local ``Slurm.queue()`` broke user expectations
    (native ``squeue`` never shows finished jobs).

    ``user=None`` shows all users' jobs (matches native ``squeue``
    and local :meth:`~srunx.slurm.local.Slurm.queue`). Pass a
    username to filter.

    Format fields (all surfaced by :meth:`SlurmSSHClient.queue`):
    ``%i`` job_id | ``%P`` partition | ``%j`` name | ``%u`` user |
    ``%T`` state (long) | ``%M`` elapsed | ``%l`` time_limit |
    ``%D`` nodes | ``%C`` total CPUs | ``%R`` nodelist-or-reason |
    ``%n`` requested nodelist and ``%b`` TRES_PER_NODE (for GPU extraction).

    Returns ``(entries, seen_ids)`` so the merging caller can
    dedup sacct rows against active IDs without re-scanning.
    """
    # ``|`` delimiter: nodelist reasons can contain whitespace and
    # parens (e.g. "(Resources, Priority)"), so splitting on
    # whitespace with maxsplit is fragile. Pipe is the safe
    # separator — SLURM fields never contain it.
    fmt = "%i|%P|%j|%u|%T|%M|%l|%D|%C|%R|%n|%b"
    cmd = f'squeue --format "{fmt}" --noheader'
    if user:
        _validate_identifier(user, "user")
        cmd += f" --user {user}"
    elif me:
        cmd += " --me"

    output = _run_slurm_cmd(client, cmd)
    jobs: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for line in output.strip().splitlines():
        parts = line.split("|")
        # Strict equality check — SLURM allows ``|`` inside user-chosen
        # fields like job name (``#SBATCH --job-name=foo|bar``). Such
        # rows split into 12+ fields; ``< 11`` would pass and the
        # subsequent indexing would silently misalign every column
        # downstream of the embedded pipe. Better to drop the row
        # than render corrupted data in an admin's queue listing.
        if len(parts) != 12:
            continue

        # Ids srunx does not model (e.g. heterogeneous ``123+0``) are
        # skipped, never raised.
        job_id = try_parse_job_id(parts[0].strip())
        if job_id is None:
            continue

        partition = parts[1].strip()
        name = parts[2].strip()
        owner = parts[3].strip() or None
        state = parts[4].strip()
        elapsed = parts[5].strip()
        time_limit = parts[6].strip()
        nodes_str = parts[7].strip()
        cpus_str = parts[8].strip()
        nodelist = parts[9].strip()
        requested_nodelist = parts[10].strip() or None
        if requested_nodelist in {"(null)", "None assigned"}:
            requested_nodelist = None
        tres = parts[11].strip()

        num_nodes = int(nodes_str) if nodes_str.isdigit() else 1
        try:
            cpus_total = int(cpus_str) if cpus_str else 0
        except ValueError:
            cpus_total = 0
        gpus_per_node = 0
        gpu_match = GPU_TRES_RE.search(tres)
        if gpu_match:
            gpus_per_node = int(gpu_match.group(1))

        seen_ids.add(job_id)
        jobs.append(
            {
                "name": name,
                "job_id": job_id,
                "is_array_range": is_array_range(job_id),
                "status": state,
                "depends_on": [],
                "command": [],
                "resources": {
                    "nodes": num_nodes,
                    "gpus_per_node": gpus_per_node,
                    "partition": partition,
                    "time_limit": time_limit,
                },
                "partition": partition,
                "user": owner,
                "nodes": num_nodes,
                "cpus": cpus_total,
                "gpus": gpus_per_node * num_nodes,
                "nodelist": nodelist,
                "requested_nodelist": requested_nodelist,
                "elapsed_time": elapsed,
                "time_limit": time_limit,
            }
        )

    return jobs, seen_ids


def list_jobs(client: SlurmSSHClient, user: str | None = None) -> list[dict[str, Any]]:
    """List SLURM jobs via squeue + recent completed/failed jobs via sacct.

    Used by the Web UI and MCP ``list_jobs`` tool. The CLI
    ``srunx squeue`` path goes through :meth:`SlurmSSHClient.queue`
    instead, which uses :func:`list_active_jobs` directly so it matches
    native ``squeue`` semantics (active jobs only).
    """
    jobs, seen_ids = list_active_jobs(client, user)

    # --- Recently finished jobs from sacct (last 6 hours) ---
    # NOTE: --state filter is omitted because some SLURM versions
    # return empty output when --state is combined with --parsable2.
    # We filter by status in Python instead.
    try:
        sacct_cmd = (
            "sacct -S now-6hours "
            "--format=JobID,JobName,State,Partition,NNodes,Elapsed,TimelimitRaw,AllocTRES,User "
            "--noheader --parsable2"
        )
        if user:
            sacct_cmd += f" --user {user}"

        sacct_output = _run_slurm_cmd(client, sacct_cmd)

        for line in sacct_output.strip().splitlines():
            parts = line.split("|")
            if len(parts) < 6:
                continue
            # Skip sub-steps (e.g., "12345.batch", "12345.extern")
            if "." in parts[0]:
                continue

            job_id = try_parse_job_id(parts[0].strip())
            if job_id is None:
                continue

            if job_id in seen_ids:
                continue

            # sacct may return e.g. "CANCELLED by 1000" — take first word only.
            # Skip non-terminal states (already covered by squeue).
            raw_state = parts[2].strip()
            status = raw_state.split()[0] if raw_state else "UNKNOWN"
            if status not in SLURM_TERMINAL_JOB_STATES:
                continue

            gpus = 0
            if len(parts) >= 8:
                gpu_match = GPU_TRES_RE.search(parts[7])
                if gpu_match:
                    gpus = int(gpu_match.group(1))

            num_nodes = int(parts[4]) if parts[4].strip().isdigit() else 1

            owner = parts[8].strip() if len(parts) > 8 else ""
            seen_ids.add(job_id)
            jobs.append(
                {
                    "name": parts[1].strip(),
                    "job_id": job_id,
                    "is_array_range": is_array_range(job_id),
                    "status": status,
                    "depends_on": [],
                    "command": [],
                    "resources": {
                        "nodes": num_nodes,
                        "gpus_per_node": gpus,
                        "partition": parts[3].strip(),
                        "time_limit": parts[6].strip() if len(parts) > 6 else None,
                    },
                    "partition": parts[3].strip(),
                    "user": owner or None,
                    "nodes": num_nodes,
                    "gpus": gpus * num_nodes,
                    "elapsed_time": parts[5].strip(),
                }
            )
    except Exception:  # noqa: BLE001
        logger.warning(
            "sacct query failed; returning squeue results only", exc_info=True
        )

    return jobs


def queue_by_ids(
    client: SlurmSSHClient, job_ids: list[str], *, strict: bool = False
) -> dict[str, JobSnapshot]:
    """Return a mapping of ``job_id`` -> :class:`JobSnapshot` for the given ids.

    Implements :class:`Client`: the ``states`` of :func:`query_states`.

    With ``strict=True``, a ``squeue`` that failed (other than "Invalid job
    id") together with an unavailable ``sacct`` raises
    :class:`~srunx.common.exceptions.SchedulerUnavailableError` instead of
    answering "no rows".
    """
    from srunx.common.exceptions import SchedulerUnavailableError
    from srunx.slurm.parsing import is_invalid_job_id_error

    answer = query_states(client, job_ids)
    error = answer.squeue_error
    # Neither source could be asked (and scontrol found nothing either).
    if (
        strict
        and error is not None
        and not is_invalid_job_id_error(str(error))
        and answer.accounting_error is not None
        and not answer.states
    ):
        raise SchedulerUnavailableError(
            "the scheduler could not be queried",
            detail=f"{error}; {answer.accounting_error}",
        )
    return answer.states


def query_states(
    client: SlurmSSHClient, job_ids: list[str], *, own_cluster: bool = False
) -> QueueAnswer:
    """The states of *job_ids*, and which command answered (#299).

    Active jobs are queried via ``squeue --jobs=...``; jobs no longer in the
    queue fall back to ``sacct``, and finally to ``scontrol show job`` for
    pyxis clusters where slurmdbd is unreachable but the in-memory job
    record is still fresh (within ``MinJobAge``). Jobs found in none of the
    three sources are omitted.

    Keys are exactly the requested ids. A task id (``123_4``) is answered
    only by its own row: a range row (``123_[1-5]``) never stands in for it.
    An array's parent id is answered by aggregating its task / range rows
    (see :mod:`srunx.slurm.array_state`). ``squeue`` and ``sacct`` run with
    ``SLURM_BITSTR_LEN=0`` so range rows are printed in full; a row of the
    array that still cannot be read makes the parent ``UNKNOWN``. So does an
    ``scontrol`` answer that is not one job's own record (several records,
    or an array's): its first ``JobState=`` is one task's.

    ``squeue`` lists every unfinished job, so when it answered, a job it
    did not list has ended. If ``sacct`` still calls such a job
    unfinished, accounting has not recorded the end yet, and the job is
    answered ``UNKNOWN`` (#297). Both commands' output is read after a
    marker line printed right before them, so login output cannot hide a
    row; a missing marker counts as no answer (``squeue`` failed, or
    accounting unavailable). ``squeue``'s stderr is sent to its stdout
    (``2>&1``), so its ``Invalid job id`` and refusals are read where a
    login file discarded, merged or closed stderr; its rows parser skips
    those lines.

    ``own_cluster=True`` is the workflow monitors' query: ``squeue
    --local`` (asked once more without the option, and from then on, where
    squeue rejects it: Slurm before 17.11), whose exit status and the
    shell's ``SLURM_CLUSTERS`` are printed on a line after it. Without that
    line squeue did not answer; ``SLURM_CLUSTERS`` naming several clusters
    is an :class:`~srunx.common.exceptions.AmbiguousQueryClustersError` in
    ``squeue_error``. The monitors read nothing else without squeue's
    answer, so then nothing else is asked: a ``sacct`` that timed out used
    to hide squeue's refusal. Otherwise (the poller) ``sacct`` and
    ``scontrol`` are still asked after a refusal, and a transport error of
    theirs then becomes ``accounting_error`` instead of hiding the refusal.
    """
    from srunx.slurm.array_state import resolve_queue_by_ids
    from srunx.slurm.parsing import (
        is_invalid_job_id_error,
        scontrol_array_ended,
        scontrol_job_snapshot,
    )

    if not job_ids:
        return QueueAnswer(
            states={},
            squeue_answered=True,
            squeue_error=None,
            from_accounting=frozenset(),
        )

    ids = [normalize_job_id(j) for j in job_ids]
    unreadable: set[str] = set()

    # --- squeue: active jobs ---
    squeue_error: Exception | None = None
    squeue_answered = True
    try:
        if own_cluster:
            squeue_out = _own_cluster_squeue(client, ids)
        else:
            squeue_out = _run_slurm_cmd(
                client,
                f"squeue --jobs {shlex.quote(','.join(ids))} "
                f'--format "{SQUEUE_STATUS_FORMAT}" --noheader 2>&1',
                env=FULL_ARRAY_ENV,
                unset_env_prefixes=QUERY_ENV_PREFIXES,
                after_marker=True,
            )
    except TransportConnectionError:
        # Not an answer: the session could not be opened. "Not found" here
        # would tell the caller the job is gone (#282).
        raise
    except RuntimeError as exc:
        # squeue may fail if NO job IDs are currently in the queue;
        # this is normal when all queried jobs have already completed.
        # Its output was read after its marker line, so a login file's
        # ``Invalid job id`` does not count.
        squeue_out = ""
        not_queued = (
            isinstance(exc, _NotInQueueError)
            if own_cluster
            else is_invalid_job_id_error(str(exc))
        )
        # Asked for several ids, squeue omits unknown ones and exits 0, so
        # ``Invalid job id`` then does not say which jobs left the queue.
        squeue_answered = not_queued and len(ids) == 1
        if not squeue_answered:
            squeue_error = exc
            if own_cluster:
                return QueueAnswer(
                    states={},
                    squeue_answered=False,
                    squeue_error=exc,
                    from_accounting=frozenset(),
                )

    squeue_rows = parse_squeue_status_rows(squeue_out, unreadable=unreadable)

    accounting_down: list[str] = []
    asked_accounting: set[str] = set()
    accounting_rows: list[tuple[str, JobSnapshot]] = []

    def fetch_accounting(missing: list[str]) -> list[tuple[str, JobSnapshot]] | None:
        # sacct: terminal jobs. ``None`` means accounting is unavailable.
        asked_accounting.update(missing)
        try:
            sacct_out = _run_slurm_cmd(
                client,
                f"sacct --jobs {shlex.quote(','.join(missing))} "
                f"--format={SACCT_STATUS_FORMAT} "
                f"--noheader --parsable2",
                env=FULL_ARRAY_ENV,
                unset_env_prefixes=QUERY_ENV_PREFIXES,
                after_marker=True,
            )
        except TransportError as exc:
            # The monitor's query got here only with squeue's answer, and
            # its judgement must run: a sacct timing out on every poll then
            # counts as no accounting (bounded by the monitor), not as a
            # missed poll forever. The poller misses the cycle.
            if not own_cluster:
                raise
            accounting_down.append(f"sacct: {exc}")
            return None
        except RuntimeError as exc:
            accounting_down.append(str(exc))
            return None
        rows = parse_sacct_status_rows(sacct_out, unreadable=unreadable)
        accounting_rows.extend(rows)
        return rows

    # --- scontrol fallback: pyxis clusters where sacct is unreachable ---
    # slurmdbd outages leave sacct returning empty for just-finished
    # jobs. scontrol keeps the record in memory for ~5 minutes
    # (MinJobAge) without needing the accounting DB, so we probe it
    # per-missing-id. Per-id cost is acceptable because the poller
    # runs every 15s and the missing set is only the final-transition
    # tail, not the full active set.
    probed: set[str] = set()
    # Arrays whose records have all ended: answered UNKNOWN, still unseen.
    ended_arrays: set[str] = set()

    def probe(jid: str) -> JobSnapshot | None:
        try:
            scontrol_out = _run_slurm_cmd(
                client, f"scontrol show job {shlex.quote(jid)} 2>/dev/null"
            )
        except TransportError:
            if not own_cluster:
                raise
            return None  # as sacct's above: no record this poll
        except RuntimeError:
            return None
        snapshot = scontrol_job_snapshot(jid, scontrol_out)
        if snapshot is not None:
            probed.add(jid)
            if scontrol_array_ended(jid, scontrol_out):
                ended_arrays.add(jid)
        return snapshot

    try:
        scheduler_key = client.scheduler_key
    except AttributeError:
        scheduler_key = None
    recorded: set[str] = set()
    if scheduler_key is not None:
        from srunx.observability.storage.cli_helpers import recorded_array_ids

        recorded = recorded_array_ids(
            [j for j in ids if array_task(j) is None], scheduler_key=scheduler_key
        )

    behind: set[str] | None = set() if squeue_answered else None
    try:
        result = resolve_queue_by_ids(
            ids,
            squeue_rows,
            fetch_accounting=fetch_accounting,
            probe=probe,
            recorded_arrays=recorded,
            unreadable=unreadable,
            behind=behind,
        )
    except TransportError as exc:
        if not isinstance(squeue_error, SchedulerCommandDeniedError):
            raise
        # The refusal is the answer the poller acts on (once per cluster);
        # a sacct / scontrol that timed out must not hide it.
        return QueueAnswer(
            states={},
            squeue_answered=False,
            squeue_error=squeue_error,
            from_accounting=frozenset(),
            accounting_error=str(exc),
        )
    return QueueAnswer(
        states=result,
        squeue_answered=squeue_answered,
        squeue_error=squeue_error,
        from_accounting=frozenset(
            j for j in asked_accounting if j in result and j not in probed
        ),
        behind=frozenset(behind or ()),
        accounting_error=accounting_down[0] if accounting_down else None,
        unseen=ids_without_rows(
            ids,
            [rid for rid, _ in (*squeue_rows, *accounting_rows)],
            records=probed - ended_arrays,
            unreadable=unreadable,
        ),
    )


class _NotInQueueError(RuntimeError):
    """The monitors' squeue exited non-zero with ``Invalid job id`` in its
    own output: for one id, "not in the queue"."""


def _own_cluster_squeue(client: SlurmSSHClient, ids: list[str]) -> str:
    """Rows of the monitors' ``squeue --local`` (see :func:`query_states`).

    Only squeue's own output is read: both streams after their marker line,
    and squeue's stderr is sent to its stdout (``2>&1``) so a login file
    that discarded, merged or closed stderr cannot hide ``Invalid job id``.

    Raises:
        AmbiguousQueryClustersError: ``SLURM_CLUSTERS`` names several
            clusters in the shell squeue ran in.
        SchedulerCommandDeniedError: the cluster refuses squeue to this user
            (not executable: the shell's exit 126, or a ``squeue:
            Permission denied`` line).
        _NotInQueueError: squeue's exit status is not 0 and its output says
            ``Invalid job id``.
        RuntimeError: squeue did not answer: it failed otherwise or the line
            after it is missing.
    """
    from srunx.common.exceptions import AmbiguousQueryClustersError, denied_reason
    from srunx.slurm.parsing import (
        SQUEUE_TRAILER,
        is_invalid_job_id_error,
        names_several_clusters,
        split_squeue_trailer,
        squeue_rejected_local,
    )

    local = not client._squeue_without_local  # noqa: SLF001
    while True:
        stdout, stderr, _exit = _execute_slurm_cmd(
            client,
            f"squeue {'--local ' if local else ''}"
            f"--jobs {shlex.quote(','.join(ids))} "
            f'--format "{SQUEUE_STATUS_FORMAT}" --noheader 2>&1{SQUEUE_TRAILER}',
            env=FULL_ARRAY_ENV,
            unset_env_prefixes=QUERY_ENV_PREFIXES,
            after_marker=True,
        )
        answer = split_squeue_trailer(stdout)
        if answer is None:
            raise RuntimeError("Remote squeue did not finish (no exit status line)")
        rows, exit_code, clusters = answer
        if names_several_clusters(clusters):
            raise AmbiguousQueryClustersError(clusters)
        if exit_code == 0:
            return rows
        output = "\n".join(part for part in (rows.strip(), stderr.strip()) if part)
        if local and squeue_rejected_local(output):
            logger.warning(
                "squeue on {} does not accept --local (Slurm before 17.11); "
                "asking it without the option",
                client._profile_name,  # noqa: SLF001
            )
            client._squeue_without_local = True  # noqa: SLF001
            local = False
            continue
        reason = denied_reason("squeue", output, exit_code)
        if reason is not None:
            raise SchedulerCommandDeniedError(
                "squeue",
                cluster=client._profile_name,  # noqa: SLF001
                detail=reason,
            )
        message = f"Remote command failed ({exit_code}): {output}"
        if is_invalid_job_id_error(output):
            raise _NotInQueueError(message)
        raise RuntimeError(message)


_STATE_RE = re.compile(r"^[A-Z_]+$")


def _get_job_from_squeue(client: SlurmSSHClient, job_id: str) -> dict[str, Any] | None:
    """Active-job detail from ``squeue``; ``None`` when it has no valid row."""
    fmt = "%i|%T|%S|%M|%N|%r|%P|%D|%b|%j"
    try:
        out = _run_slurm_cmd(
            client,
            f'squeue --jobs {shlex.quote(job_id)} --format "{fmt}" --noheader',
        )
    except TransportConnectionError:
        raise
    except RuntimeError:
        return None
    for line in out.strip().splitlines():
        parts = line.split("|")
        # Name is last and may itself contain ``|``.
        if len(parts) < 10 or parts[0].strip() != job_id:
            continue
        state = parts[1].strip()
        if not _STATE_RE.match(state):
            continue
        gpu_match = GPU_TRES_RE.search(parts[8])
        gpus_per_node = int(gpu_match.group(1)) if gpu_match else 0
        nodes = int(parts[7]) if parts[7].strip().isdigit() else 1
        partition = parts[6].strip()
        return {
            "name": "|".join(parts[9:]).strip(),
            "job_id": job_id,
            "status": state,
            "depends_on": [],
            "command": [],
            "resources": {
                "nodes": nodes,
                "gpus_per_node": gpus_per_node,
                "partition": partition,
            },
            "partition": partition,
            "nodes": nodes,
            "gpus": gpus_per_node * nodes,
            "nodelist": parts[4].strip() or None,
            "elapsed_time": parts[3].strip() or None,
            "reason": parts[5].strip() or None,
            "exit_code": None,
            "started_at": parse_slurm_datetime(parts[2]),
            "completed_at": None,
        }
    return None


def get_job(client: SlurmSSHClient, job_id: str) -> dict[str, Any]:
    """Get detailed job info: ``squeue`` for active jobs, else ``sacct``.

    Returns the real job name, state, reason, exit code, start / end times
    and elapsed time. Raises :class:`ValueError` when neither knows the job.
    """
    job_id = normalize_job_id(job_id)
    active = _get_job_from_squeue(client, job_id)
    if active is not None:
        return active

    cmd = (
        f"sacct -j {shlex.quote(job_id)} "
        "--format=JobID,JobName,State,Partition,NNodes,NCPUS,Elapsed,TimelimitRaw,"
        "AllocTRES,ExitCode,Start,End "
        "--noheader --parsable2"
    )
    output = _run_slurm_cmd(client, cmd)

    for line in output.strip().splitlines():
        parts = line.split("|")
        if len(parts) < 5:
            continue
        # Skip sub-steps (e.g., "12345.batch")
        if "." in parts[0]:
            continue

        gpus = 0
        if len(parts) >= 9:
            tres = parts[8]
            gpu_match = GPU_TRES_RE.search(tres)
            if gpu_match:
                gpus = int(gpu_match.group(1))

        state_words = parts[2].split()
        return {
            "name": parts[1].strip(),
            "job_id": job_id,
            "status": state_words[0] if state_words else parts[2].strip(),
            "depends_on": [],
            "command": [],
            "resources": {
                "nodes": int(parts[4]) if parts[4].strip().isdigit() else 1,
                "gpus_per_node": gpus,
                "partition": parts[3].strip(),
            },
            "partition": parts[3].strip(),
            "nodes": int(parts[4]) if parts[4].strip().isdigit() else None,
            "gpus": gpus,
            "elapsed_time": parts[6].strip() if len(parts) > 6 else None,
            "reason": " ".join(state_words[1:]) or None,
            "exit_code": (parts[9].strip() or None) if len(parts) > 9 else None,
            "started_at": parse_slurm_datetime(parts[10]) if len(parts) > 10 else None,
            "completed_at": (
                parse_slurm_datetime(parts[11]) if len(parts) > 11 else None
            ),
        }

    raise ValueError(f"No job information found for job {job_id}")
