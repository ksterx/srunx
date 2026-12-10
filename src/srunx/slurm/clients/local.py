"""LocalClient: in-process sbatch/squeue/scancel implementation."""

from __future__ import annotations

import contextlib
import os
import re
import shutil
import subprocess
import tempfile
import time
from collections.abc import Sequence
from importlib.resources import files
from pathlib import Path
from typing import TYPE_CHECKING, Any

from srunx.common.exceptions import (
    SbatchIndeterminateError,
    SchedulerCommandDeniedError,
    denied_reason,
)
from srunx.common.logging import get_logger
from srunx.common.sbatch_answer import judge_sbatch_answer
from srunx.common.slurm_env import QUERY_ENV_PREFIXES, without_env_prefixes
from srunx.domain import (
    BaseJob,
    Job,
    JobStatus,
    JobType,
    RunnableJobType,
    ShellJob,
)
from srunx.domain.job_ids import (
    array_task,
    normalize_job_id,
    try_parse_job_id,
)
from srunx.runtime.lifecycle import JobLifecycleSink, NoOpSink
from srunx.runtime.rendering import render_job_script, render_shell_job_script
from srunx.slurm.logs import (
    LocationCache,
    default_search_dirs,
    job_log_details,
    read_job_logs,
)
from srunx.slurm.monitor import EndWatch, end_status, poll_until_terminal
from srunx.slurm.parsing import GPU_TRES_RE
from srunx.slurm.protocols import QueueAnswer
from srunx.slurm.scancel import (
    ScancelResult,
    classify_scancel,
    raise_unless_cancelled,
    scancel_argv,
    scancel_env,
    validate_scancel_job_id,
)
from srunx.utils import get_job_status, job_status_msg

if TYPE_CHECKING:
    from srunx.runtime.rendering import SubmissionRenderContext
    from srunx.runtime.workflow.control import RunControl
    from srunx.slurm.protocols import JobSnapshot, LogChunk

logger = get_logger(__name__)

_LOCAL_COMMAND_TIMEOUT = 60.0

# ``sbatch --parsable``'s answer once slurmctld has accepted the job, as a
# whole stdout line (``;<cluster>`` when it went to another cluster of a
# federation).
_PARSABLE_LINE_RE = re.compile(r"(\d+)(?:;\S+)?")


def run_local_argv(
    argv: Sequence[str], *, unset_env_prefixes: Sequence[str] = ()
) -> tuple[str, str, int]:
    """Run *argv* on this machine without a shell; ``(stdout, stderr, exit code)``.

    The argv runner of the local transport (see
    :func:`srunx.transport.registry.slurm_runner_for` and
    :mod:`srunx.slurm.logs`): a path inside it is never interpreted. A
    command that cannot be started is exit code 127, one still running after
    60 s is killed and exit code 124; neither raises. Variables named
    ``<prefix>...`` for one of ``unset_env_prefixes`` are left out of the
    command's environment (this process keeps them).
    """
    env = (
        without_env_prefixes(os.environ, unset_env_prefixes)
        if unset_env_prefixes
        else None
    )
    # Popen rather than subprocess.run so the child is killed on timeout.
    try:
        proc = subprocess.Popen(
            list(argv),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            env=env,
        )
    except OSError as exc:
        return "", str(exc), 127
    try:
        out, err = proc.communicate(timeout=_LOCAL_COMMAND_TIMEOUT)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.communicate()
        return "", f"{argv[0]} timed out", 124
    return out, err, proc.returncode


def _run_log_argv(argv: Sequence[str]) -> tuple[str, str, int]:
    """:func:`run_local_argv` for the log lookup: its scontrol / squeue /
    sacct calls ignore inherited ``SQUEUE_*`` / ``SACCT_*`` filters (#296)."""
    return run_local_argv(argv, unset_env_prefixes=QUERY_ENV_PREFIXES)


def _sbatch_invocation(
    script_path: str,
    env_vars: dict[str, str],
    extra_sbatch_args: Sequence[str] | None = None,
    script_args: Sequence[str] = (),
) -> tuple[list[str], dict[str, str] | None]:
    """Build the local ``sbatch`` argv + subprocess environment.

    Job-level env vars are realized by composing the submitter process
    environment and forcing ``--export=ALL`` so SLURM propagates them — this
    SLURM-specific realization is confined to this adapter (DIP).

    When no env vars are requested we deliberately leave the export policy
    untouched: no ``--export`` flag (so a script's own ``#SBATCH
    --export=NONE`` / site default still wins) and ``env=None`` so the child
    inherits the parent environment unchanged.

    When env vars ARE present we resolve the ``sbatch`` binary against the
    *launcher's* PATH up front, so a job-level ``PATH`` override (which we
    still propagate to the job via ``--export=ALL``) can't hide the ``sbatch``
    executable from the launcher itself.

    ``extra_sbatch_args`` (CLI-forwarded flags, e.g. ``-t`` / ``--array``)
    are inserted after srunx's own automatic flags and before the script
    path, matching real ``sbatch``'s "later wins" precedence. ``subprocess.run``
    takes a list, not a shell string, so no quoting is needed here.
    """
    extra = list(extra_sbatch_args or ())
    if (
        extra
        and any(a == "--export" or a.startswith("--export=") for a in extra)
        and env_vars
    ):
        logger.warning(
            "--export passed through overrides srunx's --export=ALL; "
            "job env vars ({}) may not reach the job",
            list(env_vars),
        )
    if not env_vars:
        return ["sbatch", "--parsable", *extra, script_path, *script_args], None
    sbatch_bin = shutil.which("sbatch") or "sbatch"
    return (
        [sbatch_bin, "--parsable", "--export=ALL", *extra, script_path, *script_args],
        {**os.environ, **env_vars},
    )


def _parsable_job_ids(stdout: str) -> list[str]:
    """The distinct job ids on whole ``<id>`` / ``<id>;<cluster>`` lines of
    *stdout*, in order."""
    ids: list[str] = []
    for line in stdout.split("\n"):
        match = _PARSABLE_LINE_RE.fullmatch(line.rstrip())
        if match and match.group(1) not in ids:
            ids.append(match.group(1))
    return ids


def _run_sbatch(argv: list[str], env: dict[str, str] | None, label: str) -> str:
    """Run a local ``sbatch --parsable`` and return the job id.

    sbatch's answer is judged by the rule every route shares
    (:func:`~srunx.common.sbatch_answer.judge_sbatch_answer`). There is no
    timeout: sbatch retries a busy controller on its own, and a timeout here
    could only end in "a job may exist".

    Raises:
        OSError: sbatch could not be started; nothing was submitted.
        subprocess.CalledProcessError: sbatch refused the job; nothing was
            submitted.
        SbatchIndeterminateError: sbatch ran and a job may exist (a signal,
            exit 0 without an id, a communication failure after sending).
    """
    logger.debug("Executing command: {}", " ".join(argv))
    # errors="replace": undecodable output must not hide a submitted job.
    result = subprocess.run(
        argv, capture_output=True, text=True, errors="replace", env=env
    )
    stdout, stderr, returncode = result.stdout, result.stderr, result.returncode
    detail = f"stdout: {stdout}, stderr: {stderr}, exit_code: {returncode}"
    ids = _parsable_job_ids(stdout)
    if len(ids) > 1:
        # Something besides sbatch (a site wrapper) printed a number too, so
        # no line can be trusted to be the job.
        raise SbatchIndeterminateError(
            f"sbatch printed more than one job id ({', '.join(ids)}); a job may "
            f"exist. {detail}"
        )
    # SbatchIndeterminateError propagates unlogged, as on the SSH paths: its
    # message already carries sbatch's answer.
    job_id = judge_sbatch_answer(
        ids[0] if ids else None,
        returncode,
        detail,
        stdout=stdout,
        stderr=stderr,
        logger=logger,
    )
    if job_id is None:
        logger.error("Failed to submit job '{}'", label)
        logger.error("Command: {}", " ".join(argv))
        logger.error("Return code: {}", returncode)
        logger.error("Stdout: {}", stdout)
        logger.error("Stderr: {}", stderr)
        raise subprocess.CalledProcessError(
            returncode, argv, output=stdout, stderr=stderr
        )
    return normalize_job_id(job_id)


class LocalClient:
    """Client for interacting with the local SLURM workload manager."""

    # Set once squeue rejected ``--local`` (Slurm before 17.11): the
    # monitor's query then asks it without the option.
    _squeue_without_local: bool = False

    def __init__(
        self,
        default_template: str | None = None,
        sink: JobLifecycleSink | None = None,
    ):
        """Initialize the local SLURM client.

        Args:
            default_template: Path to default job template.
            sink: Receives submit / terminal lifecycle events. ``None``
                means no observability side effects are performed — DB
                recording and callback dispatch live behind concrete
                sinks in :mod:`srunx.observability`. The backward-compat
                :class:`~srunx.slurm.local.Slurm` shim wires the default
                ``CallbackSink`` + ``DBRecorderSink`` chain from its
                own ``callbacks=`` parameter.
        """
        self.default_template = default_template or self._get_default_template()
        self._sink: JobLifecycleSink = sink if sink is not None else NoOpSink()
        # Log locations found for follow polls (see tail_log_incremental).
        self._log_locations = LocationCache()

    def submit(
        self,
        job: RunnableJobType,
        template_path: str | None = None,
        sink: JobLifecycleSink | None = None,
        verbose: bool = False,
        record_history: bool = True,
        workflow_name: str | None = None,
        workflow_run_id: int | None = None,
        *,
        submission_context: SubmissionRenderContext | None = None,
        inject_job_name: bool = True,
        extra_sbatch_args: list[str] | None = None,
    ) -> RunnableJobType:
        """Submit a job to SLURM.

        Args:
            job: Job configuration.
            template_path: Optional template path (uses default if not provided).
            sink: Optional per-call lifecycle sink; when given its
                ``on_submit`` fires *in addition* to the instance sink
                configured at construction. Use to attach a one-off
                listener without mutating the client's default chain.
            verbose: Whether to print the rendered content.
            record_history: Whether to record job in history database
                (passed through to the sink — the default
                :class:`~srunx.observability.DBRecorderSink` respects it).
            workflow_name: Name of the workflow if part of a workflow.
            workflow_run_id: ``workflow_runs.id`` when the job was
                submitted from a workflow; persisted on the ``jobs`` row
                so reports (``srunx report --workflow``, the Web history
                JOIN) actually pick up CLI-launched workflow jobs.
            submission_context: Accepted for
                :class:`~srunx.slurm.protocols.JobOperations`
                conformance and ignored — local submission performs no
                mount translation.
            inject_job_name: Accepted for
                :class:`~srunx.slurm.protocols.JobOperations`
                conformance and ignored — the local path never injects a
                ``--job-name`` flag (a ShellJob's own ``#SBATCH`` directives
                always win), so there is nothing to suppress.
            extra_sbatch_args: CLI-forwarded ``sbatch`` flags, appended to
                the local ``sbatch`` argv after srunx's own automatic
                flags and before the script path. See
                :meth:`~srunx.slurm.protocols.JobOperations.submit`.

        Returns:
            Job instance with updated job_id and status.

        Raises:
            subprocess.CalledProcessError: sbatch refused the job.
            SbatchIndeterminateError: sbatch ran and a job may exist; do not
                simply submit again.
            OSError: sbatch could not be started.
        """
        del submission_context  # unused on the local path (see docstring)
        del inject_job_name  # unused on the local path (see docstring)

        if isinstance(job, Job):
            template = template_path or self.default_template

            with tempfile.TemporaryDirectory() as temp_dir:
                script_path = render_job_script(
                    template,
                    job,
                    temp_dir,
                    verbose,
                    extra_sbatch_args=extra_sbatch_args,
                )
                logger.debug(f"Generated SLURM script at: {script_path}")

                # Submit job with sbatch --parsable for reliable job ID
                # extraction. --export=ALL + composed env applies ONLY when
                # job env vars are present, so plain submits keep the script's
                # / site's export policy (see _sbatch_invocation).
                sbatch_cmd, proc_env = _sbatch_invocation(
                    script_path, job.environment.env_vars, extra_sbatch_args
                )
                if job.environment.container:
                    logger.debug(f"Using container: {job.environment.container}")

                job_id = _run_sbatch(sbatch_cmd, proc_env, job.name)

        elif isinstance(job, ShellJob):
            with tempfile.TemporaryDirectory() as temp_dir:
                script_path = render_shell_job_script(
                    job.script_path, job, temp_dir, verbose
                )
                # --export=ALL + composed env only when env vars are present
                # (see _sbatch_invocation) — Job branch documents the rationale.
                sbatch_cmd, proc_env = _sbatch_invocation(
                    script_path,
                    job.environment.env_vars,
                    extra_sbatch_args,
                    job.script_args,
                )
                job_id = _run_sbatch(sbatch_cmd, proc_env, job.script_path)

        else:
            raise ValueError("Either 'command' or 'path' must be set")

        job.job_id = job_id
        job.status = JobStatus.PENDING

        logger.debug(f"Successfully submitted job '{job.name}' with ID {job_id}")

        # Lifecycle events fan out through the instance sink (+ optional
        # per-call sink). The default :class:`DBRecorderSink` persists the
        # local-transport triple; SSH submissions take the
        # ``SlurmSSHClient.submit`` path which builds its own sink chain
        # with ``(transport_type='ssh', profile_name=...,
        # scheduler_key='ssh:<profile>')``.
        self._sink.on_submit(
            job,
            workflow_name=workflow_name,
            workflow_run_id=workflow_run_id,
            transport_type="local",
            profile_name=None,
            scheduler_key="local",
            record_history=record_history,
        )
        if sink is not None:
            sink.on_submit(
                job,
                workflow_name=workflow_name,
                workflow_run_id=workflow_run_id,
                transport_type="local",
                profile_name=None,
                scheduler_key="local",
                record_history=record_history,
            )

        return job

    @staticmethod
    def retrieve(job_id: int | str) -> BaseJob:
        """Retrieve job information from SLURM.

        Args:
            job_id: SLURM job ID.

        Returns:
            Job object with current status.
        """
        return get_job_status(job_id)

    def status(self, job_id: str) -> BaseJob:
        """Return a :class:`BaseJob` snapshot of ``job_id``'s state.

        Asked through :meth:`queue_by_ids`, as the SSH client does: ``squeue``
        first, ``sacct`` only for a job ``squeue`` does not list, so a lagging
        accounting DB cannot report a running job as pending or a finished
        one as running (it is ``UNKNOWN`` then, #297 / #304), and an array
        parent is answered from its tasks. The snapshot is static: its
        ``.status`` never refreshes itself from ``sacct``.

        Raises:
            JobNotFoundError: Neither ``squeue`` nor ``sacct`` knows the job.
            SchedulerUnavailableError: Neither command could be run.
        """
        from srunx.common.exceptions import JobNotFoundError

        job_id = normalize_job_id(job_id)
        snap = self.queue_by_ids([job_id], strict=True).get(job_id)
        if snap is None:
            raise JobNotFoundError(f"Job {job_id} not found")
        return self._snapshot_to_job(job_id, snap)

    @staticmethod
    def _snapshot_to_job(job_id: str, snap: JobSnapshot) -> BaseJob:
        """Build a static :class:`BaseJob` from a queue snapshot."""
        try:
            status = JobStatus(snap.status)
        except ValueError:
            status = JobStatus.UNKNOWN
        # Only pass the name when SLURM told us: the BaseJob default stands in
        # otherwise (never a made-up ``job_<id>``).
        job = BaseJob(
            **({"name": snap.name} if snap.name else {}),
            job_id=job_id,
            nodelist=snap.nodelist,
        )
        job.status = status
        # Park the lazy-refresh clock so ``.status`` never re-queries.
        job._last_refresh = time.time() + 10**9
        return job

    def tail_log_incremental(
        self,
        job_id: str,
        stdout_offset: int = 0,
        stderr_offset: int = 0,
        last_n: int | None = None,
        job_name: str | None = None,
    ) -> LogChunk:
        """Return new log content since the given byte offsets.

        The log is found by :func:`srunx.slurm.logs.read_job_logs` (scontrol,
        squeue, sacct, WorkDir, then ``$SLURM_LOG_DIR`` and the current
        directory) and read in this process with ``O_NOFOLLOW``, so a
        symlinked log is refused. Pure: no stdout writes, no blocking.

        ``last_n`` is honoured on the initial read (both offsets 0): only
        the last N lines are returned (at most 16 MiB) and the offsets point
        at the end of the file. A call with an offset above 0 reuses the
        location found by the previous call for this job; a log shorter than
        its offset is read from the start and ``restarted`` is set.

        Raises:
            LogNotFoundError: No log path could be found.
            LogUnreadableError: A path is known but no stream could be read
                (the job is still pending, permission denied, a symlink).
        """
        from srunx.slurm.protocols import LogChunk

        chunk = read_job_logs(
            job_id,
            _run_log_argv,
            local=True,
            job_name=job_name,
            search_dirs=default_search_dirs("local"),
            stdout_offset=stdout_offset,
            stderr_offset=stderr_offset,
            last_n=last_n,
            cache=self._log_locations,
        )
        return LogChunk(
            stdout=chunk.stdout,
            stderr=chunk.stderr,
            stdout_offset=chunk.stdout_offset,
            stderr_offset=chunk.stderr_offset,
            restarted=chunk.restarted,
        )

    def submit_remote_sbatch(
        self,
        remote_path: str,
        *,
        submit_cwd: str | None = None,
        job_name: str | None = None,
        dependency: str | None = None,
        extra_sbatch_args: list[str] | None = None,
        callbacks_job: Any = None,
        metadata: dict[str, Any] | None = None,
    ) -> Any:
        """Conformance stub for :class:`JobOperations`.

        Local SLURM has no concept of "mount-resident path" — the
        whole point of in-place execution is that the script lives on
        a synced remote mount. ``srunx.runtime.sbatch.submit.submit_sbatch``
        only routes to this method on the SSH transport (the planner
        always returns ``TEMP_UPLOAD`` for local), so calling this
        here is a programmer error worth raising loudly.
        """
        raise NotImplementedError(
            "submit_remote_sbatch is SSH-only; local SLURM has no "
            "mount concept. Use submit() with a Job/ShellJob instead."
        )

    def cancel(self, job_id: str) -> None:
        """Cancel a SLURM job: :meth:`cancel_many` for one id.

        Args:
            job_id: SLURM job ID to cancel.

        Raises:
            ValueError: scancel cannot take the id (checked before it runs).
            JobNotFoundError, JobAlreadyTerminalError, JobCancelRefusedError,
            SchedulerUnavailableError: scancel did not confirm the cancel
                (see :func:`srunx.slurm.scancel.raise_unless_cancelled`).
        """
        job_id = validate_scancel_job_id(job_id)
        logger.info(f"Cancelling job {job_id}")
        # Callers report a failure (an ended job is routine in a run cancel).
        raise_unless_cancelled(self.cancel_many([job_id]).outcomes[0])
        logger.info(f"Successfully cancelled job {job_id}")

    def cancel_many(
        self,
        job_ids: Sequence[str],
        *,
        name: str | None = None,
        state: str | None = None,
    ) -> ScancelResult:
        """Cancel *job_ids* (and/or this user's jobs matching the filters).

        One ``scancel -v``; filters carry ``--user=<this process's uid>``.
        ``SCANCEL_*`` are not passed on; one ``SLURM_CLUSTERS`` cluster is
        (see :func:`srunx.slurm.scancel.scancel_env`).
        Never raises for scancel's answer: each id's outcome is in the result.
        Raises ``ValueError`` for a malformed id or state, and
        :class:`~srunx.common.exceptions.AmbiguousClustersError` when
        ``SLURM_CLUSTERS`` names several clusters, before running anything.
        """
        has_filter = name is not None or state is not None
        user = str(os.getuid()) if has_filter else None
        argv = scancel_argv(job_ids, name=name, state=state, user=user)
        env = scancel_env(os.environ)
        ids = list(job_ids)
        logger.info(f"Running {' '.join(argv)}")
        try:
            proc = subprocess.run(
                argv,
                capture_output=True,
                text=True,
                check=False,
                env=env,
            )
            returncode, stderr = proc.returncode, proc.stderr or ""
            # A negative return code is death by signal: scancel may have
            # stopped between "Terminating" and the kill request.
            completed = returncode >= 0
        except OSError as exc:
            returncode, stderr, completed = 127, str(exc), False
        outcomes = classify_scancel(ids, returncode, stderr, completed=completed)
        return ScancelResult(outcomes, returncode, stderr, completed=completed)

    def queue(self, user: str | None = None, me: bool = False) -> list[BaseJob]:
        """List active jobs.

        ``user=None`` shows all users' jobs (matches native ``squeue``).
        Pass a username to filter, or ``me=True`` for native ``squeue --me``.

        Returns: list of :class:`BaseJob` populated with the same
        field set as the SSH adapter's :meth:`~srunx.slurm.clients.ssh.SlurmSSHClient.queue`
        so CLI callers see a consistent shape regardless of transport.
        """
        # Pipe-delimited format — nodelist/reason (%R) can contain
        # whitespace + parens, so space-splitting is fragile.
        # Fields: %i|%P|%j|%u|%T|%M|%l|%D|%C|%R|%n|%b
        # (job_id, partition, name, user, state, elapsed, limit, nodes,
        # total_cpus, nodelist_or_reason, requested_nodelist, TRES_PER_NODE)
        cmd = [
            "squeue",
            "--format",
            "%i|%P|%j|%u|%T|%M|%l|%D|%C|%R|%n|%b",
            "--noheader",
        ]
        if user:
            cmd.extend(["--user", user])
        elif me:
            cmd.append("--me")

        result = subprocess.run(cmd, capture_output=True, text=True, check=True)

        jobs = []
        for line in result.stdout.strip().split("\n"):
            if not line.strip():
                continue

            parts = line.split("|")
            if len(parts) < 12:
                continue

            # Unmodelled ids (e.g. heterogeneous ``123+0``) are skipped.
            job_id = try_parse_job_id(parts[0].strip())
            if job_id is None:
                continue

            partition = parts[1].strip() or None
            job_name = parts[2].strip()
            user_name = parts[3].strip() or None
            status_str = parts[4].strip()
            elapsed_time = parts[5].strip() or None
            time_limit = parts[6].strip() or None
            nodes_str = parts[7].strip()
            cpus_str = parts[8].strip()
            nodelist = parts[9].strip() or None
            requested_nodelist = parts[10].strip() or None
            if requested_nodelist in {"(null)", "None assigned"}:
                requested_nodelist = None
            tres = parts[11].strip()

            try:
                status = JobStatus(status_str)
            except ValueError:
                status = JobStatus.PENDING  # Default for unknown status

            try:
                nodes = int(nodes_str)
            except (ValueError, AttributeError):
                nodes = 1

            try:
                cpus = int(cpus_str) if cpus_str else 0
            except ValueError:
                cpus = 0

            # Parse GPU count from TRES (e.g., "gpu:8" or
            # "billing=8,cpu=8,gres/gpu=8,mem=100G,node=1"). Total
            # across all nodes so the column matches what a SLURM user
            # reading ``sinfo`` / ``scontrol show job`` expects.
            gpus_per_node = 0
            if tres and "gpu" in tres.lower():
                gpu_match = GPU_TRES_RE.search(tres)
                if gpu_match:
                    gpus_per_node = int(gpu_match.group(1))

            job = BaseJob(
                name=job_name,
                job_id=job_id,
                user=user_name,
                partition=partition,
                elapsed_time=elapsed_time,
                time_limit=time_limit,
                nodes=nodes,
                cpus=cpus,
                gpus=gpus_per_node * nodes,
                nodelist=nodelist,
                requested_nodelist=requested_nodelist,
            )
            job.status = status
            jobs.append(job)

        return jobs

    def queue_by_ids(
        self, job_ids: list[str], *, strict: bool = False
    ) -> dict[str, JobSnapshot]:
        """Return a mapping of ``job_id`` -> :class:`JobSnapshot` for the given ids.

        The ``states`` of :meth:`query_states`.

        Args:
            job_ids: SLURM job IDs to query. An empty list yields ``{}``.
            strict: Raise :class:`~srunx.common.exceptions.SchedulerUnavailableError`
                when neither ``squeue`` nor ``sacct`` could be run and
                ``scontrol`` knew none of the jobs, instead of reporting "no
                rows". Off by default (pollers rely on that).

        Returns:
            Dict keyed by the requested ids. Missing jobs are absent.
        """
        from srunx.common.exceptions import SchedulerUnavailableError
        from srunx.slurm.parsing import is_invalid_job_id_error

        answer = self.query_states(job_ids)
        error = answer.squeue_error
        # Neither source could be asked (and scontrol found nothing either):
        # "no rows" would be a guess.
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
        self, job_ids: list[str], *, own_cluster: bool = False
    ) -> QueueAnswer:
        """The states of *job_ids*, and which command answered (#299).

        Active jobs are read from ``squeue``. Jobs that have already left
        the queue are looked up via ``sacct``, and finally via ``scontrol
        show job`` (the controller keeps a finished job's record for
        ``MinJobAge`` without the accounting DB; only the job's own record
        counts, see :func:`~srunx.slurm.parsing.scontrol_job_snapshot`). Jobs
        found in none of them are omitted from ``states`` and listed in
        ``unseen``.

        A task id (``123_4``) is answered only by its own row; a range row
        (``123_[1-5]``) never stands in for it. An array's parent id is
        answered by aggregating its task / range rows (see
        :mod:`srunx.slurm.array_state`). Both commands run with
        ``SLURM_BITSTR_LEN=0`` so range rows are printed in full; a row of the
        array that still cannot be read makes the parent ``UNKNOWN``.

        ``squeue`` lists every unfinished job, so when it answered, a job it
        did not list has ended. If ``sacct`` still calls such a job
        unfinished, accounting has not recorded the end yet, and the job is
        answered ``UNKNOWN`` (#297).

        ``own_cluster=True`` is the workflow monitor's query: ``squeue
        --local`` (asked once more without the option, and from then on,
        where squeue rejects it: Slurm before 17.11). With ``SLURM_CLUSTERS``
        naming several clusters nothing is run and ``squeue_error`` is an
        :class:`~srunx.common.exceptions.AmbiguousQueryClustersError`:
        squeue's rows could be another cluster's job.
        """
        from srunx.common.exceptions import AmbiguousQueryClustersError
        from srunx.observability.storage.cli_helpers import recorded_array_ids
        from srunx.slurm.array_state import resolve_queue_by_ids
        from srunx.slurm.parsing import (
            SACCT_STATUS_FORMAT,
            SQUEUE_STATUS_FORMAT,
            ids_without_rows,
            is_invalid_job_id_error,
            names_several_clusters,
            parse_sacct_status_rows,
            parse_squeue_status_rows,
            query_env,
            scontrol_array_ended,
            scontrol_job_snapshot,
            squeue_rejected_local,
        )

        if not job_ids:
            return QueueAnswer(
                states={},
                squeue_answered=True,
                squeue_error=None,
                from_accounting=frozenset(),
            )
        clusters = os.environ.get("SLURM_CLUSTERS")
        if own_cluster and clusters and names_several_clusters(clusters):
            return QueueAnswer(
                states={},
                squeue_answered=False,
                squeue_error=AmbiguousQueryClustersError(clusters),
                from_accounting=frozenset(),
            )

        ids = [normalize_job_id(j) for j in job_ids]
        # Full array expressions; no inherited SQUEUE_* / SACCT_* filters.
        env = query_env(os.environ)
        unreadable: set[str] = set()

        # --- squeue: active (PENDING / RUNNING / etc.) ---
        local = own_cluster and not self._squeue_without_local
        squeue_failure: str | None = None
        squeue_denied: SchedulerCommandDeniedError | None = None
        squeue_res: subprocess.CompletedProcess[str] | None = None
        while True:
            squeue_cmd = [
                "squeue",
                *(["--local"] if local else []),
                "--jobs",
                ",".join(ids),
                "--format",
                SQUEUE_STATUS_FORMAT,
                "--noheader",
            ]
            try:
                squeue_res = subprocess.run(
                    squeue_cmd, capture_output=True, text=True, check=False, env=env
                )
            except FileNotFoundError as exc:
                squeue_res = None
                squeue_failure = f"squeue not found: {exc}"
            except PermissionError as exc:
                squeue_res = None
                squeue_denied = SchedulerCommandDeniedError(
                    "squeue", detail=f"{exc.filename or 'squeue'}: {exc.strerror}"
                )
            if (
                local
                and squeue_res is not None
                and squeue_res.returncode != 0
                and squeue_rejected_local(squeue_res.stderr or "")
            ):
                logger.warning(
                    "squeue does not accept --local (Slurm before 17.11); "
                    "asking it without the option"
                )
                self._squeue_without_local = True
                local = False
                continue
            break
        if squeue_res is not None and squeue_res.returncode != 0:
            squeue_failure = (
                f"squeue exit {squeue_res.returncode}: "
                f"{(squeue_res.stderr or '').strip()}"
            )
            # A site wrapper may print its refusal on stdout.
            reason = denied_reason(
                "squeue",
                f"{squeue_res.stdout or ''}\n{squeue_res.stderr or ''}",
                squeue_res.returncode,
            )
            if reason is not None:
                squeue_denied = SchedulerCommandDeniedError("squeue", detail=reason)

        squeue_rows: list[tuple[str, JobSnapshot]] = []
        if squeue_res and squeue_res.returncode == 0:
            squeue_rows = parse_squeue_status_rows(
                squeue_res.stdout, unreadable=unreadable
            )
        # Asked for several ids, squeue omits unknown ones and exits 0, so
        # ``Invalid job id`` then does not say which jobs left the queue.
        squeue_answered = squeue_res is not None and (
            squeue_res.returncode == 0
            or (
                len(ids) == 1
                and squeue_res.returncode > 0
                and is_invalid_job_id_error(squeue_res.stderr)
            )
        )

        accounting_down: list[str] = []
        asked_accounting: set[str] = set()
        accounting_rows: list[tuple[str, JobSnapshot]] = []

        def fetch_accounting(
            missing: list[str],
        ) -> list[tuple[str, JobSnapshot]] | None:
            # sacct fallback: terminal jobs. ``None`` = accounting unavailable.
            asked_accounting.update(missing)
            sacct_cmd = [
                "sacct",
                "--jobs",
                ",".join(missing),
                f"--format={SACCT_STATUS_FORMAT}",
                "--noheader",
                "--parsable2",
            ]
            try:
                sacct_res = subprocess.run(
                    sacct_cmd,
                    capture_output=True,
                    text=True,
                    check=False,
                    env=env,
                )
            except FileNotFoundError:
                accounting_down.append("sacct not found")
                return None
            except OSError as exc:
                # Not executable for this user, ...: no answer, and scontrol
                # is still asked.
                accounting_down.append(f"sacct could not start: {exc}")
                return None
            if sacct_res.returncode != 0:
                accounting_down.append(
                    f"sacct exit {sacct_res.returncode}: "
                    f"{(sacct_res.stderr or '').strip()}"
                )
                return None
            rows = parse_sacct_status_rows(sacct_res.stdout, unreadable=unreadable)
            accounting_rows.extend(rows)
            return rows

        probed: set[str] = set()
        # Arrays whose records have all ended: answered UNKNOWN, still unseen.
        ended_arrays: set[str] = set()

        def probe(jid: str) -> JobSnapshot | None:
            # Last resort, e.g. while slurmdbd is down (best effort).
            try:
                res = subprocess.run(
                    ["scontrol", "show", "job", jid],
                    capture_output=True,
                    text=True,
                    check=False,
                    env=env,
                )
            except (OSError, subprocess.SubprocessError):
                return None
            if res.returncode != 0:
                return None
            snapshot = scontrol_job_snapshot(jid, res.stdout or "")
            if snapshot is not None:
                probed.add(jid)
                if scontrol_array_ended(jid, res.stdout or ""):
                    ended_arrays.add(jid)
            return snapshot

        recorded = recorded_array_ids(
            [j for j in ids if array_task(j) is None], scheduler_key="local"
        )
        behind: set[str] | None = set() if squeue_answered else None
        result = resolve_queue_by_ids(
            ids,
            squeue_rows,
            fetch_accounting=fetch_accounting,
            probe=probe,
            recorded_arrays=recorded,
            unreadable=unreadable,
            behind=behind,
        )
        return QueueAnswer(
            states=result,
            squeue_answered=squeue_answered,
            squeue_error=(
                None
                if squeue_answered
                else squeue_denied
                or RuntimeError(squeue_failure or "squeue did not answer")
            ),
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

    def monitor(
        self,
        job_obj_or_id: JobType | int | str,
        poll_interval: int = 5,
        sink: JobLifecycleSink | None = None,
        control: RunControl | None = None,
    ) -> JobType:
        """Wait for a job to end.

        Each poll is :meth:`query_states` for this cluster only, judged by
        :class:`~srunx.slurm.monitor.EndWatch` (#299): an accounting end
        state counts only once ``squeue`` answered, so a requeued job is not
        reported failed, and every SLURM end state ends the wait (#294;
        ``NODE_FAIL`` / ``OUT_OF_MEMORY`` / ``PREEMPTED`` / ``BOOT_FAIL`` /
        ``DEADLINE`` are ``FAILED``). A job no command knows for 5 minutes
        while ``squeue`` answers is ``UNKNOWN``.

        Args:
            job_obj_or_id: Job object or job ID.
            poll_interval: Polling interval in seconds.
            sink: Optional per-call sink for a one-off listener in
                addition to the instance sink.
            control: Optional run control; a cancel wakes the poll sleep at
                once and raises
                :class:`~srunx.runtime.workflow.control.WorkflowCancelled`.

        Returns:
            The job, ``COMPLETED`` (or ``UNKNOWN``).

        Raises:
            RuntimeError: If the job failed, was cancelled or timed out.
            JobOutcomeUnknownError: The monitor cannot learn the job's state
                (``SLURM_CLUSTERS`` names several clusters); the job may
                still run.
        """
        if isinstance(job_obj_or_id, int | str):
            job: JobType = self.status(str(job_obj_or_id))
        else:
            job = job_obj_or_id
        if job.job_id is None:
            raise ValueError(f"Job {job.name} has no job id to monitor")
        job_id = job.job_id

        msg = f"👀 {'MONITORING':<12} Job {job.name:<12} (ID: {job_id})"
        logger.info(msg)
        # The polls below set the status; ``.status`` must not refresh it
        # from ``sacct`` on its own.
        job._last_refresh = time.time() + 10**9
        watch = EndWatch(job_id)
        previous: str | None = None

        def poll(jid: str) -> str | None:
            nonlocal previous
            state = watch.judge(self.query_states([jid], own_cluster=True))
            if state is not None and state != previous:
                logger.debug(f"Job(name={job.name}, id={jid}) is {state}")
                previous = state
                if state in (JobStatus.PENDING.value, JobStatus.RUNNING.value):
                    job.status = JobStatus(state)
            return state

        end = poll_until_terminal(
            job_id, poll, poll_interval=poll_interval, timeout=None, control=control
        )
        job.status = end_status(end, job_id=job_id, job_name=job.name)
        if job.status == JobStatus.COMPLETED:
            logger.info(job_status_msg(job))
        self._emit_terminal(job, sink)
        if job.status in (JobStatus.FAILED, JobStatus.CANCELLED, JobStatus.TIMEOUT):
            raise RuntimeError(self._build_error_msg(job))
        return job

    def _emit_terminal(self, job: BaseJob, extra_sink: JobLifecycleSink | None) -> None:
        """Fire on_terminal on the instance sink (+ optional per-call sink)."""
        self._sink.on_terminal(job)
        if extra_sink is not None:
            extra_sink.on_terminal(job)

    @staticmethod
    def _build_error_msg(job: BaseJob) -> str:
        """Build error message with log contents for a failed/cancelled job."""
        err_msg = job_status_msg(job) + "\n"
        if isinstance(job, Job):
            log_file = Path(job.log_dir) / f"{job.name}_{job.job_id}.log"
            if log_file.exists():
                with open(log_file) as f:
                    err_msg += f.read()
                    err_msg += f"\nLog file: {log_file}"
            else:
                err_msg += f"Log file not found: {log_file}"
        return err_msg

    def run(
        self,
        job: RunnableJobType,
        template_path: str | None = None,
        sink: JobLifecycleSink | None = None,
        poll_interval: int = 5,
        verbose: bool = False,
        workflow_name: str | None = None,
        workflow_run_id: int | None = None,
        *,
        submission_context: SubmissionRenderContext | None = None,
        control: RunControl | None = None,
    ) -> RunnableJobType:
        """Submit a job and wait for completion.

        ``submission_context`` is accepted for
        :class:`~srunx.slurm.protocols.WorkflowJobExecutor`
        conformance but intentionally ignored: local SLURM submission
        does not need mount-path translation, so the job is rendered
        verbatim from its own ``work_dir`` / ``log_dir`` fields. SSH-backed
        executors consume the context to rewrite local paths before render.

        With a ``control`` the submission (``sbatch`` + DB record +
        ``control.record_submitted``) runs under ``control.submission()``
        and monitoring stops with ``WorkflowCancelled`` on a cancel.
        """
        del submission_context  # unused — local path has no mount translation
        submission_scope = (
            control.submission() if control is not None else contextlib.nullcontext()
        )
        with submission_scope:
            submitted_job = self.submit(
                job,
                template_path=template_path,
                sink=sink,
                verbose=verbose,
                workflow_name=workflow_name,
                workflow_run_id=workflow_run_id,
            )
            if control is not None and submitted_job.job_id is not None:
                control.record_submitted(str(submitted_job.job_id))
        if control is None:
            monitored_job = self.monitor(
                submitted_job, poll_interval=poll_interval, sink=sink
            )
        else:
            monitored_job = self.monitor(
                submitted_job, poll_interval=poll_interval, sink=sink, control=control
            )

        # Ensure the return type matches the expected type
        if isinstance(monitored_job, Job | ShellJob):
            return monitored_job
        else:
            # This should not happen in practice, but needed for type safety
            return submitted_job

    def get_job_output_detailed(
        self, job_id: int | str, job_name: str | None = None, skip_content: bool = False
    ) -> dict[str, str | list[str] | None]:
        """Get detailed job output information including found log files.

        Same lookup as :meth:`tail_log_incremental`; see
        :func:`srunx.slurm.logs.job_log_details` for the dict.

        Args:
            job_id: SLURM job ID
            job_name: Job name for better log file detection
            skip_content: If True, only find log files without reading content
        """
        return job_log_details(
            str(job_id),
            _run_log_argv,
            local=True,
            job_name=job_name,
            search_dirs=default_search_dirs("local"),
            skip_content=skip_content,
        )

    def _get_job_gpu_count(self, job_id: str) -> int | None:
        """
        Get GPU count for a job by parsing scontrol output.

        Tries TRES field first, then falls back to Gres field for compatibility.

        Args:
            job_id: SLURM job ID

        Returns:
            GPU count if found, None otherwise

        Raises:
            subprocess.CalledProcessError: If scontrol command fails
        """

        try:
            result = subprocess.run(
                ["scontrol", "show", "job", str(job_id)],
                capture_output=True,
                text=True,
                check=True,
                timeout=10,
            )

            # Try TRES field first (most reliable)
            # Pattern: TRES=...gres/gpu=N
            match = re.search(r"TRES=.*?gres/gpu=(\d+)", result.stdout)
            if match:
                return int(match.group(1))

            # Fallback to Gres or TresPerNode field
            # Pattern: Gres=gpu:N or TresPerNode=...gpu:N
            match = re.search(r"(?:TresPerNode|Gres)=.*?gpu[:/](\d+)", result.stdout)
            if match:
                return int(match.group(1))

            # No GPU information found
            return None

        except subprocess.TimeoutExpired:
            logger.warning(f"Timeout querying GPU count for job {job_id}")
            return None
        except subprocess.CalledProcessError as e:
            logger.warning(f"Failed to query GPU count for job {job_id}: {e}")
            return None

    def _get_default_template(self) -> str:
        """Get the default job template path."""
        return str(files("srunx.runtime").joinpath("_jinja", "base.slurm.jinja"))
