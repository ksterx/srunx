"""LocalClient: in-process sbatch/squeue/scancel implementation."""

from __future__ import annotations

import contextlib
import glob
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

from srunx.common.logging import get_logger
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
from srunx.slurm.parsing import GPU_TRES_RE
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


def run_local_argv(argv: Sequence[str]) -> tuple[str, str, int]:
    """Run *argv* on this machine without a shell; ``(stdout, stderr, exit code)``.

    The argv runner of the local transport (see
    :func:`srunx.transport.registry.slurm_runner_for` and
    :mod:`srunx.slurm.logs`): a path inside it is never interpreted. A
    command that cannot be started is exit code 127, one still running after
    60 s is killed and exit code 124; neither raises.
    """
    # Popen rather than subprocess.run so the child is killed on timeout.
    try:
        proc = subprocess.Popen(
            list(argv),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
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


class LocalClient:
    """Client for interacting with the local SLURM workload manager."""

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
            subprocess.CalledProcessError: If job submission fails.
        """
        del submission_context  # unused on the local path (see docstring)
        del inject_job_name  # unused on the local path (see docstring)
        result = None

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

                logger.debug(f"Executing command: {' '.join(sbatch_cmd)}")

                try:
                    result = subprocess.run(
                        sbatch_cmd,
                        capture_output=True,
                        text=True,
                        check=True,
                        env=proc_env,
                    )
                except subprocess.CalledProcessError as e:
                    logger.error(f"Failed to submit job '{job.name}': {e}")
                    logger.error(f"Command: {' '.join(e.cmd)}")
                    logger.error(f"Return code: {e.returncode}")
                    logger.error(f"Stdout: {e.stdout}")
                    logger.error(f"Stderr: {e.stderr}")
                    raise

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
                try:
                    result = subprocess.run(
                        sbatch_cmd,
                        capture_output=True,
                        text=True,
                        check=True,
                        env=proc_env,
                    )
                except subprocess.CalledProcessError as e:
                    logger.error(f"Failed to submit job '{job.script_path}': {e}")
                    logger.error(f"Command: {' '.join(e.cmd)}")
                    logger.error(f"Return code: {e.returncode}")
                    logger.error(f"Stdout: {e.stdout}")
                    logger.error(f"Stderr: {e.stderr}")
                    raise

        else:
            raise ValueError("Either 'command' or 'path' must be set")

        if result is None:
            render_job_script(template, job, output_dir=None, verbose=verbose)
            raise RuntimeError(
                f"Failed to submit job '{job.name}': No result from subprocess"
            )

        # --parsable outputs "job_id" or "job_id;cluster_name"
        job_id = normalize_job_id(result.stdout.strip().split(";")[0])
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

        Thin alias for :meth:`retrieve` that satisfies
        :class:`~srunx.slurm.protocols.JobOperations`. Raises
        :class:`~srunx.common.exceptions.JobNotFoundError` when ``sacct`` has no row
        for ``job_id`` (the underlying ``get_job_status`` uses
        ``ValueError`` for that condition, which we rewrap here to match
        the Protocol contract).

        Note: raw ``subprocess.FileNotFoundError`` / ``CalledProcessError``
        from the ``sacct`` invocation are intentionally *not* wrapped
        into transport-level exceptions here. The existing CLI test
        suite asserts on the subprocess error types, and rewrapping
        them would force a much larger behavioural change than this
        Protocol-alignment method needs. A future unification pass
        (with the CLI tests migrated in lockstep) can tighten this
        contract.
        """
        from srunx.common.exceptions import JobNotFoundError

        job_id = normalize_job_id(job_id)
        failure: Exception | None = None
        try:
            job = self.retrieve(job_id)
            # ``get_job_status`` reads only the first ``sacct`` row. For an
            # array parent that row is a task (``123_1``), so the parent id
            # is answered by the same aggregation the SSH client uses.
            if job.job_id == job_id or array_task(job_id) is not None:
                return job
        except (ValueError, subprocess.CalledProcessError, FileNotFoundError) as exc:
            failure = exc

        snap = self.queue_by_ids([job_id]).get(job_id)
        if snap is not None:
            return self._snapshot_to_job(job_id, snap)
        if failure is None:
            return job
        if isinstance(failure, ValueError):
            raise JobNotFoundError(f"Job {job_id} not found") from failure
        raise failure

    @staticmethod
    def _snapshot_to_job(job_id: str, snap: JobSnapshot) -> BaseJob:
        """Build a static :class:`BaseJob` from a queue snapshot."""
        try:
            status = JobStatus(snap.status)
        except ValueError:
            status = JobStatus.UNKNOWN
        job = BaseJob(name=f"job_{job_id}", job_id=job_id, nodelist=snap.nodelist)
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
        location found by the previous call for this job.

        Raises:
            LogNotFoundError: No log path could be found.
            LogUnreadableError: A path is known but no stream could be read
                (the job is still pending, permission denied, a symlink).
        """
        from srunx.slurm.protocols import LogChunk

        chunk = read_job_logs(
            job_id,
            run_local_argv,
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
        )

    @staticmethod
    def _find_log_paths(
        job_id: int | str, job_name: str | None = None
    ) -> tuple[str | None, str | None]:
        """Locate (stdout_path, stderr_path) for *job_id*.

        Reuses :meth:`_find_log_files` discovery. When SLURM is configured
        with a single combined log (the srunx default), both returned
        paths will be the same — callers must deduplicate to avoid
        double-counting byte offsets. Returns ``(None, None)`` when no
        log file has appeared yet (common for PENDING jobs).
        """
        found_files, _ = LocalClient._find_log_files(job_id, job_name)
        if not found_files:
            return None, None
        stdout_path: str | None = found_files[0]
        stderr_path: str | None = None
        for candidate in found_files:
            if "err" in Path(candidate).name.lower():
                stderr_path = candidate
                break
        if stderr_path is None:
            # srunx's default template routes stderr into the primary log.
            stderr_path = stdout_path
        return stdout_path, stderr_path

    @staticmethod
    def _read_file_from_offset(
        path: str | None, offset: int, *, last_n: int | None = None
    ) -> tuple[str, int]:
        """Read log content from *offset* (or last N lines on initial read).

        Missing file → ``("", offset)``. When ``offset == 0`` and
        ``last_n`` is set, returns only the last N lines with the new
        offset at end-of-file — matches the SSH implementation's
        semantic so callers see consistent behaviour across transports.
        """
        if not path:
            return "", offset
        try:
            with open(path, "rb") as f:
                if offset:
                    f.seek(offset)
                data = f.read()
        except FileNotFoundError:
            return "", offset
        except OSError as exc:
            logger.warning(f"Failed to read log file {path}: {exc}")
            return "", offset
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            text = data.decode("utf-8", errors="replace")

        if offset == 0 and last_n is not None and last_n > 0:
            # Slice to last N lines; new offset stays at file size so
            # the follow loop picks up future writes from EOF.
            lines = text.splitlines(keepends=True)
            text = "".join(lines[-last_n:]) if lines else ""
        return text, offset + len(data)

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

        Active jobs are read from ``squeue``. Jobs that have already left
        the queue are looked up via ``sacct``. Jobs found in neither source
        are omitted from the returned dict.

        A task id (``123_4``) is answered only by its own row; a range row
        (``123_[1-5]``) never stands in for it. An array's parent id is
        answered by aggregating its task / range rows (see
        :mod:`srunx.slurm.array_state`). Both commands run with
        ``SLURM_BITSTR_LEN=0`` so range rows are printed in full; a row of the
        array that still cannot be read makes the parent ``UNKNOWN``.

        Args:
            job_ids: SLURM job IDs to query. An empty list yields ``{}``.
            strict: Raise :class:`~srunx.common.exceptions.SchedulerUnavailableError`
                when neither ``squeue`` nor ``sacct`` could be run, instead of
                reporting "no rows". Off by default (pollers rely on that).

        Returns:
            Dict keyed by the requested ids. Missing jobs are absent.
        """
        from srunx.common.exceptions import SchedulerUnavailableError
        from srunx.observability.storage.cli_helpers import recorded_array_ids
        from srunx.slurm.array_state import resolve_queue_by_ids
        from srunx.slurm.parsing import (
            FULL_ARRAY_ENV,
            SACCT_STATUS_FORMAT,
            SQUEUE_STATUS_FORMAT,
            is_invalid_job_id_error,
            parse_sacct_status_rows,
            parse_squeue_status_rows,
        )

        if not job_ids:
            return {}

        ids = [normalize_job_id(j) for j in job_ids]
        query_env = {**os.environ, **FULL_ARRAY_ENV}
        unreadable: set[str] = set()

        # --- squeue: active (PENDING / RUNNING / etc.) ---
        squeue_cmd = [
            "squeue",
            "--jobs",
            ",".join(ids),
            "--format",
            SQUEUE_STATUS_FORMAT,
            "--noheader",
        ]
        squeue_failure: str | None = None
        squeue_res: subprocess.CompletedProcess[str] | None
        try:
            squeue_res = subprocess.run(
                squeue_cmd, capture_output=True, text=True, check=False, env=query_env
            )
        except FileNotFoundError as exc:
            squeue_res = None
            squeue_failure = f"squeue not found: {exc}"
        if squeue_res is not None and squeue_res.returncode != 0:
            if not is_invalid_job_id_error(squeue_res.stderr):
                squeue_failure = (
                    f"squeue exit {squeue_res.returncode}: "
                    f"{(squeue_res.stderr or '').strip()}"
                )

        squeue_rows: list[tuple[str, JobSnapshot]] = []
        if squeue_res and squeue_res.returncode == 0:
            squeue_rows = parse_squeue_status_rows(
                squeue_res.stdout, unreadable=unreadable
            )

        accounting_down: list[str] = []

        def fetch_accounting(
            missing: list[str],
        ) -> list[tuple[str, JobSnapshot]] | None:
            # sacct fallback: terminal jobs. ``None`` = accounting unavailable.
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
                    env=query_env,
                )
            except FileNotFoundError:
                accounting_down.append("sacct not found")
                return None
            if sacct_res.returncode != 0:
                accounting_down.append(
                    f"sacct exit {sacct_res.returncode}: "
                    f"{(sacct_res.stderr or '').strip()}"
                )
                return None
            return parse_sacct_status_rows(sacct_res.stdout, unreadable=unreadable)

        recorded = recorded_array_ids(
            [j for j in ids if array_task(j) is None], scheduler_key="local"
        )
        result = resolve_queue_by_ids(
            ids,
            squeue_rows,
            fetch_accounting=fetch_accounting,
            recorded_arrays=recorded,
            unreadable=unreadable,
        )
        # Neither source could be asked: "no rows" would be a guess.
        if strict and squeue_failure is not None and accounting_down:
            detail = f"{squeue_failure}; {accounting_down[0]}"
            raise SchedulerUnavailableError(
                "the scheduler could not be queried", detail=detail
            )
        return result

    def monitor(
        self,
        job_obj_or_id: JobType | int | str,
        poll_interval: int = 5,
        sink: JobLifecycleSink | None = None,
        control: RunControl | None = None,
    ) -> JobType:
        """Wait for a job to complete.

        Args:
            job_obj_or_id: Job object or job ID.
            poll_interval: Polling interval in seconds.
            sink: Optional per-call sink for a one-off listener in
                addition to the instance sink.
            control: Optional run control; a cancel wakes the poll sleep at
                once and raises
                :class:`~srunx.runtime.workflow.control.WorkflowCancelled`.

        Returns:
            Completed job object.

        Raises:
            RuntimeError: If job fails.
        """
        if isinstance(job_obj_or_id, int | str):
            job = self.retrieve(job_obj_or_id)
        else:
            job = job_obj_or_id

        msg = f"👀 {'MONITORING':<12} Job {job.name:<12} (ID: {job.job_id})"
        logger.info(msg)

        previous_status = None

        while True:
            job.refresh()

            # Log status changes
            if job.status != previous_status:
                status_str = job.status.value if job.status else "Unknown"
                logger.debug(f"Job(name={job.name}, id={job.job_id}) is {status_str}")
                previous_status = job.status

            match job.status:
                case JobStatus.COMPLETED:
                    logger.info(job_status_msg(job))
                    self._emit_terminal(job, sink)
                    return job
                case JobStatus.FAILED:
                    self._emit_terminal(job, sink)
                    raise RuntimeError(self._build_error_msg(job))
                case JobStatus.CANCELLED | JobStatus.TIMEOUT:
                    self._emit_terminal(job, sink)
                    raise RuntimeError(self._build_error_msg(job))
            if control is None:
                time.sleep(poll_interval)
            elif control.wait(poll_interval):
                from srunx.runtime.workflow.control import WorkflowCancelled

                raise WorkflowCancelled(
                    f"stopped monitoring job {job.job_id}: the run was cancelled"
                )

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

    @staticmethod
    def _find_log_files(
        job_id: int | str, job_name: str | None = None
    ) -> tuple[list[str], list[str]]:
        """Find SLURM log files for a job.

        Returns:
            Tuple of (found_files, searched_dirs)
        """
        job_id_str = str(job_id)
        potential_log_patterns: list[str | None] = [
            f"{job_name}_{job_id_str}.log" if job_name else None,
            f"{job_name}_{job_id_str}.out" if job_name else None,
            f"*_{job_id_str}.log",
            f"*_{job_id_str}.out",
            f"slurm-{job_id_str}.out",
            f"slurm-{job_id_str}.err",
            f"job_{job_id_str}.log",
            f"{job_id_str}.log",
        ]
        patterns = [p for p in potential_log_patterns if p is not None]
        # Deliberately excludes /tmp: it is world-writable on shared login
        # nodes, so another user could plant `*_<jobid>.log` (or a symlink to
        # a file we can read) and have us read/print it. Restrict discovery to
        # the operator-configured log dir and the user's own cwd.
        log_dirs = [
            os.environ.get("SLURM_LOG_DIR", ""),
            "./",
        ]

        found_files: list[str] = []
        for log_dir in log_dirs:
            if not log_dir:
                continue
            log_dir_path = Path(log_dir)
            if not log_dir_path.exists():
                continue
            for pattern in patterns:
                found_files.extend(glob.glob(str(log_dir_path / pattern)))

        return found_files, [d for d in log_dirs if d]

    @staticmethod
    def _read_log_contents(found_files: list[str]) -> tuple[str, str]:
        """Read output and error content from found log files.

        Returns:
            Tuple of (output_content, error_content)
        """
        output_content = ""
        error_content = ""
        if not found_files:
            return output_content, error_content

        primary_log = found_files[0]
        try:
            # O_NOFOLLOW: refuse to follow a symlink at the final path
            # component, so a planted `*_<jobid>.log -> ~/.ssh/id_rsa` symlink
            # cannot redirect us into an unrelated file.
            fd = os.open(primary_log, os.O_RDONLY | os.O_NOFOLLOW)
            with os.fdopen(fd, encoding="utf-8") as f:
                output_content = f.read()
        except (OSError, UnicodeDecodeError) as e:
            logger.warning(f"Failed to read log file {primary_log}: {e}")
            output_content = f"Could not read log file {primary_log}: {e}"

        for log_file in found_files:
            if "err" in Path(log_file).name.lower():
                try:
                    with open(log_file, encoding="utf-8") as f:
                        error_content += f.read()
                except (OSError, UnicodeDecodeError) as e:
                    logger.warning(f"Failed to read error file {log_file}: {e}")

        return output_content, error_content

    def get_job_output(
        self, job_id: int | str, job_name: str | None = None
    ) -> tuple[str, str]:
        """Get job output from SLURM log files.

        Args:
            job_id: SLURM job ID
            job_name: Job name for better log file detection

        Returns:
            Tuple of (output_content, error_content)
        """
        found_files, _ = self._find_log_files(job_id, job_name)
        if not found_files:
            logger.warning(f"No log files found for job {job_id}")
        return self._read_log_contents(found_files)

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
            run_local_argv,
            local=True,
            job_name=job_name,
            search_dirs=default_search_dirs("local"),
            skip_content=skip_content,
        )

    def tail_log(
        self,
        job_id: int | str,
        job_name: str | None = None,
        follow: bool = False,
        last_n: int | None = None,
        poll_interval: float = 1.0,
    ) -> None:
        """Display job logs with optional real-time streaming.

        Args:
            job_id: SLURM job ID
            job_name: Job name for better log file detection
            follow: If True, continuously stream new log lines (like tail -f)
            last_n: Show only the last N lines
            poll_interval: Polling interval in seconds for follow mode
        """
        from collections import deque

        from rich.console import Console

        console = Console()
        job_id_str = str(job_id)

        # Skip reading full content when we only need file paths
        skip_content = follow or (last_n is not None)
        log_info = self.get_job_output_detailed(
            job_id, job_name, skip_content=skip_content
        )
        primary_log = log_info.get("primary_log")
        found_files = log_info.get("found_files", [])

        if not found_files:
            console.print(f"[red]❌ No log files found for job {job_id_str}[/red]")
            searched_dirs = log_info.get("searched_dirs", [])
            if searched_dirs:
                console.print(
                    f"[yellow]📁 Searched in: {', '.join(searched_dirs)}[/yellow]"
                )
            slurm_log_dir = log_info.get("slurm_log_dir")
            if slurm_log_dir:
                console.print(f"[yellow]💡 SLURM_LOG_DIR: {slurm_log_dir}[/yellow]")
            return

        if not primary_log:
            console.print("[red]❌ Could not find primary log file[/red]")
            return

        log_file = Path(str(primary_log))
        console.print(f"[cyan]📄 Log file: {log_file}[/cyan]")

        try:
            if follow:
                # Real-time streaming mode (like tail -f)
                console.print(
                    "[yellow]📡 Streaming logs (Ctrl+C to stop)...[/yellow]\n"
                )

                # If last_n is specified, show last N lines first
                if last_n:
                    with open(log_file, encoding="utf-8") as f:
                        tail_lines = deque(f, maxlen=last_n)
                        for line in tail_lines:
                            console.print(line, end="")

                # Start streaming from current position
                with open(log_file, encoding="utf-8") as f:
                    # Always seek to end to avoid duplicating already-printed lines
                    f.seek(0, os.SEEK_END)

                    while True:
                        line = f.readline()
                        if line:
                            console.print(line, end="")
                        else:
                            # Check if job is still running
                            job = self.retrieve(normalize_job_id(job_id))
                            if job.status.value in [
                                "COMPLETED",
                                "FAILED",
                                "CANCELLED",
                                "TIMEOUT",
                            ]:
                                console.print(
                                    f"\n[yellow]Job {job_id} finished with status: {job.status.value}[/yellow]"
                                )
                                break
                            time.sleep(poll_interval)
            else:
                # Static display mode
                if last_n:
                    # Read only last N lines efficiently using deque
                    with open(log_file, encoding="utf-8") as f:
                        tail_lines = deque(f, maxlen=last_n)
                    output = "".join(tail_lines)
                else:
                    output = str(log_info.get("output", ""))

                if output:
                    console.print(output)
                else:
                    console.print("[yellow]Log file is empty[/yellow]")

        except FileNotFoundError:
            console.print(f"[red]❌ Log file not found: {log_file}[/red]")
        except PermissionError:
            console.print(f"[red]❌ Permission denied: {log_file}[/red]")
        except KeyboardInterrupt:
            console.print("\n[yellow]Streaming stopped by user[/yellow]")
        except Exception as e:
            console.print(f"[red]❌ Error reading log file: {e}[/red]")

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
