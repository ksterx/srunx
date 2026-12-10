"""SSH-based SLURM client for the Web UI / CLI / MCP transport surface.

Wraps :class:`srunx.ssh.core.client.SSHSlurmClient` to provide all
operations the web / CLI / MCP layers need (``list_jobs``, ``cancel``,
``get_resources``, ``run`` for the workflow executor surface). Sibling
of :class:`srunx.slurm.clients.local.LocalClient` — both implement the
same :class:`~srunx.slurm.protocols.JobOperations` /
:class:`~srunx.slurm.protocols.WorkflowJobExecutor` Protocols, just
against different transports.

Cohesive helper clusters live alongside in private modules:

* :mod:`._ssh_helpers` — shared free helpers (``_run_slurm_cmd``,
  ``_validate_identifier``, ``_MountsOnly``, regexes).
* :mod:`._ssh_types` — :class:`SlurmSSHClientSpec`,
  :class:`SSHMonitorTimeoutError`, ``_resolve_monitor_timeout_default``.
* :mod:`._ssh_resources` — sinfo / squeue resource queries.
* :mod:`._ssh_queries` — squeue / sacct job listing + parsing.
* :mod:`._ssh_recording` — best-effort DB recording wrappers.

The class methods (``get_resources`` / ``list_jobs`` / etc.) are 1-line
forwards into those modules so the parsing / resource logic is
independently reviewable and testable, while the class still owns the
connection lock + lifecycle.
"""

from __future__ import annotations

import contextlib
import shlex
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from srunx.callbacks import Callback
from srunx.common.exceptions import (
    SbatchIndeterminateError,
    SbatchRejectedError,
    SSHConnectError,
)
from srunx.common.logging import get_logger
from srunx.common.slurm_env import QUERY_ENV_PREFIXES
from srunx.domain.job_ids import normalize_job_id
from srunx.slurm.array_state import SEVERITY

# Imported at runtime (not under TYPE_CHECKING) because the literal types
# are referenced in default-value position on ``_record_job_submission``,
# which ``from __future__ import annotations`` does not defer.
from srunx.slurm.clients._ssh_helpers import _MountsOnly, ssh_transport_errors
from srunx.slurm.clients._ssh_queries import (
    get_job as _get_job,
)
from srunx.slurm.clients._ssh_queries import (
    list_active_jobs as _list_active_jobs_impl,
)
from srunx.slurm.clients._ssh_queries import (
    list_jobs as _list_jobs_impl,
)
from srunx.slurm.clients._ssh_queries import (
    queue_by_ids as _queue_by_ids_impl,
)
from srunx.slurm.clients._ssh_recording import (
    record_completion_safe as _record_completion_safe_impl,
)
from srunx.slurm.clients._ssh_recording import (
    record_job_submission as _record_job_submission_impl,
)
from srunx.slurm.clients._ssh_resources import (
    cluster_snapshot as _cluster_snapshot_impl,
)
from srunx.slurm.clients._ssh_resources import (
    list_partition_resources as _list_partition_resources_impl,
)
from srunx.slurm.clients._ssh_types import (
    SlurmSSHClientSpec,
    SSHMonitorTimeoutError,
    _resolve_monitor_timeout_default,
)
from srunx.slurm.logs import (
    JobLogChunk,
    LocationCache,
    RunCmd,
    default_search_dirs,
    job_log_details,
    read_job_logs,
)
from srunx.slurm.scancel import (
    SCANCEL_ENV_PREFIXES,
    UID_COMMAND,
    CancelOutcome,
    ScancelResult,
    classify_scancel,
    parse_scancel_exit,
    parse_scancel_refusal,
    parse_uid,
    raise_unless_cancelled,
    remote_scancel_command,
    scancel_argv,
    validate_scancel_job_id,
)
from srunx.slurm.states import SLURM_TERMINAL_JOB_STATES
from srunx.ssh.core.client import SSHSlurmClient
from srunx.ssh.core.config import (
    ConfigManager,
    MountConfig,
    ProxySettings,
    connection_params,
)
from srunx.ssh.core.slurm import failed_unset_variable
from srunx.ssh.core.ssh_config import KeyFilename

if TYPE_CHECKING:
    from srunx.domain import BaseJob, JobStatus, RunnableJobType
    from srunx.runtime.rendering import SubmissionRenderContext
    from srunx.runtime.workflow.control import RunControl
    from srunx.slurm.protocols import JobSnapshot, LogChunk

# Re-exports so ``from srunx.slurm.clients.ssh import X`` keeps working
# for the spec / exception types — both used by importers that don't
# need the client itself (executor pool, transport registry, tests).
__all__ = ["SlurmSSHClient", "SlurmSSHClientSpec", "SSHMonitorTimeoutError"]

logger = get_logger(__name__)

#: Seconds between two status polls of a job being monitored to completion.
MONITOR_POLL_INTERVAL: float = 10


@dataclass(frozen=True)
class _SubmittedRun:
    """A job :meth:`SlurmSSHClient._submit_for_run` submitted.

    ``job`` is the (possibly mount-normalized) copy that was rendered;
    ``original_job`` is the caller's instance that receives the terminal
    status in :meth:`SlurmSSHClient._finish_run`.
    """

    original_job: RunnableJobType
    job: RunnableJobType
    job_id: str


class SlurmSSHClient:
    """SSH-transport SLURM client. Sibling of :class:`LocalClient`."""

    def __init__(
        self,
        *,
        profile_name: str | None = None,
        hostname: str | None = None,
        username: str | None = None,
        key_filename: KeyFilename = None,
        port: int = 22,
        proxy_jump: str | None = None,
        proxy_command: str | None = None,
        host_key_alias: str | None = None,
        user_known_hosts_file: str | None = None,
        connect_timeout: float | None = None,
        command_timeout: float | None = None,
        mounts: Sequence[MountConfig] | None = None,
        callbacks: Sequence[Callback] | None = None,
        submission_source: str = "web",
    ) -> None:
        # Reentrant lock: some code paths call _ensure_connected() explicitly
        # from inside another locked section (e.g. _run_slurm_cmd). An RLock
        # lets the same thread re-enter without self-deadlocking while still
        # serializing I/O across threads.
        self._io_lock: threading.RLock = threading.RLock()

        # Mutable origin tag for ``record_submission`` writes. The Web router
        # default is ``'web'``; the CLI wrapper passes ``'cli'`` via
        # ``_build_ssh_handle(..., submission_source='cli')``. MCP callers
        # pass ``'mcp'``. Exposed as a public attribute so the transport
        # registry can rebind it without threading a kwarg through every
        # Protocol signature (see review fix #7).
        self.submission_source: str = submission_source

        # Resolved connection params — persisted so connection_spec() can
        # reproduce this client in the pool factory. Populated below in
        # both the profile_name and direct-hostname branches.
        self._profile_name: str | None = profile_name
        self._hostname: str = ""
        self._username: str = ""
        self._key_filename: KeyFilename = None
        self._port: int = port
        self._proxy: ProxySettings = ProxySettings()
        # ``None`` = the defaults (see srunx.common.config).
        self._connect_timeout: float | None = connect_timeout
        self._command_timeout: float | None = command_timeout
        # ``None`` = resolve the current project's mounts on demand (they
        # depend on the request / command project, not on this adapter).
        self._explicit_mounts: tuple[MountConfig, ...] | None = (
            tuple(mounts) if mounts is not None else None
        )

        # Callbacks attached to this client; invoked by :meth:`run` on the
        # sweep path. Mirrors ``Slurm.callbacks`` in ``srunx.slurm.local``.
        self.callbacks: list[Callback] = list(callbacks) if callbacks else []

        # Log locations found for follow polls (see :meth:`get_job_output`).
        self._log_locations = LocationCache()

        if profile_name:
            cm = ConfigManager()
            profile = cm.get_profile(profile_name, with_mounts=False)
            if not profile:
                raise ValueError(f"SSH cluster '{profile_name}' not found")

            # One resolver for every SSH entry point (``ssh -G``); see
            # ``connection_params`` for the precedence rules.
            params = connection_params(profile)
            self._hostname = params["hostname"]
            self._username = params["username"]
            self._key_filename = params["key_filename"]
            self._port = params["port"]
            self._proxy = ProxySettings(
                proxy_jump=params["proxy_jump"],
                proxy_command=params["proxy_command"],
                host_key_alias=params["host_key_alias"],
                user_known_hosts_file=params["user_known_hosts_file"],
            )
            self._connect_timeout = params["connect_timeout"]
            self._command_timeout = params["command_timeout"]
            self._client = SSHSlurmClient(
                hostname=self._hostname,
                username=self._username,
                key_filename=self._key_filename,
                port=self._port,
                profile_name=profile_name,
                proxy_jump=self._proxy.proxy_jump,
                proxy_command=self._proxy.proxy_command,
                host_key_alias=self._proxy.host_key_alias,
                user_known_hosts_file=self._proxy.user_known_hosts_file,
                connect_timeout=self._connect_timeout,
                command_timeout=self._command_timeout,
            )
        elif hostname and username:
            self._hostname = hostname
            self._username = username
            self._key_filename = key_filename
            self._port = port
            self._proxy = ProxySettings(
                proxy_jump=proxy_jump,
                proxy_command=proxy_command,
                host_key_alias=host_key_alias,
                user_known_hosts_file=user_known_hosts_file,
            )
            self._client = SSHSlurmClient(
                hostname=hostname,
                username=username,
                key_filename=key_filename,
                port=port,
                profile_name=self._profile_name,
                proxy_jump=self._proxy.proxy_jump,
                proxy_command=self._proxy.proxy_command,
                host_key_alias=self._proxy.host_key_alias,
                user_known_hosts_file=self._proxy.user_known_hosts_file,
                connect_timeout=connect_timeout,
                command_timeout=command_timeout,
            )
        else:
            raise ValueError("Either profile_name or (hostname, username) required")

    # ── Public introspection ──────────────────────

    @property
    def _mounts(self) -> tuple[MountConfig, ...]:
        if self._explicit_mounts is not None:
            return self._explicit_mounts
        if not self._profile_name:
            return ()
        profile = ConfigManager().get_profile(self._profile_name)
        return tuple(profile.mounts) if profile is not None else ()

    @property
    def scheduler_key(self) -> str:
        """Return the V5 transport axis for this client.

        ``"local"`` when no profile is bound (legacy direct-hostname
        tests) or ``f"ssh:{profile_name}"`` otherwise. Exposed publicly
        so callers (Web routers, poller, etc.) don't reach into
        ``_profile_name`` to build target_refs / scheduler_keys.
        """
        if self._profile_name is None:
            return "local"
        return f"ssh:{self._profile_name}"

    # ── Connection spec (for the pool factory) ────

    @property
    def connection_spec(self) -> SlurmSSHClientSpec:
        """Return the immutable connection spec for cloning this client.

        The sweep pool uses this spec to mint per-cell client clones off
        the shared singleton template without copying any live paramiko
        / SFTP state. Reading the spec does NOT touch the wire, so it is
        safe to call without holding ``_io_lock``.
        """
        return SlurmSSHClientSpec(
            profile_name=self._profile_name,
            hostname=self._hostname,
            username=self._username,
            key_filename=self._key_filename,
            port=self._port,
            mounts=self._mounts,
            proxy_jump=self._proxy.proxy_jump,
            proxy_command=self._proxy.proxy_command,
            host_key_alias=self._proxy.host_key_alias,
            user_known_hosts_file=self._proxy.user_known_hosts_file,
            connect_timeout=self._connect_timeout,
            command_timeout=self._command_timeout,
        )

    @property
    def long_command_timeout(self) -> float:
        """Timeout for a remote command expected to stay silent for minutes."""
        return self._client.connection.long_command_timeout

    @classmethod
    def from_spec(
        cls,
        spec: SlurmSSHClientSpec,
        *,
        callbacks: Sequence[Callback] | None = None,
        submission_source: str = "web",
    ) -> SlurmSSHClient:
        """Create a fresh client from a connection spec.

        The returned client is NOT connected; it connects lazily on first
        SSH I/O (via ``_ensure_connected``). Used by the pool factory to
        mint per-lease client clones off the singleton template without
        copying any live paramiko / SFTP state.

        ``callbacks`` are attached on construction so the pool's chosen
        callback list propagates into each cloned client's ``run`` path.

        ``submission_source`` is carried through from the pool's origin
        tag so per-cell sweep jobs record the correct transport origin
        in the ``jobs.submission_source`` column.
        """
        # NOTE: ``profile_name`` is intentionally NOT forwarded into the
        # clone's constructor — setting ``profile_name`` there triggers
        # the full ``ConfigManager`` + ``~/.ssh/config`` resolution path,
        # which would re-parse the profile on every pooled lease (and
        # fail in test environments that stub out the ConfigManager).
        # The spec already captures the fully-resolved connection params,
        # so we use the direct-hostname branch and then manually bind
        # ``_profile_name`` so ``scheduler_key`` / completion recording
        # target the correct SSH axis.
        client = cls(
            hostname=spec.hostname,
            username=spec.username,
            key_filename=spec.key_filename,
            port=spec.port,
            proxy_jump=spec.proxy_jump,
            proxy_command=spec.proxy_command,
            host_key_alias=spec.host_key_alias,
            user_known_hosts_file=spec.user_known_hosts_file,
            connect_timeout=spec.connect_timeout,
            command_timeout=spec.command_timeout,
            mounts=list(spec.mounts) if spec.mounts else None,
            callbacks=callbacks,
            submission_source=submission_source,
        )
        client._profile_name = spec.profile_name
        # Rebind the profile on the inner SSH adapter so account secret
        # behaviour is enabled for pooled sweep clones (the ctor above ran the
        # direct-hostname branch with ``profile_name=None`` to avoid the
        # ConfigManager re-parse). The secret file path itself is account
        # scoped; the profile name here only flips secret behaviour on.
        client._client.bind_profile_name(spec.profile_name)
        return client

    @property
    def is_connected(self) -> bool:
        """Return True when the underlying paramiko session is live.

        Used by the sweep pool to decide whether a released client is
        safe to return to the free queue or should be discarded. Never
        raises — any transport-level error is treated as "not connected".
        """
        try:
            ssh = self._client.connection.ssh_client
            if ssh is None:
                return False
            transport = ssh.get_transport()
            return bool(transport is not None and transport.is_active())
        except Exception:  # noqa: BLE001
            # Connection-state probe: any failure is observably "down".
            return False

    def _set_keepalive(self) -> None:
        ssh = self._client.connection.ssh_client
        if ssh is not None:
            transport = ssh.get_transport()
            if transport:
                transport.set_keepalive(30)

    def connect(self) -> bool:
        with self._io_lock:
            result = self._client.connect()
            if result:
                self._set_keepalive()
            return result

    def disconnect(self) -> None:
        with self._io_lock:
            self._client.disconnect()

    def _ensure_connected(self) -> None:
        """Connect (or reconnect) the SSH session if needed.

        Three states:

        1. ``ssh_client is None`` — client was never connected. Happens
           for every client built by
           :func:`srunx.transport.registry._build_ssh_handle` (CLI
           scope, MCP tool handlers, tests). Log as "connecting" —
           calling this a "reconnect" would be misleading.
        2. ``transport`` absent or inactive — the session was open but
           dropped (idle timeout, network blip). Log as "reconnecting".
        3. Transport active — no-op.

        Safe to call from inside another ``_io_lock`` region because the
        lock is reentrant. Callers that invoke SSH I/O directly on
        ``self._client`` must wrap both ``_ensure_connected`` and the
        subsequent call in a single ``with self._io_lock`` block so that
        a competing thread cannot swap the paramiko session between the
        check and the use.
        """
        with self._io_lock:
            ssh = self._client.connection.ssh_client
            if ssh is None:
                logger.debug("SSH client connecting for the first time")
                if not self._client.connect():
                    raise SSHConnectError(
                        f"SSH connection failed: {self._connect_error()}"
                    )
                self._set_keepalive()
                return

            transport = ssh.get_transport()
            if transport is not None and transport.is_active():
                return  # happy path — connection already up

            logger.warning("SSH connection lost, reconnecting...")
            self._client.disconnect()
            if not self._client.connect():
                raise SSHConnectError(
                    f"SSH reconnection failed: {self._connect_error()}"
                )
            self._set_keepalive()
            logger.info("SSH reconnection successful")

    def _connect_error(self) -> str:
        cause = self._client.connection._last_error
        return f"{type(cause).__name__}: {cause}" if cause else "unknown error"

    def __enter__(self) -> SlurmSSHClient:
        self.connect()
        return self

    def __exit__(self, *args: object) -> None:
        self.disconnect()

    # ── Job query surface (delegated to _ssh_queries) ─────

    def list_jobs(self, user: str | None = None) -> list[dict[str, Any]]:
        return _list_jobs_impl(self, user)

    def queue_by_ids(
        self, job_ids: list[str], *, strict: bool = False
    ) -> dict[str, JobSnapshot]:
        return _queue_by_ids_impl(self, job_ids, strict=strict)

    def get_job(self, job_id: str) -> dict[str, Any]:
        return _get_job(self, job_id)

    # ── Legacy aliases retained for pre-Protocol callers ──

    def cancel_job(self, job_id: str) -> None:
        """Cancel a SLURM job: the same as :meth:`cancel`.

        Legacy alias retained for pre-Protocol callers
        (``web.routers.jobs`` / ``web.routers.workflows``). New code
        should call :meth:`cancel`.
        """
        self.cancel(job_id)

    def submit_job(
        self,
        script_content: str,
        job_name: str | None = None,
        dependency: str | None = None,
        *,
        job_env_vars: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Submit a job via sbatch. Returns job info dict.

        Legacy alias retained for pre-Protocol callers
        (``web.routers.jobs`` / ``web.routers.workflows`` /
        ``web.routers.templates``). New code should call :meth:`submit`
        with a :class:`~srunx.domain.Job` instance. This alias will
        remain until those routers migrate to the Protocol surface.

        ``job_env_vars`` carries job-level environment overrides to the
        remote ``sbatch`` export prefix (env is no longer baked into the
        rendered script body), so callers that build a ``JobEnvironment``
        must forward its ``env_vars`` here or those variables are dropped.
        """
        with self._io_lock:
            self._ensure_connected()
            result = self._client.slurm.submit_sbatch_job(
                script_content,
                job_name=job_name,
                dependency=dependency,
                job_env_vars=job_env_vars,
            )
        if result is None:
            raise RuntimeError("sbatch submission failed")
        return {
            "name": result.name or job_name or "job",
            "job_id": result.job_id or None,
            "status": "PENDING",
            "depends_on": [],
            "command": [],
            "resources": {},
        }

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
        """Submit a script already present on the remote cluster.

        Used by the CLI's in-place execution path (mount-resident
        ShellJob after rsync). Distinct from :meth:`submit_job` —
        which ships a fresh ``script_content`` to ``/tmp/srunx/`` —
        because here the script is user-managed under a synced mount
        and must be executed verbatim without tmp-copy or
        ``-o`` auto-override.

        Records the submission to the state DB and fires the
        ``on_job_submitted`` callbacks just like :meth:`submit`, so
        Notification watches and ``srunx history`` see the job. Codex
        blocker #2 on PR #134 — the previous implementation skipped
        both, leaving in-place submissions invisible to the rest of
        the system.

        ``callbacks_job`` is the in-memory :class:`ShellJob` /
        :class:`Job` to record + callback against. When ``None`` we
        fall back to a synthesised :class:`ShellJob` so the legacy
        ``dict``-returning call sites keep working, but new callers
        should pass the real instance so the DB row carries the
        full job metadata.
        """
        from srunx.domain import JobStatus, ShellJob

        # Job-level env rides on the real job instance (``callbacks_job``); the
        # SSH adapter realizes it as the remote export prefix + ``--export=ALL``.
        # ISP — no env param on the JobOperations surface. Legacy callers that
        # pass no job (``callbacks_job is None``) carry no job-level env.
        job_env_vars = (
            callbacks_job.environment.env_vars if callbacks_job is not None else None
        )
        with self._io_lock:
            try:
                self._ensure_connected()
            except RuntimeError as exc:
                # Nothing was sent, so no job exists: a confirmed rejection.
                raise SbatchRejectedError(f"cannot submit: {exc}") from exc
            # Checked variant: raises SbatchRejectedError / SbatchIndeterminateError
            # (both RuntimeError) so callers can tell "no job" from "maybe a job".
            result = self._client.slurm.submit_remote_sbatch_file_checked(
                remote_path,
                submit_cwd=submit_cwd,
                job_name=job_name,
                dependency=dependency,
                extra_sbatch_args=extra_sbatch_args,
                job_env_vars=job_env_vars,
                script_args=list(getattr(callbacks_job, "script_args", None) or ()),
            )
        if not result.job_id:
            raise SbatchIndeterminateError(
                "remote sbatch submission failed: no job id returned"
            )
        job_id = result.job_id

        # Bind the result to a Job-shaped object so DB recording +
        # callbacks have a real object to pass around. When the caller
        # supplied one we mutate it in place (the CLI uses the returned
        # job_id + status downstream); otherwise we synthesise a thin
        # ShellJob.
        if callbacks_job is None:
            callbacks_job = ShellJob(
                name=result.name or job_name or "job",
                script_path=remote_path,
            )
        callbacks_job.job_id = job_id
        callbacks_job.status = JobStatus.PENDING
        if isinstance(callbacks_job, ShellJob):
            callbacks_job.script_path = remote_path

        # Record to DB so `srunx history` / poller pick it up. Mirrors
        # :meth:`submit` step 3.
        if self._profile_name is not None:
            self._record_job_submission(
                callbacks_job,
                workflow_name=None,
                workflow_run_id=None,
                transport_type="ssh",
                profile_name=self._profile_name,
                scheduler_key=f"ssh:{self._profile_name}",
                submission_source=self.submission_source,
                metadata=metadata,
            )
        else:
            self._record_job_submission(
                callbacks_job,
                workflow_name=None,
                workflow_run_id=None,
                metadata=metadata,
            )

        # Fire on_job_submitted callbacks. Mirrors :meth:`submit` step 4.
        for callback in self.callbacks:
            try:
                callback.on_job_submitted(callbacks_job)
            except Exception as exc:  # noqa: BLE001
                # Callback failures must not abort submission — the
                # job is already in SLURM. Mirror :meth:`run` policy.
                logger.warning(
                    f"on_job_submitted callback failed for job "
                    f"{callbacks_job.name}: {exc}"
                )

        return callbacks_job

    def _log_runners(self) -> tuple[RunCmd, RunCmd]:
        """``(run, slow_run)``: argv runners for the log lookup and reads.

        Both go through :meth:`run_slurm_command`. Each command holds
        ``_io_lock`` for as long as it runs (a slow ``find`` included), so
        other calls on this adapter, such as a Web status poll, wait for that
        command; the lock is released between commands. ``run`` makes the
        scontrol / squeue / sacct lookups, so it drops the login profile's
        ``SQUEUE_*`` / ``SACCT_*`` variables, which could hide the job's
        record (#296); it also runs the ``$HOME`` lookup and tail reads, which
        a read-only such variable fails too. ``slow_run`` has :attr:`long_command_timeout` for the
        ``find`` searches and unbounded reads, which can stay silent for
        minutes. An SSH failure is raised as a :class:`TransportError`, which
        ends the lookup: a dropped connection is not a missing log.
        """

        def runner(timeout: float | None, unset: Sequence[str]) -> RunCmd:
            def run(argv: Sequence[str]) -> tuple[str, str, int]:
                with ssh_transport_errors():
                    return self.run_slurm_command(
                        shlex.join(argv), timeout=timeout, unset_env_prefixes=unset
                    )

            return run

        return runner(None, QUERY_ENV_PREFIXES), runner(self.long_command_timeout, ())

    def get_job_output(
        self,
        job_id: str,
        job_name: str | None = None,
        stdout_offset: int = 0,
        stderr_offset: int = 0,
        last_n: int | None = None,
    ) -> tuple[str, str, int, int]:
        """Get job stdout/stderr log contents from remote.

        Returns ``(stdout, stderr, new_stdout_offset, new_stderr_offset)``;
        the offsets are the file sizes measured for the read. The log is found
        by :func:`srunx.slurm.logs.read_job_logs` (scontrol, squeue, sacct,
        WorkDir, then ``$SLURM_LOG_DIR`` and ``~`` three levels deep).

        ``last_n`` is the initial-read optimization: when both offsets
        are 0 and ``last_n`` is set, only the last N lines (at most 16 MiB)
        are transferred and the returned offsets point at end-of-file. This
        avoids shipping a multi-GB log across SSH when the user only wants
        the tail. A call with an offset above 0 reuses the location found by
        the previous call for this job.

        Raises:
            LogNotFoundError: No log path could be found.
            LogUnreadableError: A path is known but no stream could be read
                (job still pending, permission denied).
            TransportError: The cluster could not be asked.
        """
        chunk = self._read_job_logs(
            job_id, job_name, stdout_offset, stderr_offset, last_n
        )
        return chunk.stdout, chunk.stderr, chunk.stdout_offset, chunk.stderr_offset

    def _read_job_logs(
        self,
        job_id: str,
        job_name: str | None,
        stdout_offset: int,
        stderr_offset: int,
        last_n: int | None,
    ) -> JobLogChunk:
        run, slow_run = self._log_runners()
        return read_job_logs(
            job_id,
            run,
            local=False,
            job_name=job_name,
            search_dirs=default_search_dirs("ssh"),
            find_run_cmd=slow_run,
            read_run_cmd=slow_run,
            stdout_offset=stdout_offset,
            stderr_offset=stderr_offset,
            last_n=last_n,
            cache=self._log_locations,
        )

    def get_job_status(self, job_id: str) -> str:
        """Get job status string.

        Legacy alias retained for callers that want just the raw SLURM
        state string (``mcp`` and the client's own
        :meth:`_monitor_until_terminal` loop). New code should call
        :meth:`status` which returns a full :class:`BaseJob` snapshot
        conforming to
        :class:`~srunx.slurm.protocols.JobOperations`.
        """
        with self._io_lock:
            self._ensure_connected()
            return self._client.slurm.get_job_status(str(job_id))

    def run_slurm_command(
        self,
        cmd: str,
        *,
        timeout: float | None = None,
        unset_env_prefixes: Sequence[str] = (),
    ) -> tuple[str, str, int]:
        """Run *cmd* in the remote SLURM environment; returns (stdout, stderr, exit code).

        Unlike the query helpers this never raises on a non-zero exit, so a
        caller that must tell "the command failed" from "no rows" (snapshot
        prune) can judge the exit code itself. ``timeout`` overrides the
        cluster's command timeout (see :attr:`long_command_timeout`).
        Variables named with one of ``unset_env_prefixes`` are unset after the
        login files, before *cmd*; one that cannot be unset (read-only) ends
        the command with exit 1 before *cmd* runs. The environment setup, that
        loop and *cmd* are joined with ``&&``, so a failed setup step stops the
        first command of *cmd*; a *cmd* chaining its own steps with ``;``
        should group them (``{ a; b; }``) to have all of them stopped.

        Raises:
            TransportError: The command could not be run (connection lost,
                authentication refused, timed out); paramiko and socket errors
                are raised as its subclasses (see ``ssh_transport_errors``).
        """
        with ssh_transport_errors(), self._io_lock:
            self._ensure_connected()
            slurm = self._client.slurm
            # execute_slurm_command only rewrites a command that *starts with* a
            # SLURM binary; a chained command gets the discovered directory on
            # PATH instead. ``&&`` keeps *cmd* in the setup's chain (#300);
            # ``|| true`` keeps a read-only PATH from stopping it, as before.
            if slurm.slurm_path:
                path = shlex.quote(slurm.slurm_path)
                cmd = f'{{ export PATH={path}:"$PATH" || true; }} && {cmd}'
            options: dict[str, Any] = {}
            if unset_env_prefixes:
                options["unset_env_prefixes"] = tuple(unset_env_prefixes)
            return slurm.execute_slurm_command(cmd, **options, timeout=timeout)

    def get_job_output_detailed(
        self,
        job_id: int | str,
        job_name: str | None = None,
        skip_content: bool = False,
    ) -> dict[str, str | list[str] | None]:
        """Return log-file metadata (and optionally content) for ``job_id``.

        Signature + return shape match :meth:`srunx.slurm.local.Slurm.get_job_output_detailed`
        so ``SSHWorkflowJobExecutor`` satisfies
        :class:`WorkflowJobExecutor` transparently. Built on the same lookup
        as :meth:`get_job_output` (see :func:`srunx.slurm.logs.job_log_details`).

        ``skip_content=True`` suppresses file content reads so callers that
        only want the primary-log path pay only the lookup.
        """
        run, slow_run = self._log_runners()
        return job_log_details(
            str(job_id),
            run,
            local=False,
            job_name=job_name,
            search_dirs=default_search_dirs("ssh"),
            find_run_cmd=slow_run,
            read_run_cmd=slow_run,
            skip_content=skip_content,
        )

    # ── JobOperations surface ────────────────
    #
    # These methods align SlurmSSHClient with
    # :class:`srunx.slurm.protocols.JobOperations` so the Web UI,
    # MCP, and (future) top-level CLI can all drive a remote SLURM via
    # the same 5 entry points they use for the local ``Slurm`` client.
    # The existing ``submit_job`` / ``cancel_job`` / ``get_job_status`` /
    # ``list_jobs`` / ``get_job_output`` methods are intentionally kept as
    # backwards-compatible aliases so callers that haven't migrated yet
    # stay working.

    def submit(
        self,
        job: RunnableJobType,
        *,
        submission_context: SubmissionRenderContext | None = None,
        inject_job_name: bool = True,
        extra_sbatch_args: list[str] | None = None,
    ) -> RunnableJobType:
        """Submit *job* over SSH and return it with ``job_id`` populated.

        Renders the SLURM script locally (Jinja), uploads it via sftp,
        invokes ``sbatch`` on the remote, mutates *job* in place to set
        ``job_id`` and ``status = PENDING``, and returns the same object.
        See :meth:`run` for the full lifecycle (render + submit + monitor
        + callbacks). This method is submit-only; it does not block on
        SLURM state transitions.

        ``submission_context`` (when provided) applies mount-aware
        :func:`normalize_job_for_submission` before rendering so absolute
        local ``work_dir`` / ``log_dir`` paths get rewritten to the
        profile's remote mount root. Passing ``None`` preserves the
        pre-Bug-6 behaviour of rendering the job verbatim.

        Records the submission in the state DB with the
        (``transport_type='ssh'``, ``profile_name=<this client's
        profile>``, ``scheduler_key='ssh:<profile>'``) triple so the
        poller can look the job up under the right transport. DB writes
        are best-effort and never mask an sbatch success.

        ``extra_sbatch_args`` are forwarded to
        ``submit_sbatch_job`` verbatim (TEMP_UPLOAD path).
        """
        import tempfile as _tempfile

        import paramiko

        from srunx.common.exceptions import (
            SubmissionError,
            TransportAuthError,
            TransportConnectionError,
            TransportTimeoutError,
        )
        from srunx.domain import (
            Job,
            JobStatus,
            ShellJob,
        )
        from srunx.runtime.rendering import (
            normalize_job_for_submission,
            render_job_script,
            render_shell_job_script,
        )
        from srunx.runtime.templates import get_template_path

        # Apply mount-aware path translation before we inspect the job's
        # type for template resolution. ``normalize_job_for_submission``
        # returns a ``model_copy`` when a rewrite is needed, so we rebind
        # ``job`` and use the normalized instance for rendering + DB
        # recording. See :meth:`run` for the mirror call-site.
        job = normalize_job_for_submission(job, submission_context)

        if isinstance(job, Job):
            template_path = job.template if job.template else get_template_path("base")
        elif isinstance(job, ShellJob):
            template_path = None
        else:
            raise ValueError(f"Unsupported job type: {type(job).__name__}")

        with _tempfile.TemporaryDirectory() as tmpdir:
            if isinstance(job, Job):
                assert template_path is not None  # narrow for mypy
                script_path = render_job_script(
                    template_path,
                    job,
                    output_dir=tmpdir,
                    extra_sbatch_args=extra_sbatch_args,
                )
            else:  # ShellJob — narrowed by the elif above
                script_path = render_shell_job_script(job.script_path, job, tmpdir)
            with open(script_path, encoding="utf-8") as f:
                script_content = f.read()

        try:
            with self._io_lock:
                self._ensure_connected()
                # Job-level env rides on ``job.environment`` (ISP — no env
                # params on the JobOperations.submit protocol); the SSH adapter
                # realizes it as the remote export prefix + ``--export=ALL``.
                #
                # ``inject_job_name=False`` (CLI positional script with no
                # explicit ``-J``) suppresses the ``--job-name`` command-line
                # flag so the script's own ``#SBATCH --job-name`` — already
                # present in ``script_content`` — is not overridden. The
                # resolved logical name still travels on ``job.name`` for the
                # DB record + callbacks fired below.
                result = self._client.slurm.submit_sbatch_job(
                    script_content,
                    job_name=job.name if inject_job_name else None,
                    job_env_vars=job.environment.env_vars,
                    extra_sbatch_args=extra_sbatch_args,
                    script_args=list(getattr(job, "script_args", None) or ()),
                )
        except paramiko.AuthenticationException as exc:
            raise TransportAuthError(f"SSH authentication failed: {exc}") from exc
        except TimeoutError as exc:
            raise TransportTimeoutError(f"SSH timed out: {exc}") from exc
        except (paramiko.SSHException, OSError) as exc:
            raise TransportConnectionError(f"SSH connection failed: {exc}") from exc

        if result is None or not result.job_id:
            raise SubmissionError(f"sbatch rejected submission for job '{job.name}'")

        job.job_id = result.job_id
        job.status = JobStatus.PENDING

        # Record submission with SSH transport metadata. The client
        # carries its ``submission_source`` as mutable state set by the
        # transport registry (``_build_ssh_handle``) — the Web path
        # leaves the default ``'web'``, the CLI wrapper passes
        # ``'cli'``, MCP passes ``'mcp'``. This avoids widening the
        # JobOperations signature with a kwarg that would
        # break every existing Protocol implementor.
        if self._profile_name is not None:
            self._record_job_submission(
                job,
                workflow_name=None,
                workflow_run_id=None,
                transport_type="ssh",
                profile_name=self._profile_name,
                scheduler_key=f"ssh:{self._profile_name}",
                submission_source=self.submission_source,
            )

        return job

    def cancel(self, job_id: str) -> None:
        """Cancel *job_id* on the remote cluster: :meth:`cancel_many` for one id.

        Raises ``ValueError`` for an id scancel cannot take (before any remote
        call); :class:`~srunx.common.exceptions.JobNotFoundError`,
        ``JobAlreadyTerminalError``, ``JobCancelRefusedError`` or
        ``SchedulerUnavailableError`` when scancel did not confirm the cancel
        (:func:`~srunx.slurm.scancel.raise_unless_cancelled`);
        :class:`TransportError` subclasses for SSH-layer failures.
        """
        raise_unless_cancelled(self.cancel_many([job_id]).outcomes[0])

    def cancel_many(
        self,
        job_ids: Sequence[str],
        *,
        name: str | None = None,
        state: str | None = None,
    ) -> ScancelResult:
        """Cancel *job_ids* (and/or the remote user's jobs matching the filters).

        One remote ``scancel -v`` with ``SCANCEL_*`` unset by the shared
        unset loop, followed by a completion marker
        (:func:`~srunx.slurm.scancel.remote_scancel_command`); setup, loop and
        scancel are joined with ``&&``, so a failed setup step or a read-only
        ``SCANCEL_*`` variable stops scancel and every id is ``unknown`` (the
        latter also sets ``not_run``, naming the variable). Filters carry
        ``--user=<uid>`` where the uid is read with ``id -u`` first (a failure
        there cancels nothing and raises :class:`RemoteCommandError`). One
        remote ``SLURM_CLUSTERS`` cluster is kept; when it names several, the
        remote shell does not run scancel and :class:`AmbiguousClustersError`
        is raised. scancel's answer never raises: each id's outcome is in the
        result. SSH-layer failures raise :class:`TransportError` subclasses,
        like :meth:`cancel`.
        """
        import paramiko

        from srunx.common.exceptions import (
            AmbiguousClustersError,
            RemoteCommandError,
            TransportAuthError,
            TransportConnectionError,
            TransportTimeoutError,
        )

        ids = [validate_scancel_job_id(j) for j in job_ids]
        try:
            user = None
            if name is not None or state is not None:
                uid_out, uid_err, uid_code = self.run_slurm_command(UID_COMMAND)
                try:
                    if uid_code != 0:
                        raise ValueError(uid_err.strip() or f"exit {uid_code}")
                    user = parse_uid(uid_out)
                except ValueError as exc:
                    raise RemoteCommandError(
                        f"Could not read the remote uid: {exc}"
                    ) from exc
            argv = scancel_argv(ids, name=name, state=state, user=user)
            stdout, stderr, code = self.run_slurm_command(
                remote_scancel_command(argv), unset_env_prefixes=SCANCEL_ENV_PREFIXES
            )
        except paramiko.AuthenticationException as exc:
            raise TransportAuthError(f"SSH authentication failed: {exc}") from exc
        except TimeoutError as exc:
            raise TransportTimeoutError(f"SSH timed out: {exc}") from exc
        except paramiko.SSHException as exc:
            raise TransportConnectionError(f"SSH connection failed: {exc}") from exc
        if parse_scancel_refusal(stdout) == "SLURM_CLUSTERS":
            raise AmbiguousClustersError()
        # The marker is printed only once scancel has returned; without it the
        # remote side may have stopped between "Terminating" and the kill, or
        # before scancel started.
        scancel_exit = parse_scancel_exit(stdout)
        if scancel_exit is None and (variable := failed_unset_variable(stderr)):
            not_run = (
                f"scancel did not run: {variable} is read-only in the cluster's "
                "login environment, so srunx cannot unset it; remove the "
                "readonly setting from the login files"
            )
            unknown = [CancelOutcome(j, "unknown", not_run) for j in ids]
            return ScancelResult(
                unknown, code, stderr, completed=False, not_run=not_run
            )
        completed = scancel_exit is not None
        returncode = scancel_exit if scancel_exit is not None else code
        outcomes = classify_scancel(ids, returncode, stderr, completed=completed)
        return ScancelResult(outcomes, returncode, stderr, completed=completed)

    def status(self, job_id: str) -> BaseJob:
        """Return a snapshot :class:`BaseJob` for *job_id*.

        Uses :meth:`queue_by_ids` (already Protocol-compliant) so both
        active and terminal jobs resolve through the same code path as
        the notification poller. Raises
        :class:`~srunx.common.exceptions.JobNotFoundError` when SLURM has no record
        of ``job_id``.

        The returned :class:`BaseJob` is a static snapshot — per the
        :class:`JobOperations.status` contract it must NOT
        trigger a lazy ``sacct`` refresh on ``.status`` access (a local
        ``sacct`` probe against an SSH-only job id would either miss
        entirely or return a misleading result). ``_last_refresh`` is
        parked in the far future so ``BaseJob.status`` observes the
        snapshot verbatim.
        """
        import time as _time

        from srunx.common.exceptions import JobNotFoundError
        from srunx.domain import BaseJob, JobStatus

        job_id = normalize_job_id(job_id)
        info_map = self.queue_by_ids([job_id])
        info = info_map.get(job_id)
        if info is None:
            raise JobNotFoundError(f"Job {job_id} not found on remote cluster")

        try:
            status_enum = JobStatus(info.status)
        except ValueError:
            status_enum = JobStatus.UNKNOWN

        # Only pass the name when SLURM told us: the BaseJob default stands in
        # otherwise (never a made-up ``job_<id>``).
        job = BaseJob(
            **({"name": info.name} if info.name else {}),
            job_id=job_id,
            nodelist=info.nodelist,
        )
        job.status = status_enum
        # Park the lazy-refresh clock far in the future so ``.status``
        # access never triggers a local ``sacct`` subprocess for an SSH
        # job id. See :class:`JobOperations.status` contract.
        job._last_refresh = _time.time() + 10**9
        return job

    def queue(self, user: str | None = None, me: bool = False) -> list[BaseJob]:
        """List *active* jobs (all users by default).

        Adapts :func:`srunx.slurm.clients._ssh_queries.list_active_jobs`
        (squeue only, no sacct merge) into Pydantic :class:`BaseJob`
        objects so the return type matches
        :class:`~srunx.slurm.protocols.JobOperations.queue` and the CLI
        ``srunx squeue`` output matches native SLURM ``squeue``
        semantics (active jobs only — finished jobs are the domain of
        ``srunx history``).

        ``user=None`` shows **all users' jobs**, matching native
        ``squeue`` and the local :meth:`~srunx.slurm.local.Slurm.queue`.
        Pass a username explicitly (e.g. from ``-u`` / ``--user``) to
        filter to that user. Pass ``me=True`` for native ``squeue --me``.
        """
        from srunx.domain import BaseJob, JobStatus

        raw_entries, _ = _list_active_jobs_impl(self, user=user, me=me)
        out: list[BaseJob] = []
        for entry in raw_entries:
            status_str = str(entry.get("status", "UNKNOWN"))
            try:
                status_enum = JobStatus(status_str)
            except ValueError:
                status_enum = JobStatus.UNKNOWN
            job_id_val = str(entry["job_id"]) if entry.get("job_id") else None
            job = BaseJob(
                name=str(entry.get("name", "job")),
                job_id=job_id_val,
                partition=entry.get("partition"),
                user=entry.get("user"),
                nodes=entry.get("nodes"),
                cpus=entry.get("cpus"),
                gpus=entry.get("gpus"),
                nodelist=entry.get("nodelist") or None,
                requested_nodelist=entry.get("requested_nodelist") or None,
                elapsed_time=entry.get("elapsed_time"),
                time_limit=entry.get("time_limit"),
            )
            job.status = status_enum
            out.append(job)
        return out

    def tail_log_incremental(
        self,
        job_id: str,
        stdout_offset: int = 0,
        stderr_offset: int = 0,
        last_n: int | None = None,
        job_name: str | None = None,
    ) -> LogChunk:
        """Return new log content since the given byte offsets.

        Same read as :meth:`get_job_output`, plus ``restarted`` when a log
        was shorter than its offset and was read again from the start. Pure
        function: no stdout writes, no blocking. Callers that want
        ``tail -f`` semantics poll this method in a loop.

        ``last_n`` honours the Protocol hint (applied when both offsets are
        0, so a ``tail -f -n N`` kicks off with only the tail of a large log
        on the wire). ``job_name`` is used by the filename-pattern fallback.
        Raises ``LogNotFoundError`` / ``LogUnreadableError`` like
        :meth:`get_job_output`; SSH failures are ``TransportError`` subclasses.
        """
        from srunx.slurm.protocols import LogChunk

        chunk = self._read_job_logs(
            normalize_job_id(job_id), job_name, stdout_offset, stderr_offset, last_n
        )
        return LogChunk(
            stdout=chunk.stdout,
            stderr=chunk.stderr,
            stdout_offset=chunk.stdout_offset,
            stderr_offset=chunk.stderr_offset,
            restarted=chunk.restarted,
        )

    # ── Workflow executor surface ────────────────

    def run(
        self,
        job: RunnableJobType,
        *,
        workflow_name: str | None = None,
        workflow_run_id: int | None = None,
        submission_context: SubmissionRenderContext | None = None,
        control: RunControl | None = None,
    ) -> RunnableJobType:
        """Submit *job* over SSH and block until it reaches a terminal status.

        Mirrors :meth:`srunx.slurm.local.Slurm.run` on the sweep/web path:

        1. If ``submission_context`` is provided, apply mount-aware
           :func:`normalize_job_for_submission` so absolute local
           ``work_dir`` / ``log_dir`` paths are rewritten to the remote
           ``mount.remote`` equivalent (and a missing ``work_dir`` falls
           back to ``context.default_work_dir``). When
           ``submission_context`` is ``None`` the job is rendered verbatim
           — preserves pre-Batch-2a behaviour for callers that haven't
           plumbed a context through yet.
        2. Render the SLURM script locally from the job's template
           (``job.template`` → default template), using
           :func:`render_job_script` so ``Job.srun_args`` / ``Job.launch_prefix``
           fallbacks apply consistently.
        3. Submit the rendered content via ``submit_sbatch_job`` (the SSH
           client writes it to a remote temp path before ``sbatch``).
        4. Record the submission in the state DB (best-effort, mirrors
           ``Slurm.submit``'s ``record_submission_from_job`` call).
        5. Fire ``on_job_submitted`` callbacks.
        6. Poll the remote status until terminal, then fire the matching
           ``on_job_completed`` / ``on_job_failed`` / ``on_job_cancelled``
           callback and return the updated job. Raises :class:`RuntimeError`
           on terminal failure so the workflow runner's retry / failure
           path triggers identically to the local ``Slurm`` executor. A
           monitor that stops before a terminal state raises
           :class:`~srunx.common.exceptions.JobOutcomeUnknownError`
           instead, which the runner never retries (#291).

        IN_PLACE submission (skip the temp upload, run the user's
        mount-resident script verbatim) is gated on
        ``submission_context.allow_in_place`` so callers that do NOT
        hold the per-(profile, mount) sync lock cannot race a
        concurrent rsync. CLI workflow runs flip the flag inside
        :func:`srunx.cli.workflow.mounts._hold_workflow_mounts`; Web /
        MCP paths leave it ``False`` and keep the safe temp-upload
        behaviour. Closes Codex blocker #3 on PR #141.

        With a ``control`` the render, ``sbatch``, DB record and
        ``control.record_submitted`` run under ``control.submission()``
        (nothing is submitted once the run is cancelled), and the monitor
        loop raises :class:`~srunx.runtime.workflow.control.WorkflowCancelled`
        within one poll interval of a cancel. ``None`` keeps the behaviour
        above unchanged.

        :class:`~srunx.slurm.ssh_executor.SSHWorkflowJobExecutor` runs the
        same three phases (:meth:`_submit_for_run`, the status polls,
        :meth:`_finish_run`) but checks a pooled client out per remote
        operation instead of calling this method.
        """
        submitted = self._submit_for_run(
            job,
            workflow_name=workflow_name,
            workflow_run_id=workflow_run_id,
            submission_context=submission_context,
            control=control,
        )
        self._announce_submitted(submitted.job)
        terminal_status = (
            self._monitor_until_terminal(submitted.job_id)
            if control is None
            else self._monitor_until_terminal(submitted.job_id, control=control)
        )
        return self._finish_run(submitted, terminal_status)

    def _submit_for_run(
        self,
        job: RunnableJobType,
        *,
        workflow_name: str | None = None,
        workflow_run_id: int | None = None,
        submission_context: SubmissionRenderContext | None = None,
        control: RunControl | None = None,
    ) -> _SubmittedRun:
        """Steps 0-3 of :meth:`run`: render, ``sbatch``, DB record.

        The ``on_job_submitted`` callbacks are left to
        :meth:`_announce_submitted` so a caller can return the client to
        its pool first (a Slack callback may block on HTTP).
        """
        allow_in_place = (
            submission_context.allow_in_place
            if submission_context is not None
            else False
        )
        # Inline imports keep the module import cost flat and mirror the
        # pattern used in ``srunx.slurm.local.Slurm`` (e.g. ``record_submission_from_job``).
        from srunx.domain import (
            Job,
            JobStatus,
            ShellJob,
        )
        from srunx.runtime.rendering import (
            normalize_job_for_submission,
            render_job_script,
            render_shell_job_script,
        )
        from srunx.runtime.templates import get_template_path

        # --- 0. Mount-aware path normalization (no-op when context is None). ---
        # ``normalize_job_for_submission`` returns a ``model_copy`` when any
        # path needs rewriting, so the normalized copy is only safe to use
        # for rendering/submission; we must propagate the terminal status
        # and ``job_id`` back to the caller's original instance at the end
        # of :meth:`run`, otherwise ``WorkflowRunner``'s ``all_jobs`` check
        # sees the untouched PENDING status and declares the cell
        # incomplete even when SLURM reported COMPLETED.
        original_job = job
        job = normalize_job_for_submission(job, submission_context)

        # Resolve the template path once, honouring the Job-level override
        # if present. ``get_template_path("base")`` returns the packaged
        # default — same source of truth ``Slurm._get_default_template``
        # uses so rendered output is bit-identical to the local path.
        if isinstance(job, Job):
            template_path = job.template if job.template else get_template_path("base")
        else:
            template_path = None  # ShellJob uses its own script path

        submission_scope = (
            control.submission() if control is not None else contextlib.nullcontext()
        )
        with submission_scope:
            with self._io_lock:
                self._ensure_connected()

                # --- 1. Render script locally + decide IN_PLACE vs TEMP_UPLOAD ---
                #
                # Phase 2 (#135): when the source ShellJob lives under a
                # configured mount AND its rendered bytes equal the source
                # bytes (no Jinja substitution happened), we can skip the
                # temp-upload and run the user-managed file in place via
                # ``submit_remote_sbatch_file``. This preserves the user's
                # ``#SBATCH`` directives and avoids the ``-o`` injection
                # that ``submit_sbatch_job`` does not, but the legacy
                # tempfile path performs.
                import tempfile as _tempfile

                from srunx.runtime.submission_plan import (
                    render_matches_source,
                    resolve_mount_for_path,
                    translate_local_to_remote,
                )

                in_place_remote_path: str | None = None
                in_place_submit_cwd: str | None = None

                with _tempfile.TemporaryDirectory() as tmpdir:
                    if isinstance(job, Job):
                        assert template_path is not None  # narrow for mypy
                        script_path = render_job_script(
                            template_path,
                            job,
                            output_dir=tmpdir,
                        )
                    elif isinstance(job, ShellJob):
                        script_path = render_shell_job_script(
                            job.script_path, job, tmpdir
                        )
                        # IN_PLACE eligibility check — only attempted when
                        # the caller passed ``allow_in_place=True``,
                        # confirming they're holding the per-(profile,
                        # mount) sync lock for the lifetime of this call.
                        # Without that lock a concurrent rsync could swap
                        # the bytes between our render check and the
                        # cluster's sbatch read. Codex blocker #3 on
                        # PR #141.
                        if allow_in_place and self._mounts:
                            source_path: Path | None
                            try:
                                source_path = Path(job.script_path)
                            except (OSError, ValueError):
                                source_path = None
                            if source_path is not None and source_path.exists():
                                # Build a duck-typed "profile" carrying just
                                # the mounts; ``resolve_mount_for_path`` only
                                # reads ``.mounts``.
                                mount = resolve_mount_for_path(
                                    source_path,
                                    _MountsOnly(self._mounts),  # type: ignore[arg-type]
                                )
                                if mount is not None and render_matches_source(
                                    Path(script_path), source_path
                                ):
                                    # Defence-in-depth (#143): when the
                                    # caller declared a locked mount-set,
                                    # refuse IN_PLACE for any mount outside
                                    # it. Sweep mount aggregation should
                                    # already cover every cell; if it
                                    # didn't, a silent race against rsync
                                    # is the worst outcome — fail loud.
                                    # Empty ``locked_mount_names`` keeps
                                    # every pre-#143 caller working
                                    # unchanged.
                                    locked = (
                                        submission_context.locked_mount_names
                                        if submission_context is not None
                                        else ()
                                    )
                                    if locked and mount.name not in locked:
                                        raise RuntimeError(
                                            f"IN_PLACE rejected: ShellJob "
                                            f"'{job.name}' resolves to mount "
                                            f"'{mount.name}' which is not in the "
                                            f"locked mount set {sorted(locked)!r}. "
                                            "This indicates a sweep cell escaped "
                                            "the per-cell mount aggregation; "
                                            "please file an srunx bug."
                                        )
                                    in_place_remote_path = translate_local_to_remote(
                                        source_path, mount
                                    )
                                    # Prefer the script's own directory on
                                    # the remote so relative ``#SBATCH
                                    # --output=`` paths resolve where the
                                    # user expects.
                                    in_place_submit_cwd = translate_local_to_remote(
                                        source_path.parent, mount
                                    )

                    with open(script_path, encoding="utf-8") as f:
                        script_content = f.read()

                # --- 2. Submit via SSH ---
                # Job-level env rides on ``job.environment`` (ISP — no env params
                # on the JobOperations.submit protocol); the SSH adapter realizes
                # it as the remote export prefix + ``--export=ALL``.
                job_env_vars = job.environment.env_vars
                script_args = list(getattr(job, "script_args", None) or ())
                if in_place_remote_path is not None:
                    result = self._client.slurm.submit_remote_sbatch_file(
                        in_place_remote_path,
                        submit_cwd=in_place_submit_cwd,
                        job_name=job.name,
                        job_env_vars=job_env_vars,
                        script_args=script_args,
                    )
                else:
                    result = self._client.slurm.submit_sbatch_job(
                        script_content,
                        job_name=job.name,
                        job_env_vars=job_env_vars,
                        script_args=script_args,
                    )
                if result is None or not result.job_id:
                    raise RuntimeError(f"Failed to submit job '{job.name}' via SSH")
                job_id = result.job_id
                job.job_id = job_id
                job.status = JobStatus.PENDING
                if control is not None:
                    # Recorded first, so a cancel can never miss this job.
                    control.record_submitted(job_id)

            logger.debug(f"Submitted job '{job.name}' via SSH with ID {job_id}")

            # --- 3. Record submission in state DB (best-effort) ---
            # When the client knows which SSH profile it represents, record
            # the true (ssh, profile, scheduler_key) triple so the poller
            # looks the job up under the right transport. When no profile
            # is bound (direct hostname constructor, legacy sweep tests),
            # fall back to the pre-V5 local triple to preserve mock-based
            # test expectations.
            if self._profile_name is not None:
                self._record_job_submission(
                    job,
                    workflow_name=workflow_name,
                    workflow_run_id=workflow_run_id,
                    transport_type="ssh",
                    profile_name=self._profile_name,
                    scheduler_key=f"ssh:{self._profile_name}",
                    submission_source=self.submission_source,
                )
            else:
                self._record_job_submission(
                    job,
                    workflow_name=workflow_name,
                    workflow_run_id=workflow_run_id,
                )

        return _SubmittedRun(original_job=original_job, job=job, job_id=job_id)

    def _announce_submitted(self, job: RunnableJobType) -> None:
        """Step 4 of :meth:`run`: fire ``on_job_submitted`` (no SSH I/O)."""
        for callback in self.callbacks:
            try:
                callback.on_job_submitted(job)
            except Exception as exc:  # noqa: BLE001
                # Callback failures are observability-side only; the
                # job is in SLURM. Mirror :meth:`Slurm.run` behaviour.
                logger.warning(
                    f"on_job_submitted callback failed for job {job.name}: {exc}"
                )

    def _finish_run(
        self, submitted: _SubmittedRun, terminal_status: str
    ) -> RunnableJobType:
        """Steps 5-6 of :meth:`run`: map *terminal_status*, record it, fire
        the terminal callback, raise on a failed job.

        Does no SSH I/O, so it is safe on a client already returned to its
        pool (it reads only the callbacks and scheduler key).
        """
        from srunx.domain import JobStatus

        original_job, job, job_id = (
            submitted.original_job,
            submitted.job,
            submitted.job_id,
        )
        # NOT_FOUND means all three of sacct/squeue/scontrol lost track of
        # the job (typically because MinJobAge expired before we polled on
        # a pyxis cluster where sacct is unreachable). The job almost
        # certainly ran; we just can't prove COMPLETED vs FAILED. Surfacing
        # UNKNOWN is strictly more informative than silent FAILED and lets
        # the sweep runner distinguish "provably failed" from "unknowable".
        if terminal_status == "NOT_FOUND":
            logger.warning(
                f"Job {job_id} ({job.name!r}) disappeared from sacct/squeue/"
                "scontrol before a terminal status could be confirmed; "
                "recording UNKNOWN"
            )
            job.status = JobStatus.UNKNOWN
        elif terminal_status in _FAILED_END_STATES:
            job.status = JobStatus.FAILED
        else:
            try:
                job.status = JobStatus(terminal_status)
            except ValueError:
                logger.warning(
                    f"Job {job_id} ({job.name!r}) returned unrecognised "
                    f"SLURM state {terminal_status!r}; recording UNKNOWN"
                )
                job.status = JobStatus.UNKNOWN

        # --- 6. Dispatch terminal callback + handle failure ---
        self._record_completion_safe(job_id, job.status)
        for callback in self.callbacks:
            try:
                if job.status == JobStatus.COMPLETED:
                    callback.on_job_completed(job)
                elif job.status == JobStatus.FAILED:
                    callback.on_job_failed(job)
                elif job.status in {JobStatus.CANCELLED, JobStatus.TIMEOUT}:
                    callback.on_job_cancelled(job)
            except Exception as exc:  # noqa: BLE001
                # Same callback-failure policy as the on_job_submitted hook.
                logger.warning(f"Terminal callback failed for job {job.name}: {exc}")

        # Propagate terminal status + job_id back to the caller's
        # original instance so the ``WorkflowRunner.all_jobs`` check
        # observes them. See the rationale above step 0.
        if original_job is not job:
            original_job.status = job.status
            original_job.job_id = job.job_id

        if job.status in {JobStatus.FAILED, JobStatus.CANCELLED, JobStatus.TIMEOUT}:
            raise RuntimeError(f"Job '{job.name}' ended with status {job.status.value}")

        return original_job

    def _monitor_until_terminal(
        self,
        job_id: str,
        poll_interval: float | None = None,
        *,
        timeout: float | None = -1.0,
        control: RunControl | None = None,
    ) -> str:
        """Poll remote job status until it reaches a terminal SLURM state.

        :func:`poll_until_terminal` over :meth:`get_job_status`, so the
        lock + reconnection discipline is uniform with the rest of the
        client. See :func:`poll_until_terminal` for the arguments; the
        client's cluster name is the ``cluster`` an outcome-unknown error
        names.
        """
        return poll_until_terminal(
            job_id,
            self.get_job_status,
            poll_interval=poll_interval,
            timeout=timeout,
            control=control,
            cluster=self._profile_name,
        )

    # ── DB recording helpers (delegated to _ssh_recording) ──

    @staticmethod
    def _record_job_submission(
        job: RunnableJobType,
        *,
        workflow_name: str | None,
        workflow_run_id: int | None,
        transport_type: str = "ssh",
        profile_name: str | None = None,
        scheduler_key: str | None = None,
        submission_source: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        # ``transport_type`` / ``submission_source`` are typed plain ``str``
        # here even though the underlying recorder expects ``Literal``s
        # because callers thread in ``self.submission_source`` (also plain
        # ``str``), which can carry values outside the ``SubmissionSource``
        # Literal (notably ``"mcp"`` from the MCP transport registry).
        # Casting at this single boundary keeps the static type clean
        # without lying to the recorder.
        _record_job_submission_impl(
            job,
            workflow_name=workflow_name,
            workflow_run_id=workflow_run_id,
            transport_type=transport_type,  # type: ignore[arg-type]
            profile_name=profile_name,
            scheduler_key=scheduler_key,
            submission_source=submission_source,  # type: ignore[arg-type]
            metadata=metadata,
        )

    def _record_completion_safe(self, job_id: str, status: JobStatus) -> None:
        _record_completion_safe_impl(job_id, status, scheduler_key=self.scheduler_key)

    # ── Resource Operations (delegated to _ssh_resources) ───

    def get_resources(self, partition: str | None = None) -> list[dict[str, Any]]:
        return _list_partition_resources_impl(self, partition)

    def get_cluster_snapshot(self) -> dict[str, Any]:
        return _cluster_snapshot_impl(self)

    def _get_partition_resources(self, partition: str) -> dict[str, Any]:
        from srunx.slurm.clients._ssh_resources import partition_resources

        return partition_resources(self, partition)


#: States in which a monitored job has ended: every SLURM end state the
#: project knows (the same set ``srunx history`` uses) plus the
#: ``NOT_FOUND`` sentinel. Not ``SPECIAL_EXIT`` (a held job can be released),
#: ``REVOKED`` (a federation sibling runs on another cluster) or the
#: ``REQUEUE*`` states: the job may run again.
_TERMINAL_STATES = (
    frozenset(SEVERITY) | SLURM_TERMINAL_JOB_STATES | frozenset({"NOT_FOUND"})
)

#: End states srunx has no :class:`~srunx.domain.JobStatus` for. Each means
#: the job failed, so :meth:`SlurmSSHClient._finish_run` records ``FAILED``
#: and the runner retries it like any failed job (#291).
_FAILED_END_STATES = frozenset(
    {"NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "BOOT_FAIL", "DEADLINE"}
)

#: Seconds between repeated warnings while a monitored cluster does not answer.
_OUTAGE_WARN_INTERVAL = 300.0


def poll_until_terminal(
    job_id: str,
    get_status: Callable[[str], str | None],
    *,
    poll_interval: float | None = None,
    timeout: float | None = -1.0,
    control: RunControl | None = None,
    cluster: str | None = None,
) -> str:
    """Poll *get_status* until *job_id* reaches a terminal SLURM state.

    Returns the raw SLURM state string (e.g. ``"COMPLETED"``).
    *get_status* returning ``None`` means "no answer this round" (the
    pooled executor could not get a client in time); the loop then waits
    for the next poll instead of failing the still-running job. A
    :class:`~srunx.common.exceptions.TransportError` from *get_status* (the
    cluster stopped answering, or the reconnect failed) counts the same way:
    the job is already on the cluster, and ending the monitor would let the
    workflow runner resubmit it (#282). It is logged as a warning at most
    once per :data:`_OUTAGE_WARN_INTERVAL` while it lasts.

    Any other exception from *get_status* ends the monitor as a
    :class:`~srunx.common.exceptions.JobOutcomeUnknownError` naming
    *job_id* and *cluster* (the cluster holding the job, when known;
    chained to the original): the job may still run, so the runner fails
    it without resubmitting it (#291).

    ``poll_interval`` defaults to :data:`MONITOR_POLL_INTERVAL`.
    ``timeout`` caps the total wait (wall-clock seconds); on expiry
    raises :class:`SSHMonitorTimeoutError` (a ``JobOutcomeUnknownError``)
    so the sweep orchestrator's cell-failure path records the cell as
    failed without tearing down the pooled client's SSH session and the
    runner does not resubmit the job. ``None`` waits indefinitely.
    The ``-1.0`` default is a sentinel meaning "unspecified" — in that
    case we fall back to ``SRUNX_SSH_MONITOR_TIMEOUT`` (seconds,
    ``""`` or unset means no timeout) so ops can bound hung jobs
    cluster-wide without a code change.

    With a ``control``, a cancel wakes the poll sleep at once and raises
    :class:`~srunx.runtime.workflow.control.WorkflowCancelled`, so the
    run releases its locks instead of waiting for the job.
    """
    import time as _time

    if poll_interval is None:
        poll_interval = MONITOR_POLL_INTERVAL
    effective_timeout: float | None
    if timeout is not None and timeout < 0:
        # Sentinel — caller did not specify a timeout. Pick up the env
        # var default (which may itself be None to preserve the
        # pre-Phase-3 "wait forever" semantics).
        effective_timeout = _resolve_monitor_timeout_default()
    else:
        effective_timeout = timeout

    from srunx.common.exceptions import JobOutcomeUnknownError, TransportError

    start = _time.monotonic()
    outage_since: float | None = None
    last_warned = 0.0
    while True:
        try:
            status = get_status(job_id)
        except TransportError as exc:
            status = None
            now = _time.monotonic()
            if outage_since is None or now - last_warned >= _OUTAGE_WARN_INTERVAL:
                logger.warning(
                    "No answer about job {} from the cluster ({}); still "
                    "monitoring, the job is not resubmitted",
                    job_id,
                    exc,
                )
                last_warned = now
            if outage_since is None:
                outage_since = now
        except Exception as exc:
            raise JobOutcomeUnknownError(
                f"Stopped monitoring job {job_id} before it ended: {exc}",
                job_id=job_id,
                cluster=cluster,
            ) from exc
        else:
            if outage_since is not None:
                logger.info(
                    "The cluster answers about job {} again after {:.0f} s",
                    job_id,
                    _time.monotonic() - outage_since,
                )
                outage_since = None
        if status is not None and status in _TERMINAL_STATES:
            return status
        if (
            effective_timeout is not None
            and (_time.monotonic() - start) >= effective_timeout
        ):
            raise SSHMonitorTimeoutError(
                f"Timed out after {effective_timeout:.1f}s waiting for "
                f"job {job_id} to reach a terminal state (last status: "
                f"{status!r})",
                job_id=job_id,
                cluster=cluster,
            )
        if control is None:
            _time.sleep(poll_interval)
        elif control.wait(poll_interval):
            from srunx.runtime.workflow.control import WorkflowCancelled

            raise WorkflowCancelled(
                f"stopped monitoring job {job_id}: the run was cancelled"
            )
