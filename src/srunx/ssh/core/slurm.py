"""SLURM operations over an SSH connection.

Handles path discovery, environment setup, job submission, monitoring,
and error handling for remote SLURM clusters.
"""

from __future__ import annotations

import re
import shlex
import time
import uuid
from typing import TYPE_CHECKING

from srunx.common.exceptions import (
    SbatchIndeterminateError,
    SbatchRejectedError,
    SbatchSubmitError,
)
from srunx.common.logging import get_logger

if TYPE_CHECKING:
    from loguru._logger import Logger

    from .connection import SSHConnection
    from .file_manager import RemoteFileManager

# Imported at module level so the facade can reference it
from .client_types import SlurmJob  # noqa: F401  re-exported for convenience
from .secret_store import RemoteSecretStore
from .utils import query_slurm_job_state, quote_shell_path

_logger = get_logger(__name__)

# Valid POSIX shell environment-variable name.
_ENV_KEY_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

# Redacts `export KEY='value'` values in log output so job --env secrets never
# reach a debug sink. Sourced-secret-file lines carry no inline values.
_EXPORT_REDACT_RE = re.compile(r"(export\s+[A-Za-z_][A-Za-z0-9_]*=')(?:[^']|'\\'')*'")


def _redact_exports(command: str) -> str:
    """Mask inline ``export KEY='...'`` values for safe logging."""
    return _EXPORT_REDACT_RE.sub(r"\1***'", command)


def _warn_if_export_overrides(
    logger: Logger, extra_sbatch_args: list[str] | None, export_all_applied: bool
) -> None:
    """Warn when a passthrough ``--export`` collides with srunx's own
    ``--export=ALL`` auto-injection (R2.7).

    Detection is a plain-text match on ``--export`` / ``--export=`` only —
    getopt abbreviations like ``--exp=NONE`` are not detected; the warning
    is advisory, not a hard guarantee.
    """
    if not export_all_applied:
        return
    for arg in extra_sbatch_args or ():
        if arg == "--export" or arg.startswith("--export="):
            logger.warning(
                "--export passed through overrides srunx's --export=ALL; "
                "job env vars / secrets may not reach the job"
            )
            return


class SlurmRemoteClient:
    """SLURM operations executed over an SSH connection."""

    def __init__(
        self,
        connection: SSHConnection,
        file_manager: RemoteFileManager,
        *,
        profile_name: str | None = None,
    ) -> None:
        self._conn = connection
        self._files = file_manager
        self.logger = _logger
        self._slurm_path: str | None = None
        # A bound profile enables secret behaviour: the account's remote
        # secret file (``~/.config/srunx/secrets.env``, stored via
        # ``srunx cluster secret``) is sourced into the submission shell (see
        # ``_get_slurm_env_setup``) and triggers ``--export=ALL``. The profile
        # name only acts as an on/off gate here — the file path is account
        # (``$HOME``) scoped, so it is not threaded into the store. ``None``
        # (legacy direct-hostname clients) → no secret behaviour, safe default.
        self._secret_store: RemoteSecretStore | None = (
            RemoteSecretStore(connection, file_manager)
            if profile_name is not None
            else None
        )

    def bind_profile_name(self, profile_name: str | None) -> None:
        """(Re)bind the profile to enable/disable the account secret store.

        Used by :meth:`SlurmSSHClient.from_spec`'s pooled-clone path, which
        constructs the adapter via the direct-hostname branch (no profile) to
        skip the ConfigManager re-parse, then binds the resolved profile here.
        The profile name gates secret behaviour on/off; the secret file path
        is account-scoped, so the name is not stored. ``None`` clears any
        secret behaviour.
        """
        self._secret_store = (
            RemoteSecretStore(self._conn, self._files)
            if profile_name is not None
            else None
        )

    def _secret_file_exists(self) -> bool:
        """True when this account has a secret file on the remote.

        Confined to the SSH adapter (DIP): both the ``source`` prefix and the
        ``--export=ALL`` decision consult this. Best-effort — any transport
        hiccup is treated as "no secret file" so a probe failure never blocks
        submission.
        """
        if self._secret_store is None:
            return False
        try:
            return self._secret_store.exists()
        except Exception as exc:  # noqa: BLE001
            self.logger.debug(f"Secret file existence probe failed: {exc}")
            return False

    # ------------------------------------------------------------------
    # Initialization (called after connect())
    # ------------------------------------------------------------------

    def initialize(self) -> None:
        """Discover SLURM paths and verify the installation."""
        self._initialize_slurm_paths()
        self._verify_slurm_setup()

    @property
    def slurm_path(self) -> str | None:
        """Directory holding the SLURM binaries, when discovery found one."""
        return self._slurm_path

    def _initialize_slurm_paths(self) -> None:
        """Initialize SLURM command paths by checking common locations and environment."""
        try:
            stdout, stderr, exit_code = self._conn.execute_command(
                "bash -l -c 'echo $PATH' 2>/dev/null || echo ''"
            )

            if stdout.strip():
                login_path = stdout.strip()
                self.logger.debug(f"Login shell PATH: {login_path}")

                stdout, stderr, exit_code = self._conn.execute_command(
                    "bash -l -c 'which sbatch' 2>/dev/null || echo 'NOT_FOUND'"
                )

                self.logger.debug(
                    f"SLURM which command result: stdout='{stdout}', stderr='{stderr}', exit_code={exit_code}"
                )

                if exit_code == 0 and "NOT_FOUND" not in stdout:
                    sbatch_path = stdout.strip()
                    self._slurm_path = sbatch_path.rsplit("/", 1)[0]
                    if self._conn.verbose:
                        self.logger.info(f"Found SLURM at: {self._slurm_path}")
                        self.logger.debug(f"Full sbatch path: {sbatch_path}")
                    return

            common_paths = [
                "/cm/shared/apps/slurm/current/bin",
                "/usr/bin",
                "/usr/local/bin",
                "/opt/slurm/bin",
                "/cluster/slurm/bin",
            ]

            for path in common_paths:
                stdout, stderr, exit_code = self._conn.execute_command(
                    f"test -f {path}/sbatch && echo 'FOUND' || echo 'NOT_FOUND'"
                )
                self.logger.debug(f"Checking {path}: {stdout.strip()}")
                if "FOUND" in stdout:
                    self._slurm_path = path
                    if self._conn.verbose:
                        self.logger.info(f"Found SLURM at: {self._slurm_path}")
                    stdout, stderr, exit_code = self._conn.execute_command(
                        f"test -x {path}/sbatch && echo 'EXECUTABLE' || echo 'NOT_EXECUTABLE'"
                    )
                    self.logger.debug(f"SLURM executable check: {stdout.strip()}")
                    return

            self.logger.warning("SLURM commands not found in standard locations")

        except Exception as e:
            self.logger.warning(f"Failed to initialize SLURM paths: {e}")

    def _get_slurm_command(self, command: str) -> str:
        """Get the full path for a SLURM command, or use login shell if path not found."""
        if self._slurm_path:
            return f"{self._slurm_path}/{command}"
        else:
            return command

    def _get_slurm_env_setup(
        self,
        job_env_vars: dict[str, str] | None = None,
        *,
        source_secret: bool | None = None,
    ) -> str:
        """Get environment setup commands for SLURM execution.

        When the account has a secret file (``srunx cluster secret``), it is
        sourced into the submission shell so its exports enter the job
        environment. Job-level ``job_env_vars`` are then exported as an
        ``export KEY='value'`` prefix (job values win over anything the
        secret file set for the same key). This is the SSH realization of
        the submission-environment route (the local adapter uses the sbatch
        process env instead); both pair it with ``--export=ALL`` on the
        remote sbatch. Secret sourcing / ``--export=ALL`` are confined to
        this adapter (DIP).

        ``source_secret`` lets the caller reuse a single existence probe for
        both the ``source`` prefix here and the ``--export=ALL`` decision in
        the submit methods (atomicity — one probe, one truth). When ``None``
        the probe is performed here (e.g. the ``execute_slurm_command`` path
        for squeue/sacct/etc., which have no ``--export`` decision).
        """
        env_commands = [
            "cd ~",
            "source /etc/profile 2>/dev/null || true",
            "source ~/.bash_profile 2>/dev/null || true",
            "source ~/.bashrc 2>/dev/null || true",
            "source ~/.profile 2>/dev/null || true",
            "module load slurm 2>/dev/null || true",
            "module load slurm/current 2>/dev/null || true",
            'which sbatch >/dev/null 2>&1 || export PATH="$PATH:/cm/shared/apps/slurm/current/bin" 2>/dev/null || true',
            'export PATH="$PATH:/usr/local/bin:/opt/slurm/bin:/cluster/slurm/bin" 2>/dev/null || true',
        ]

        if source_secret is None:
            source_secret = self._secret_file_exists()

        # Source the account's secret file (0600, remote-only) before the
        # job-level exports so a job env key can still override a secret with
        # the same name. ``set -a`` exports every var the file defines. The
        # path (with ``$HOME`` already resolved to a concrete absolute path by
        # ``RemoteSecretStore.secret_path``) is passed through ``shlex.quote``
        # so a home dir containing spaces or shell metacharacters stays safe.
        #
        # Non-blocking ``if [ -r ]; then ... fi`` form (always exits 0): a
        # ``&&`` chain would fail the whole command line — and thus skip the
        # actual squeue/scancel/sbatch — if the file became unreadable or was
        # removed between the existence probe and execution. Job-management
        # commands must run regardless of secret-file readability. The one
        # accepted consequence is that a submit whose secret file is
        # (rarely, on misconfiguration) unreadable at run time proceeds
        # *without* the secret rather than blocking — preferred over a
        # blocked submission.
        if source_secret and self._secret_store is not None:
            secret_path = self._quoted_secret_path()
            env_commands.append(
                f"if [ -r {secret_path} ]; then set -a; . {secret_path}; set +a; fi"
            )

        for key, value in (job_env_vars or {}).items():
            # Defense-in-depth: the key is interpolated into `export {key}=...`
            # which runs under `bash -l -c`, so a non-identifier key would be
            # shell-injected. Callers via JobEnvironment already validate, but
            # this boundary must not trust that.
            if not _ENV_KEY_RE.fullmatch(key):
                raise ValueError(
                    f"Invalid environment variable name {key!r}: must match "
                    "[A-Za-z_][A-Za-z0-9_]*"
                )
            escaped_value = value.replace("'", "'\\''")
            env_commands.append(f"export {key}='{escaped_value}'")
            self.logger.debug(f"Adding job environment variable: {key}")

        return " && ".join(env_commands)

    def _quoted_secret_path(self) -> str:
        """Return the secret path as a single shell-safe token.

        ``RemoteSecretStore.secret_path()`` resolves ``$HOME`` to a concrete
        absolute path via ``echo $HOME``; we pass the whole resolved path
        through ``shlex.quote`` so spaces / shell metacharacters in it survive.
        """
        assert self._secret_store is not None
        return shlex.quote(self._secret_store.secret_path())

    def _verify_slurm_setup(self) -> None:
        """Verify that SLURM commands are working properly."""
        try:
            test_cmd = (
                "sbatch --version 2>/dev/null | head -1 || echo 'SLURM_NOT_AVAILABLE'"
            )
            stdout, stderr, exit_code = self.execute_slurm_command(test_cmd)

            if exit_code == 0 and "SLURM_NOT_AVAILABLE" not in stdout:
                if self._conn.verbose:
                    self.logger.info(f"SLURM verification successful: {stdout.strip()}")
            else:
                self.logger.warning(f"SLURM verification failed: {stdout} / {stderr}")
        except Exception as e:
            self.logger.warning(f"SLURM verification error: {e}")

    # ------------------------------------------------------------------
    # Command execution
    # ------------------------------------------------------------------

    def execute_slurm_command(
        self,
        command: str,
        job_env_vars: dict[str, str] | None = None,
        *,
        source_secret: bool | None = None,
        timeout: float | None = None,
    ) -> tuple[str, str, int]:
        """Execute a SLURM command with proper environment.

        ``source_secret`` is forwarded to :meth:`_get_slurm_env_setup` so a
        submit method that already probed for the secret file can reuse that
        single result for both the ``source`` prefix and its ``--export=ALL``
        decision (see the submit methods). ``None`` re-probes locally.
        ``timeout`` overrides the cluster's command timeout for this call
        (see :meth:`SSHConnection.execute_command`).
        """
        env_setup = self._get_slurm_env_setup(job_env_vars, source_secret=source_secret)

        if self._slurm_path:
            slurm_commands = [
                "sbatch",
                "squeue",
                "sacct",
                "scancel",
                "scontrol",
                "sinfo",
            ]
            modified_command = command
            for cmd in slurm_commands:
                if modified_command.startswith(cmd + " ") or modified_command == cmd:
                    modified_command = modified_command.replace(
                        cmd, f"{self._slurm_path}/{cmd}", 1
                    )
                    break
            final_command = f"{env_setup} && {modified_command}"
        else:
            final_command = f"{env_setup} && {command}"

        full_cmd = f"bash -l -c {shlex.quote(final_command)}"
        # Redact BEFORE the outer shlex.quote: quoting rewrites the inner
        # `export KEY='...'` single quotes into `'"'"'` sequences the regex
        # can't match, so redact the unquoted command then re-quote for display.
        self.logger.debug(
            "Executing SLURM command: "
            f"bash -l -c {shlex.quote(_redact_exports(final_command))}"
        )
        stdout, stderr, exit_code = self._conn.execute_command(
            full_cmd, timeout=timeout
        )
        self.logger.debug(
            f"SLURM command result: exit_code={exit_code}, stdout_len={len(stdout)}, stderr_len={len(stderr)}"
        )
        if stderr and exit_code != 0:
            self.logger.debug(f"SLURM command stderr: {stderr[:500]}...")
        return stdout, stderr, exit_code

    # ------------------------------------------------------------------
    # Job submission
    # ------------------------------------------------------------------

    def submit_sbatch_job(
        self,
        script_content: str,
        job_name: str | None = None,
        dependency: str | None = None,
        *,
        job_env_vars: dict[str, str] | None = None,
        extra_sbatch_args: list[str] | None = None,
        script_args: list[str] | None = None,
    ) -> SlurmJob | None:
        """Submit an sbatch job with script content.

        ``extra_sbatch_args`` are CLI-forwarded resource flags (``-N`` /
        ``-t`` / ``--array`` / etc.), appended after ``--dependency`` and
        before the script path, each individually ``shlex.quote``'d since
        this method builds the remote command as a shell string.

        Returns ``None`` when nothing was submitted (a failure before
        ``sbatch`` was sent, or ``sbatch`` refused the job).

        Raises:
            SbatchIndeterminateError: ``sbatch`` was sent but its answer was
                lost (timeout, dropped connection, no exit status); a job may
                exist, so the caller must not simply submit again.
        """
        try:
            unique_id = str(uuid.uuid4())[:8]
            remote_script_path = f"{self._conn.temp_dir}/job_{unique_id}.sh"
            self._files.write_remote_file(remote_script_path, script_content)

            self._conn.execute_command(f"chmod +x {shlex.quote(remote_script_path)}")

            valid, validation_msg = self._files.validate_remote_script(
                remote_script_path
            )
            if not valid:
                self.logger.error(f"Script validation failed: {validation_msg}")
                return None

            # Probe the secret file exactly once and reuse the result for both
            # the --export=ALL decision here and the ``source`` prefix inside
            # execute_slurm_command (atomicity — one probe, one truth).
            secret_present = self._secret_file_exists()

            cmd = f"{self._get_slurm_command('sbatch')}"
            # --export=ALL propagates the submission environment (job env_vars
            # in the export prefix + any sourced account secret file) to the
            # job — SLURM-specific realization confined to this adapter (DIP).
            # Applied when job env vars are present OR the account has a secret
            # file, so a plain submit with neither keeps the script's / site's
            # export policy intact. When applied it overrides the script's own
            # #SBATCH --export directive (including --export=NONE) — that is the
            # intended "deliver the secret" behaviour.
            if job_env_vars or secret_present:
                cmd += " --export=ALL"
            if job_name:
                safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", job_name)
                cmd += f" --job-name={safe_name}"
            if dependency:
                if not re.fullmatch(r"[a-z]+:\d+(,[a-z]+:\d+)*", dependency):
                    raise ValueError(f"Invalid dependency format: {dependency!r}")
                cmd += f" --dependency={dependency}"
            # ``extra_sbatch_args`` come from the CLI's resource flags
            # (-N / -t / --gres=gpu:4 / etc.). SLURM's command-line
            # flags override matching ``#SBATCH`` directives in the
            # script — same precedence as real ``sbatch``. Quoted
            # individually so values containing spaces survive.
            _warn_if_export_overrides(
                self.logger, extra_sbatch_args, bool(job_env_vars) or secret_present
            )
            for arg in extra_sbatch_args or ():
                cmd += f" {shlex.quote(arg)}"
            cmd += f" {quote_shell_path(remote_script_path)}"
            for arg in script_args or ():
                cmd += f" {shlex.quote(arg)}"

            stdout, stderr, exit_code = self._send_sbatch(
                cmd, job_env_vars=job_env_vars, source_secret=secret_present
            )
            if exit_code == 0:
                match = re.search(r"Submitted batch job (\d+)", stdout)
                if match:
                    job_id = match.group(1)
                    return SlurmJob(job_id=job_id, name=job_name or f"job_{job_id}")

            self.logger.error(
                f"Failed to submit job. stdout: {stdout}, stderr: {stderr}, exit_code: {exit_code}"
            )
            return None

        except SbatchIndeterminateError:
            raise
        except Exception as e:
            self.logger.error(f"Job submission failed: {e}")
            return None

    def _send_sbatch(
        self,
        cmd: str,
        *,
        job_env_vars: dict[str, str] | None = None,
        source_secret: bool | None = None,
    ) -> tuple[str, str, int]:
        """Run an ``sbatch`` command line that has not been sent yet.

        From the moment it is sent a job may exist, so a failure to get the
        answer (timeout, dropped connection, no exit status) is
        :class:`SbatchIndeterminateError`, never a rejection.
        """
        try:
            stdout, stderr, exit_code = self.execute_slurm_command(
                cmd,
                job_env_vars=job_env_vars,
                source_secret=source_secret,
                timeout=self._conn.long_command_timeout,
            )
        except Exception as e:
            raise SbatchIndeterminateError(
                f"sbatch outcome unknown (connection or execution error): {e}"
            ) from e
        # paramiko's recv_exit_status() returns -1 when the channel closed
        # without an exit status.
        if exit_code is None or exit_code == -1:
            raise SbatchIndeterminateError(
                "sbatch returned no exit status; a job may exist. "
                f"stdout: {stdout}, stderr: {stderr}"
            )
        return stdout, stderr, exit_code

    def submit_sbatch_file(
        self, script_path: str, job_name: str | None = None, cleanup: bool = True
    ) -> SlurmJob | None:
        """Submit an sbatch job from a local or remote file.

        Returns ``None`` when nothing was submitted; raises
        :class:`SbatchIndeterminateError` when ``sbatch`` was sent but its
        answer was lost (see :meth:`submit_sbatch_job`).
        """
        try:
            from pathlib import Path as _Path

            path_obj = _Path(script_path)
            if path_obj.exists():
                remote_path = self._files.upload_file(script_path)

                if not job_name:
                    job_name = path_obj.stem

                safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", job_name)
                cmd = f"{self._get_slurm_command('sbatch')}"
                cmd += f" -J {safe_name}"
                cmd += " -o $SLURM_LOG_DIR/%x_%j.log"
                cmd += f" {quote_shell_path(remote_path)}"

                stdout, stderr, exit_code = self._send_sbatch(cmd)
                if exit_code == 0:
                    match = re.search(r"Submitted batch job (\d+)", stdout)
                    if match:
                        job_id = match.group(1)
                        job = SlurmJob(job_id=job_id, name=safe_name)
                        job.script_path = remote_path
                        job.is_local_script = True
                        job._cleanup = cleanup
                        return job

                self.logger.error(
                    f"Failed to submit job. stdout: {stdout}, stderr: {stderr}, exit_code: {exit_code}"
                )
                return None
            else:
                valid, validation_msg = self._files.validate_remote_script(script_path)
                if not valid:
                    self.logger.error(
                        f"Remote script validation failed: {validation_msg}"
                    )
                    return None

                if not job_name:
                    job_name = _Path(script_path).stem

                safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", job_name)
                cmd = f"{self._get_slurm_command('sbatch')}"
                cmd += f" -J {safe_name}"
                cmd += " -o $SLURM_LOG_DIR/%x_%j.log"
                cmd += f" {shlex.quote(script_path)}"

                stdout, stderr, exit_code = self._send_sbatch(cmd)
                if exit_code == 0:
                    match = re.search(r"Submitted batch job (\d+)", stdout)
                    if match:
                        job_id = match.group(1)
                        job = SlurmJob(job_id=job_id, name=safe_name)
                        job.script_path = script_path
                        return job

                self.logger.error(
                    f"Failed to submit job. stdout: {stdout}, stderr: {stderr}, exit_code: {exit_code}"
                )
                return None

        except SbatchIndeterminateError:
            raise
        except Exception as e:
            self.logger.error(f"Job submission failed: {e}")
            return None

    def submit_remote_sbatch_file(
        self,
        remote_path: str,
        *,
        submit_cwd: str | None = None,
        job_name: str | None = None,
        dependency: str | None = None,
        extra_sbatch_args: list[str] | None = None,
        job_env_vars: dict[str, str] | None = None,
        script_args: list[str] | None = None,
    ) -> SlurmJob | None:
        """Like :meth:`submit_remote_sbatch_file_checked` but returns ``None``
        when the job was rejected (the reason is logged).

        :class:`SbatchIndeterminateError` (a job may exist) still propagates:
        a caller that retried on ``None`` would submit the job twice.
        """
        try:
            return self.submit_remote_sbatch_file_checked(
                remote_path,
                submit_cwd=submit_cwd,
                job_name=job_name,
                dependency=dependency,
                extra_sbatch_args=extra_sbatch_args,
                job_env_vars=job_env_vars,
                script_args=script_args,
            )
        except SbatchRejectedError as e:
            self.logger.error(f"Remote sbatch submission failed: {e}")
            return None

    def submit_remote_sbatch_file_checked(
        self,
        remote_path: str,
        *,
        submit_cwd: str | None = None,
        job_name: str | None = None,
        dependency: str | None = None,
        extra_sbatch_args: list[str] | None = None,
        job_env_vars: dict[str, str] | None = None,
        script_args: list[str] | None = None,
    ) -> SlurmJob:
        """Submit a script that already exists on the remote cluster.

        Distinct from :meth:`submit_sbatch_file` so the in-place
        execution path stays free of that method's two side-effects
        that would break user expectations here:

        1. ``submit_sbatch_file`` inspects *local* path existence and
           SFTP-uploads when the file is present locally. For in-place
           execution we *want* sbatch to target the remote-resident
           path verbatim, even if a like-named file happens to exist
           locally.
        2. ``submit_sbatch_file`` injects ``-o $SLURM_LOG_DIR/%x_%j.log``
           unconditionally, overriding any ``#SBATCH --output=`` the
           user wrote in their own script. For a user-authored script
           on a synced mount, their directives must win.

        The ``submit_cwd`` argument determines where the sbatch
        invocation runs from. SSH sessions default to the user's
        remote ``$HOME``; relative paths in the user's ``#SBATCH``
        directives (e.g. ``--output=./logs/%j.out``) only resolve the
        way the user expects when we ``cd`` somewhere meaningful
        first. Pass ``None`` to keep the default.

        Raises:
            SbatchRejectedError: Confirmed rejection (nothing was sent, or
                sbatch exited non-zero with a real status and no job id).
            SbatchIndeterminateError: A job may exist (no exit status, exit 0
                without a parsable job id, a job id with a non-zero exit, or
                any failure after the command was sent).
        """
        try:
            valid, validation_msg = self._files.validate_remote_script(remote_path)
            if not valid:
                raise SbatchRejectedError(
                    f"Remote script validation failed: {validation_msg}"
                )

            # Probe the secret file exactly once and reuse the result for both
            # the --export=ALL decision here and the ``source`` prefix inside
            # execute_slurm_command (atomicity — one probe, one truth).
            secret_present = self._secret_file_exists()

            cmd_parts: list[str] = [self._get_slurm_command("sbatch")]
            # --export=ALL propagates the submission environment (job env_vars
            # in the export prefix + any sourced account secret file) to the
            # job — SLURM-specific realization confined to this adapter (DIP).
            # This in-place path is otherwise documented to preserve the user's
            # own #SBATCH directives, so --export=ALL is applied only when job
            # env vars are present OR the account has a secret file; when
            # applied it deliberately overrides the script's #SBATCH
            # --export=NONE so the secret reaches the job.
            if job_env_vars or secret_present:
                cmd_parts.append("--export=ALL")
            if job_name:
                safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", job_name)
                cmd_parts.append(f"--job-name={shlex.quote(safe_name)}")
            if dependency:
                if not re.fullmatch(r"[a-z]+:\d+(,[a-z]+:\d+)*", dependency):
                    raise ValueError(f"Invalid dependency format: {dependency!r}")
                cmd_parts.append(f"--dependency={dependency}")
            # ``extra_sbatch_args`` come from the CLI's resource flags
            # (-N / -t / --gres=gpu:4 / etc.). SLURM's command-line
            # flags override matching ``#SBATCH`` directives in the
            # script — same precedence as real ``sbatch``. Quoted
            # individually so values containing spaces survive.
            _warn_if_export_overrides(
                self.logger, extra_sbatch_args, bool(job_env_vars) or secret_present
            )
            for arg in extra_sbatch_args or ():
                cmd_parts.append(shlex.quote(arg))
            cmd_parts.append(shlex.quote(remote_path))
            cmd_parts.extend(shlex.quote(a) for a in script_args or ())

            cmd = " ".join(cmd_parts)
            if submit_cwd:
                cmd = f"cd {shlex.quote(submit_cwd)} && {cmd}"
            # Bracket sbatch with per-call markers so only its own output and
            # exit code are judged: login-shell / env-setup noise before it can
            # contain "sbatch: error:" and must not look like a rejection.
            nonce = uuid.uuid4().hex
            begin = f"__SRUNX_SBATCH_BEGIN_{nonce}__"
            end = f"__SRUNX_SBATCH_END_{nonce}__"
            cmd = f"echo {begin}; {{ {cmd}; }} 2>&1; printf '\\n%s %s\\n' {end} \"$?\""
        except SbatchSubmitError:
            raise
        except Exception as e:
            # Nothing has been sent to the cluster yet.
            raise SbatchRejectedError(f"Remote sbatch was not sent: {e}") from e

        # From here on the command may have reached the cluster, so every
        # failure that is not a clear non-zero rejection is indeterminate.
        try:
            stdout, stderr, exit_code = self.execute_slurm_command(
                cmd,
                job_env_vars=job_env_vars,
                source_secret=secret_present,
                timeout=self._conn.long_command_timeout,
            )
        except Exception as e:
            raise SbatchIndeterminateError(
                f"Remote sbatch outcome unknown (connection or execution error): {e}"
            ) from e

        detail = f"stdout: {stdout}, stderr: {stderr}, exit_code: {exit_code}"
        # paramiko's recv_exit_status() returns -1 when the channel closed
        # without an exit status; treat that (and None) as "no status".
        if exit_code is None or exit_code == -1:
            raise SbatchIndeterminateError(
                f"Remote sbatch returned no exit status; a job may exist. {detail}"
            )
        # Judge only what sits between our markers, with the exit code the END
        # marker carries (the outer shell's own status is the printf's).
        begin_at = (stdout or "").find(f"{begin}\n")
        end_match = re.search(rf"^{re.escape(end)} (-?\d+)$", stdout or "", re.M)
        if begin_at < 0 or end_match is None or end_match.start() < begin_at:
            raise SbatchIndeterminateError(
                "Remote sbatch output is missing its begin/end marker; "
                f"a job may exist. {detail}"
            )
        inner = (stdout or "")[begin_at + len(begin) + 1 : end_match.start()]
        exit_code = int(end_match.group(1))
        match = re.search(r"Submitted batch job (\d+)", inner)
        if exit_code == 0:
            if not match:
                raise SbatchIndeterminateError(
                    f"Remote sbatch exited 0 without a job id; a job may exist. "
                    f"{detail}"
                )
            job_id = match.group(1)
            resolved_name = (
                re.sub(r"[^a-zA-Z0-9_.-]", "_", job_name)
                if job_name
                else f"job_{job_id}"
            )
            job = SlurmJob(job_id=job_id, name=resolved_name)
            job.script_path = remote_path
            return job
        if match:
            raise SbatchIndeterminateError(
                f"Remote sbatch exited non-zero but reported job {match.group(1)}. "
                f"{detail}"
            )
        # A rejection needs positive evidence that sbatch itself refused the
        # job: its own ``sbatch: error:`` line between the markers. A bare
        # non-zero exit (wrapper failure, dropped session, signal) could follow
        # a submission that already reached slurmctld, so it keeps the lease.
        if "sbatch: error:" in inner:
            raise SbatchRejectedError(f"Failed to submit remote sbatch. {detail}")
        raise SbatchIndeterminateError(
            "Remote sbatch exited non-zero without an 'sbatch: error:' message; "
            f"a job may exist. {detail}"
        )

    # ------------------------------------------------------------------
    # Job status / monitoring
    # ------------------------------------------------------------------

    def get_job_status(self, job_id: str) -> str:
        """Get job status using SLURM commands (sacct -> squeue -> scontrol)."""
        return query_slurm_job_state(job_id, self.execute_slurm_command, self.logger)

    def monitor_job(
        self, job: SlurmJob, poll_interval: int = 10, timeout: int | None = None
    ) -> SlurmJob:
        """Monitor a job until completion."""
        start_time = time.time()
        while True:
            current_time = time.time()
            elapsed_time = current_time - start_time
            job.status = self.get_job_status(job.job_id)
            if job.status in [
                "COMPLETED",
                "FAILED",
                "CANCELLED",
                "TIMEOUT",
                "NOT_FOUND",
            ]:
                break
            if timeout and elapsed_time > timeout:
                job.status = "TIMEOUT"
                break
            time.sleep(poll_interval)
        return job

    def cleanup_job_files(self, job: SlurmJob) -> None:
        """Cleanup temporary files for a job if it was a local script."""
        if job.is_local_script and job.script_path and job._cleanup:
            self._files.cleanup_file(job.script_path)

    # ------------------------------------------------------------------
    # Error handling
    # ------------------------------------------------------------------

    def _handle_slurm_error(
        self, command: str, error_output: str, exit_code: int
    ) -> None:
        """Handle SLURM command errors with helpful suggestions."""
        self.logger.error(
            f"{command} failed with exit code {exit_code}: {error_output}"
        )
        error_lower = error_output.lower()
        if "command not found" in error_lower or "sbatch: not found" in error_lower:
            self.logger.error("SLURM commands not found in PATH.")
            self.logger.error("Ensure SLURM is installed and configured on the server.")
        elif "permission denied" in error_lower:
            self.logger.error(
                "Permission denied. Check file permissions and user access."
            )
        elif "invalid partition" in error_lower:
            self.logger.error(
                "Invalid partition specified. Check available partitions with 'sinfo'."
            )
        elif "invalid qos" in error_lower:
            self.logger.error(
                "Invalid QoS specified. Check available QoS with 'sacctmgr show qos'."
            )
