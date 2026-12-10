"""SLURM operations over an SSH connection.

Handles path discovery, environment setup, job submission, monitoring,
and error handling for remote SLURM clusters.
"""

from __future__ import annotations

import re
import shlex
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from srunx.common.exceptions import (
    QueryEnvironmentError,
    SbatchIndeterminateError,
    SbatchRejectedError,
    SbatchSubmitError,
)
from srunx.common.logging import get_logger
from srunx.common.sbatch_answer import judge_sbatch_answer
from srunx.common.slurm_env import QUERY_ENV_PREFIXES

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
_MARKER_RE = re.compile(r"[0-9A-Za-z]+")
# A variable-name prefix such as ``SQUEUE_`` (interpolated into a ``case``
# pattern, so nothing but upper-case letters, digits and the final ``_``).
_ENV_PREFIX_RE = re.compile(r"[A-Z][A-Z0-9]*_")


# Printed on stderr by the loop of :func:`unset_env_command` for a variable
# it cannot unset, as ``srunx-unset-failed=<NAME>`` on a line of its own.
UNSET_FAILED_MARKER = "srunx-unset-failed"
_UNSET_FAILED_RE = re.compile(
    rf"^{UNSET_FAILED_MARKER}=([A-Za-z_][A-Za-z0-9_]*)$", re.MULTILINE
)


def unset_env_command(prefixes: Sequence[str]) -> str:
    """Bash loop unsetting every exported variable named ``<prefix>...``.

    A variable that cannot be unset (read-only) ends the shell with exit 1,
    so the command after it never runs with the variable still set. It
    first prints :data:`UNSET_FAILED_MARKER` with the variable's name on
    stderr, so a caller can tell that from the command's own failure.
    """
    for prefix in prefixes:
        if not _ENV_PREFIX_RE.fullmatch(prefix):
            raise ValueError(
                f"Invalid environment variable prefix {prefix!r}: must match "
                "[A-Z][A-Z0-9]*_"
            )
    patterns = "|".join(f"{prefix}*" for prefix in prefixes)
    return (
        f"for v in $(compgen -e); do case $v in {patterns}) "
        f'unset "$v" || {{ echo "{UNSET_FAILED_MARKER}=$v" >&2; exit 1; }} ;; '
        "esac; done"
    )


def failed_unset_variable(stderr: str) -> str | None:
    """The variable the loop of :func:`unset_env_command` could not unset,
    from its :data:`UNSET_FAILED_MARKER` line on *stderr*; ``None`` if none."""
    match = _UNSET_FAILED_RE.search(stderr)
    return match.group(1) if match else None


# Redacts `export KEY='value'` values in log output so job --env secrets never
# reach a debug sink. Sourced-secret-file lines carry no inline values.
_EXPORT_REDACT_RE = re.compile(r"(export\s+[A-Za-z_][A-Za-z0-9_]*=')(?:[^']|'\\'')*'")

# sbatch's answer once slurmctld has accepted the job, as a whole stdout line
# ("on cluster <name>" when the job went to another cluster of a federation).
_SUBMITTED_LINE_RE = re.compile(r"Submitted batch job (\d+)(?: on cluster \S+)?")


def _submitted_job_id(stdout: str) -> str | None:
    """The job id on a whole ``Submitted batch job <id>`` line of *stdout*.

    Only a whole line counts, so an error message that merely contains the
    phrase (a partition named "Submitted batch job 42") yields nothing.
    """
    for line in stdout.split("\n"):
        match = _SUBMITTED_LINE_RE.fullmatch(line.rstrip())
        if match:
            return match.group(1)
    return None


@dataclass(frozen=True)
class _OwnOutput:
    """sbatch's part of one output stream (see :class:`_SbatchBracket`)."""

    text: str
    ended: bool  # the END line was seen
    exit_code: int | None  # the code on stdout's END line


class _SbatchBracket:
    """Marker lines around one ``sbatch`` call, on stdout and on stderr.

    The BEGIN line is printed just before sbatch starts and the END line
    (on stdout with sbatch's exit code) just after it returns, so only
    sbatch's own output and exit code are judged. Login scripts and the
    environment setup print before BEGIN, logout scripts after END, and
    none of them can produce a whole line carrying this call's random token.
    No BEGIN line in a finished shell means sbatch never ran.
    """

    def __init__(self) -> None:
        token = uuid.uuid4().hex
        self.begin = f"__SRUNX_SBATCH_BEGIN_{token}__"
        self.end = f"__SRUNX_SBATCH_END_{token}__"
        self._end_re = re.compile(rf"{re.escape(self.end)}(?: (\d+))?")

    def wrap(self, sbatch_cmd: str) -> str:
        # Each marker starts on a new line even if the output before it did
        # not end with one.
        b, e = self.begin, self.end
        return (
            f"{{ printf '\\n%s\\n' {b}; printf '\\n%s\\n' {b} >&2; {sbatch_cmd}; "
            f"srunx_rc=$?; printf '\\n%s %s\\n' {e} \"$srunx_rc\"; "
            f"printf '\\n%s\\n' {e} >&2; }}"
        )

    def own_output(self, stream: str) -> _OwnOutput | None:
        """The lines between BEGIN and END; ``None`` without a BEGIN line."""
        lines = [line.rstrip() for line in stream.split("\n")]
        try:
            start = lines.index(self.begin) + 1
        except ValueError:
            return None
        for i in range(start, len(lines)):
            match = self._end_re.fullmatch(lines[i])
            if match:
                code = match.group(1)
                return _OwnOutput(
                    "\n".join(lines[start:i]), True, int(code) if code else None
                )
        return _OwnOutput("\n".join(lines[start:]), False, None)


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
        unset_env_prefixes: Sequence[str] = (),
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

        ``unset_env_prefixes`` (e.g. ``("SQUEUE_", "SACCT_")``) removes every
        exported variable with one of those prefixes last, after the login
        files, the secret file and the exports (:func:`unset_env_command`).
        """
        unset_loop = (
            unset_env_command(unset_env_prefixes) if unset_env_prefixes else None
        )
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

        if unset_loop is not None:
            env_commands.append(unset_loop)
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
        unset_env_prefixes: Sequence[str] = (),
        timeout: float | None = None,
        begin_marker: str | None = None,
    ) -> tuple[str, str, int]:
        """Execute a SLURM command with proper environment.

        ``begin_marker`` (letters and digits) is printed on a line of its own
        right before *command*, after the login files and the unset loop, so
        a caller can read only what *command* printed: output of a login
        file without a final newline would otherwise glue onto its first
        line. ``printf '\\n%s\\n'`` starts the marker on a new line.

        ``unset_env_prefixes`` is forwarded to :meth:`_get_slurm_env_setup`.
        ``source_secret`` is forwarded to :meth:`_get_slurm_env_setup` so a
        submit method that already probed for the secret file can reuse that
        single result for both the ``source`` prefix and its ``--export=ALL``
        decision (see the submit methods). ``None`` re-probes locally.
        ``timeout`` overrides the cluster's command timeout for this call
        (see :meth:`SSHConnection.execute_command`).
        """
        if begin_marker is not None and not _MARKER_RE.fullmatch(begin_marker):
            raise ValueError(f"Invalid begin marker {begin_marker!r}")
        env_setup = self._get_slurm_env_setup(
            job_env_vars,
            source_secret=source_secret,
            unset_env_prefixes=unset_env_prefixes,
        )
        if begin_marker is not None:
            env_setup = f"{env_setup} && printf '\\n%s\\n' {begin_marker}"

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
        ``sbatch`` was sent, sbatch never ran, or sbatch refused the job;
        see :meth:`_run_sbatch`).

        Raises:
            SbatchIndeterminateError: ``sbatch`` was sent and a job may exist:
                its answer was lost (timeout, dropped connection, no exit
                status) or shows neither a job id nor a rejection (see
                :meth:`_run_sbatch`). The caller must not simply submit
                again.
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

            job_id = self._run_sbatch(
                cmd, job_env_vars=job_env_vars, source_secret=secret_present
            )
            return SlurmJob(job_id=job_id, name=job_name or f"job_{job_id}")

        except SbatchIndeterminateError:
            raise
        except Exception as e:
            self.logger.error(f"Job submission failed: {e}")
            return None

    def _run_sbatch(
        self,
        sbatch_cmd: str,
        *,
        cwd: str | None = None,
        job_env_vars: dict[str, str] | None = None,
        source_secret: bool | None = None,
    ) -> str:
        """Run an ``sbatch`` command line that has not been sent yet.

        Returns the job id. The same rule decides on every SSH sbatch path,
        judging only sbatch's own output and exit code (see
        :class:`_SbatchBracket`):

        * A whole ``Submitted batch job <id>`` line on sbatch's stdout: the
          job exists, whatever else happened (a non-zero or lost exit
          status is logged).
        * No BEGIN marker on either stream and a non-zero shell exit: sbatch
          never ran (the environment setup or ``cd`` failed), so nothing was
          submitted (:class:`SbatchRejectedError`). A BEGIN marker on stderr
          only means a login file discarded stdout (``exec >/dev/null``)
          while sbatch ran; no marker at all with exit 0 means it discarded
          both. Then only a job id sbatch printed decides; otherwise
          :class:`SbatchIndeterminateError`.
        * The answer was lost (an exception, no exit status, a missing END
          marker): :class:`SbatchIndeterminateError`.
        * Otherwise sbatch's exit code and error lines decide
          (:meth:`_sbatch_job_id`).
        """
        bracket = _SbatchBracket()
        cmd = bracket.wrap(sbatch_cmd)
        if cwd:
            cmd = f"cd {shlex.quote(cwd)} && {cmd}"
        try:
            stdout, stderr, status = self.execute_slurm_command(
                cmd,
                job_env_vars=job_env_vars,
                source_secret=source_secret,
                timeout=self._conn.long_command_timeout,
            )
        except Exception as e:
            raise SbatchIndeterminateError(
                f"sbatch outcome unknown (connection or execution error): {e}"
            ) from e
        detail = f"stdout: {stdout}, stderr: {stderr}, exit_code: {status}"
        # paramiko's recv_exit_status() returns -1 when the channel closed
        # without an exit status.
        no_status = status is None or status == -1
        out = bracket.own_output(stdout or "")
        err = bracket.own_output(stderr or "")
        if out is None:
            if err is not None:
                # stdout was lost after sbatch started; a login file may have
                # sent it to stderr, where sbatch's id line still counts.
                job_id = _submitted_job_id(err.text)
                if job_id is not None:
                    self.logger.warning(
                        f"sbatch reported job {job_id} on stderr; its standard "
                        f"output was redirected. {detail}"
                    )
                    return job_id
                raise SbatchIndeterminateError(
                    "sbatch started but its standard output was lost (a login "
                    f"file may redirect it); a job may exist. {detail}"
                )
            if no_status:
                raise SbatchIndeterminateError(
                    f"sbatch returned no exit status; a job may exist. {detail}"
                )
            if status == 0:
                # The wrapper ran to its end, so its output was discarded.
                raise SbatchIndeterminateError(
                    "the remote shell finished without printing sbatch's markers "
                    f"(a login file may discard its output); a job may exist. {detail}"
                )
            raise SbatchRejectedError(
                f"sbatch did not run (the remote shell stopped before it). {detail}"
            )
        if out.exit_code is None or err is None or not err.ended:
            # sbatch's answer is incomplete; a job id it printed still counts.
            job_id = _submitted_job_id(out.text)
            if job_id is not None:
                self.logger.warning(
                    f"sbatch reported job {job_id} but its exit status was lost; "
                    f"the job exists, so it is used. {detail}"
                )
                return job_id
            what = (
                "returned no exit status"
                if no_status
                else "output is missing its end marker"
            )
            raise SbatchIndeterminateError(f"sbatch {what}; a job may exist. {detail}")
        return self._sbatch_job_id(out.text, out.exit_code, detail, stderr=err.text)

    def _sbatch_job_id(
        self, stdout: str, exit_code: int, detail: str, *, stderr: str = ""
    ) -> str:
        """Judge sbatch's own *stdout*, *stderr* and *exit_code*.

        The rule every sbatch route shares
        (:func:`~srunx.common.sbatch_answer.judge_sbatch_answer`), with the
        job id on a whole ``Submitted batch job <id>`` stdout line: an id
        means the job exists whatever the exit code; exit 0 without one, a
        signal exit (128 and above) or a communication failure after the
        request may have reached slurmctld is
        :class:`SbatchIndeterminateError`; any other exit 1-127 is a
        rejection (:class:`SbatchRejectedError`).
        """
        job_id = judge_sbatch_answer(
            _submitted_job_id(stdout),
            exit_code,
            detail,
            stdout=stdout,
            stderr=stderr,
            logger=self.logger,
        )
        if job_id is None:
            raise SbatchRejectedError(f"sbatch rejected the job. {detail}")
        return job_id

    def submit_sbatch_file(
        self, script_path: str, job_name: str | None = None, cleanup: bool = True
    ) -> SlurmJob | None:
        """Submit an sbatch job from a local or remote file.

        Returns ``None`` when nothing was submitted; raises
        :class:`SbatchIndeterminateError` when ``sbatch`` was sent and a job
        may exist (see :meth:`submit_sbatch_job`).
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

                job = SlurmJob(job_id=self._run_sbatch(cmd), name=safe_name)
                job.script_path = remote_path
                job.is_local_script = True
                job._cleanup = cleanup
                return job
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

                job = SlurmJob(job_id=self._run_sbatch(cmd), name=safe_name)
                job.script_path = script_path
                return job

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
            SbatchRejectedError: Nothing was submitted: the script or the
                options were refused before sending, sbatch never ran, or
                sbatch refused the job (see :meth:`_run_sbatch`).
            SbatchIndeterminateError: A job may exist (see
                :meth:`_run_sbatch`).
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
        except SbatchSubmitError:
            raise
        except Exception as e:
            # Nothing has been sent to the cluster yet.
            raise SbatchRejectedError(f"Remote sbatch was not sent: {e}") from e

        job_id = self._run_sbatch(
            cmd,
            cwd=submit_cwd,
            job_env_vars=job_env_vars,
            source_secret=secret_present,
        )
        resolved_name = (
            re.sub(r"[^a-zA-Z0-9_.-]", "_", job_name) if job_name else f"job_{job_id}"
        )
        job = SlurmJob(job_id=job_id, name=resolved_name)
        job.script_path = remote_path
        return job

    # ------------------------------------------------------------------
    # Job status / monitoring
    # ------------------------------------------------------------------

    def get_job_status(self, job_id: str) -> str:
        """Get job status using SLURM commands (sacct -> squeue -> scontrol).

        Every step runs without inherited ``SQUEUE_*`` / ``SACCT_*``
        variables: a login profile's ``SQUEUE_STATES`` would hide the job's
        rows, and the requeue check would then call it ended (#291).

        Raises:
            QueryEnvironmentError: One of them is read-only in the login
                environment, so no step could run.
        """
        return query_slurm_job_state(job_id, self._run_state_query, self.logger)

    def _run_state_query(self, command: str) -> tuple[str, str, int]:
        """One step of :meth:`get_job_status`, without ``SQUEUE_*`` /
        ``SACCT_*``.

        Raises:
            QueryEnvironmentError: One of them is read-only, so the step did
                not run; that is not "job not found".
        """
        stdout, stderr, exit_code = self.execute_slurm_command(
            command, unset_env_prefixes=QUERY_ENV_PREFIXES
        )
        if exit_code != 0 and (variable := failed_unset_variable(stderr)):
            raise QueryEnvironmentError(variable)
        return stdout, stderr, exit_code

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
