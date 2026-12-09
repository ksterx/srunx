"""Remote SLURM log retrieval over SSH.

Provides methods to locate, read, and stream job output/error logs
from a remote SLURM cluster.
"""

from __future__ import annotations

import os
import re
import shlex
from typing import TYPE_CHECKING

from srunx.common.logging import get_logger

from .utils import quote_shell_path, sanitize_job_id

if TYPE_CHECKING:
    from .connection import SSHConnection
    from .slurm import SlurmRemoteClient

_logger = get_logger(__name__)


class RemoteLogReader:
    """Read and stream SLURM job logs from a remote host."""

    def __init__(
        self,
        connection: SSHConnection,
        slurm: SlurmRemoteClient,
    ) -> None:
        self._conn = connection
        self._slurm = slurm
        self.logger = _logger

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_job_output(
        self,
        job_id: str,
        job_name: str | None = None,
        stdout_offset: int = 0,
        stderr_offset: int = 0,
        last_n: int | None = None,
    ) -> tuple[str, str, int, int]:
        """Get job output from SLURM log files.

        First tries ``scontrol show job`` to discover the actual StdOut/StdErr
        paths configured for the job.  Falls back to pattern-based search if
        scontrol doesn't return usable paths.

        When *stdout_offset* / *stderr_offset* are non-zero, only the bytes
        **after** that position are returned (tail-like incremental reads).

        ``last_n`` is honoured only on the initial read (both offsets 0):
        the remote runs ``tail -n <last_n>`` so a multi-GB log only ships
        its tail over SSH. Ignored when offsets are non-zero (the follow
        loop is already tailing incrementally).

        Returns:
            ``(stdout, stderr, new_stdout_offset, new_stderr_offset)``
        """
        try:
            safe_job_id = sanitize_job_id(job_id)
            safe_job_name = None
            if job_name and re.fullmatch(r"[\w\-\.]+", job_name):
                safe_job_name = job_name

            output_content = ""
            error_content = ""
            new_stdout_offset = stdout_offset
            new_stderr_offset = stderr_offset

            # 1. Try scontrol to get actual log paths.
            stdout_path, stderr_path = self._get_log_paths_from_scontrol(safe_job_id)

            # 2. squeue --Format fallback when scontrol is unavailable
            # (some clusters allow squeue but restrict scontrol).
            # ``StdOut`` / ``StdErr`` fields exist in modern SLURM
            # squeue and surface the same paths scontrol would.
            if not stdout_path:
                stdout_path, stderr_path = self._get_log_paths_from_squeue(safe_job_id)

            # SLURM itself told us where the log lives → that path is
            # the source of truth. Read whatever is there (possibly
            # empty: job just started, buffer not yet flushed, or
            # genuinely no output) and return straight away. Falling
            # through to pattern search here would log a misleading
            # "No log files found" warning even though the path is known.
            #
            # Treat *either* stream path as authoritative: a job that
            # only configures ``StdErr`` (or has ``StdOut=/dev/null``
            # and only writes useful content to ``StdErr``) still has a
            # known log location SLURM gave us — falling through to
            # pattern search would drop it on the floor.
            if stdout_path or stderr_path:
                if stdout_path:
                    output_content, new_stdout_offset = self._read_file_from_offset(
                        stdout_path, stdout_offset, last_n=last_n
                    )
                if stderr_path and stderr_path != stdout_path:
                    error_content, new_stderr_offset = self._read_file_from_offset(
                        stderr_path, stderr_offset, last_n=last_n
                    )
                return (
                    output_content,
                    error_content,
                    new_stdout_offset,
                    new_stderr_offset,
                )

            # 3. Finished jobs are gone from scontrol/squeue; accounting
            # still knows them. Use its StdOut/StdErr where the Slurm
            # version provides them, otherwise look for a log named after
            # the job ID under its WorkDir (covers ``--output`` paths
            # relative to the submission directory).
            acct_out, acct_err, workdir = self._get_log_paths_from_sacct(safe_job_id)
            if acct_out is None and acct_err is None:
                acct_out = self._find_log_under_workdir(safe_job_id, workdir)
            if acct_out or acct_err:
                if acct_out:
                    output_content, new_stdout_offset = self._read_file_from_offset(
                        acct_out, stdout_offset, last_n=last_n
                    )
                if acct_err and acct_err != acct_out:
                    error_content, new_stderr_offset = self._read_file_from_offset(
                        acct_err, stderr_offset, last_n=last_n
                    )
                return (
                    output_content,
                    error_content,
                    new_stdout_offset,
                    new_stderr_offset,
                )

            # 4. Last resort: pattern-based file search (full read).
            # Only reached when neither scontrol nor squeue could be
            # used to discover the path — typically a completed job
            # whose record slurmctld has already evicted, or a cluster
            # that restricts both query commands.
            out, err = self._get_job_output_by_pattern(safe_job_id, safe_job_name)
            return out, err, len(out.encode()), len(err.encode())

        except Exception as e:
            self.logger.error(f"Failed to get job output for {job_id}: {e}")
            return "", "", stdout_offset, stderr_offset

    def get_job_output_detailed(
        self, job_id: str, job_name: str | None = None
    ) -> dict[str, str | list[str] | None]:
        """Get detailed job output information including found log files."""
        try:
            safe_job_id = sanitize_job_id(job_id)
            safe_job_name = None
            if job_name:
                if re.fullmatch(r"[\w\-\.]+", job_name):
                    safe_job_name = job_name
                else:
                    self.logger.warning(
                        f"Rejecting unsafe job_name for log search: {job_name!r}"
                    )

            potential_log_patterns = [
                f"{safe_job_name}_{safe_job_id}.log" if safe_job_name else None,
                f"*_{safe_job_id}.log",
                f"{safe_job_name}_{safe_job_id}.log" if safe_job_name else None,
                f"{safe_job_id}.log",
                f"job_{safe_job_id}.log",
                f"*_{safe_job_id}.out",
            ]

            patterns = [p for p in potential_log_patterns if p is not None]

            log_dirs = [
                os.environ.get("SLURM_LOG_DIR", "~/logs/slurm"),
                "./",
                "/tmp",
                "/var/log/slurm",
            ]

            found_files: list[str] = []
            primary_log: str | None = None
            output_content = ""
            error_content = ""

            for log_dir in log_dirs:
                quoted_dir = quote_shell_path(log_dir)
                for pattern in patterns:
                    quoted_pattern = shlex.quote(pattern)
                    find_cmd = f"find {quoted_dir} -name {quoted_pattern} -type f 2>/dev/null | head -5"
                    # A recursive find prints nothing until it ends.
                    stdout, stderr, exit_code = self._conn.execute_command(
                        find_cmd, timeout=self._conn.long_command_timeout
                    )

                    if exit_code == 0 and stdout.strip():
                        log_files = stdout.strip().split("\n")
                        for log_file in log_files:
                            if log_file.strip():
                                found_files.append(log_file.strip())

            found_files = list(set(found_files))
            if found_files:
                primary_log = found_files[0]
                quoted_log = shlex.quote(primary_log)
                stdout_output, _, _ = self._conn.execute_command(
                    f"cat {quoted_log} 2>/dev/null || echo 'Could not read log file'"
                )
                output_content = stdout_output

                if len(found_files) > 1:
                    for log_file in found_files[1:]:
                        if "err" in log_file.lower() or "error" in log_file.lower():
                            quoted_err_log = shlex.quote(log_file)
                            stderr_output, _, _ = self._conn.execute_command(
                                f"cat {quoted_err_log} 2>/dev/null || echo ''"
                            )
                            error_content += stderr_output

            return {
                "found_files": found_files,
                "primary_log": primary_log,
                "output": output_content,
                "error": error_content,
                "slurm_log_dir": os.environ.get("SLURM_LOG_DIR"),
                "searched_dirs": log_dirs,
            }

        except Exception as e:
            self.logger.error(f"Failed to get detailed output for {job_id}: {e}")
            return {
                "found_files": [],
                "primary_log": None,
                "output": "",
                "error": "",
                "slurm_log_dir": os.environ.get("SLURM_LOG_DIR"),
                "searched_dirs": [],
            }

    def tail_log(
        self,
        job_id: str,
        job_name: str | None = None,
        follow: bool = False,
        last_n: int | None = None,
        poll_interval: float = 1.0,
    ) -> dict[str, str | bool | None]:
        """Display job logs with optional real-time streaming via SSH.

        Args:
            job_id: SLURM job ID
            job_name: Job name for better log file detection
            follow: If True, continuously stream new log lines (like tail -f)
            last_n: Show only the last N lines
            poll_interval: Polling interval in seconds for follow mode

        Returns:
            Dictionary with log information:
            - success: Whether log retrieval was successful
            - log_content: Log content (empty in follow mode)
            - tail_command: Command to execute for follow mode (None in static mode)
            - status_message: Status or error message
            - log_file: Path to the primary log file
        """
        log_info = self.get_job_output_detailed(job_id, job_name)
        primary_log = log_info.get("primary_log")
        found_files = log_info.get("found_files", [])

        if not found_files:
            searched_dirs = log_info.get("searched_dirs", [])
            searched_dirs_list = (
                searched_dirs if isinstance(searched_dirs, list) else []
            )
            msg = f"No log files found for job {job_id}\n"
            msg += f"Searched in: {', '.join(searched_dirs_list)}\n"
            slurm_log_dir = log_info.get("slurm_log_dir")
            if slurm_log_dir:
                msg += f"SLURM_LOG_DIR: {slurm_log_dir}\n"
            return {
                "success": False,
                "log_content": "",
                "tail_command": None,
                "status_message": msg,
                "log_file": None,
            }

        if not primary_log:
            return {
                "success": False,
                "log_content": "",
                "tail_command": None,
                "status_message": "Could not find primary log file",
                "log_file": None,
            }

        primary_log_str = str(primary_log) if primary_log else ""
        quoted_log_path = shlex.quote(primary_log_str)

        if follow:
            tail_cmd = "tail -f"
            if last_n:
                tail_cmd = f"tail -n {last_n} -f"

            tail_cmd += f" {quoted_log_path}"

            return {
                "success": True,
                "log_content": "",
                "tail_command": tail_cmd,
                "status_message": f"Streaming logs from {primary_log_str} (Ctrl+C to stop)...",
                "log_file": primary_log_str,
            }

        else:
            output_raw = log_info.get("output", "")
            output = str(output_raw) if output_raw else ""

            if last_n and isinstance(output, str):
                lines = output.split("\n")
                output = "\n".join(lines[-last_n:])

            if output:
                return {
                    "success": True,
                    "log_content": output,
                    "tail_command": None,
                    "status_message": f"Log file: {primary_log_str}",
                    "log_file": primary_log_str,
                }
            else:
                return {
                    "success": True,
                    "log_content": "",
                    "tail_command": None,
                    "status_message": "Log file is empty",
                    "log_file": primary_log_str,
                }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _read_file_from_offset(
        self, path: str, offset: int, *, last_n: int | None = None
    ) -> tuple[str, int]:
        """Read remote log content.

        * ``offset > 0``: byte-delta via ``tail -c +N`` (steady-state
          follow poll).
        * ``offset == 0`` + ``last_n`` set: ``tail -n N`` — ship only
          the tail of a large log across SSH. New offset = file size,
          so subsequent polls resume from EOF.
        * ``offset == 0`` + ``last_n`` None: full ``cat`` (legacy path,
          e.g. the Web UI's "show everything" one-shot).
        """
        quoted = shlex.quote(path)
        if offset > 0:
            out, _, rc = self._conn.execute_command(
                f"tail -c +{offset + 1} {quoted} 2>/dev/null"
            )
        elif last_n is not None and last_n > 0:
            out, _, rc = self._conn.execute_command(
                f"tail -n {int(last_n)} {quoted} 2>/dev/null"
            )
        else:
            out, _, rc = self._conn.execute_command(f"cat {quoted} 2>/dev/null")
        if rc != 0:
            return "", offset

        size_out, _, src = self._conn.execute_command(f"wc -c < {quoted} 2>/dev/null")
        if src == 0 and size_out.strip().isdigit():
            new_offset = int(size_out.strip())
        else:
            new_offset = offset + len(out.encode())
        return out, new_offset

    def _get_log_paths_from_scontrol(
        self, job_id: str
    ) -> tuple[str | None, str | None]:
        """Query ``scontrol show job`` for StdOut / StdErr paths."""
        quoted_id = shlex.quote(job_id)
        stdout, _, rc = self._slurm.execute_slurm_command(
            f"scontrol show job {quoted_id} 2>/dev/null"
        )
        if rc != 0 or not stdout.strip():
            return None, None

        stdout_path: str | None = None
        stderr_path: str | None = None
        for line in stdout.splitlines():
            for token in line.split():
                if token.startswith("StdOut="):
                    stdout_path = token.split("=", 1)[1]
                elif token.startswith("StdErr="):
                    stderr_path = token.split("=", 1)[1]
        return stdout_path, stderr_path

    def _get_log_paths_from_squeue(self, job_id: str) -> tuple[str | None, str | None]:
        """Query ``squeue -O StdOut,StdErr`` for log paths.

        Fallback for clusters that restrict ``scontrol`` but still allow
        ``squeue``. Uses the long-format ``-O`` specifier with an
        explicit field width so even multi-hundred-character paths
        survive without truncation. Each field is fetched in its own
        squeue call so a path containing whitespace cannot blur the
        StdOut/StdErr boundary.

        SLURM emits ``(null)`` (and occasionally ``N/A``) for unset
        fields; both are normalised to ``None`` so they cannot leak
        downstream as if they were real filesystem paths.
        """
        quoted_id = shlex.quote(job_id)

        def _fetch(field: str) -> str | None:
            # 2048 is generous: standard SLURM paths sit well under
            # 256 chars, but log paths embedded inside Lustre / GPFS
            # mount points can grow. Padding cost is per-query only.
            stdout, _, rc = self._slurm.execute_slurm_command(
                f"squeue -h -j {quoted_id} -O {shlex.quote(field + ':2048')} "
                "2>/dev/null"
            )
            if rc != 0:
                return None
            value = stdout.strip()
            if not value or value in {"N/A", "(null)"}:
                return None
            return value

        return _fetch("StdOut"), _fetch("StdErr")

    def _get_log_paths_from_sacct(
        self, job_id: str
    ) -> tuple[str | None, str | None, str | None]:
        """``(stdout, stderr, workdir)`` of a job from accounting.

        Works after the job has left the controller. ``StdOut`` /
        ``StdErr`` are only available on Slurm versions whose ``sacct``
        knows those fields; on older versions the query is repeated with
        ``WorkDir`` alone. Filename patterns (``%j``, ``%x``, ``%u``, ...)
        are expanded and relative paths are resolved against ``WorkDir``.
        """
        quoted = shlex.quote(job_id)
        base = f"sacct -j {quoted} -X -n -P"
        out, _, rc = self._slurm.execute_slurm_command(
            f"{base} -o StdOut,StdErr,WorkDir,JobName,User 2>/dev/null"
        )
        fields = (
            out.strip().splitlines()[0].split("|") if rc == 0 and out.strip() else []
        )
        if len(fields) == 5:
            stdout_raw, stderr_raw, workdir, name, user = (f.strip() for f in fields)
        else:
            out, _, rc = self._slurm.execute_slurm_command(
                f"{base} -o WorkDir 2>/dev/null"
            )
            line = (
                out.strip().splitlines()[0].strip() if rc == 0 and out.strip() else ""
            )
            return None, None, line or None

        def resolve(raw: str) -> str | None:
            if not raw or raw in {"N/A", "(null)"}:
                return None
            path = expand_slurm_filename(raw, job_id=job_id, job_name=name, user=user)
            if not path.startswith("/") and workdir.startswith("/"):
                path = f"{workdir.rstrip('/')}/{path}"
            return path

        return resolve(stdout_raw), resolve(stderr_raw), workdir or None

    def _find_log_under_workdir(self, job_id: str, workdir: str | None) -> str | None:
        """Newest file under *workdir* whose name carries *job_id* as a token.

        Matches ``*_<id>.log``, ``slurm-<id>.out``, ``<id>.err`` and the like
        (but not ``<id>`` embedded in a longer number), at most three levels
        deep. Uses only POSIX ``find`` / ``ls`` options.
        """
        if not workdir or not workdir.startswith("/"):
            return None
        names = " -o ".join(
            f"-name {shlex.quote(p)}"
            for p in (f"*[!0-9]{job_id}.*", f"{job_id}.*", f"*[!0-9]{job_id}")
        )
        find_cmd = (
            f"find {shlex.quote(workdir)} -maxdepth 3 -type f \\( {names} \\) "
            "-exec ls -t {} + 2>/dev/null | head -n 1"
        )
        out, _, _ = self._conn.execute_command(
            find_cmd, timeout=self._conn.long_command_timeout
        )
        return out.strip() or None

    def _get_job_output_by_pattern(
        self, safe_job_id: str, safe_job_name: str | None
    ) -> tuple[str, str]:
        """Search common directories for SLURM log files by naming patterns."""
        potential_log_patterns = [
            f"{safe_job_name}_{safe_job_id}.log" if safe_job_name else None,
            f"*_{safe_job_id}.log",
            f"slurm-{safe_job_id}.out",
            f"slurm-{safe_job_id}.err",
            f"job_{safe_job_id}.log",
            f"{safe_job_id}.log",
            f"*_{safe_job_id}.out",
        ]

        patterns = [p for p in potential_log_patterns if p is not None]

        log_dirs = [
            os.environ.get("SLURM_LOG_DIR", "~/logs/slurm"),
            "./",
            "/tmp",
            "/var/log/slurm",
        ]

        output_content = ""
        error_content = ""
        found_files: list[str] = []

        for log_dir in log_dirs:
            quoted_dir = quote_shell_path(log_dir)
            for pattern in patterns:
                quoted_pattern = shlex.quote(pattern)
                find_cmd = f"find {quoted_dir} -name {quoted_pattern} -type f 2>/dev/null | head -5"
                stdout, stderr, exit_code = self._conn.execute_command(
                    find_cmd, timeout=self._conn.long_command_timeout
                )

                if exit_code == 0 and stdout.strip():
                    log_files = stdout.strip().split("\n")
                    for log_file in log_files:
                        if log_file.strip():
                            found_files.append(log_file.strip())
                            self.logger.debug(
                                f"Found potential log file: {log_file.strip()}"
                            )

        if found_files:
            primary_log = found_files[0]
            quoted_log = shlex.quote(primary_log)
            stdout_output, _, _ = self._conn.execute_command(
                f"cat {quoted_log} 2>/dev/null || echo 'Could not read log file'"
            )
            output_content = stdout_output

            if len(found_files) > 1:
                for log_file in found_files[1:]:
                    if "err" in log_file.lower() or "error" in log_file.lower():
                        quoted_err_log = shlex.quote(log_file)
                        stderr_output, _, _ = self._conn.execute_command(
                            f"cat {quoted_err_log} 2>/dev/null || echo ''"
                        )
                        error_content += stderr_output

            if self._conn.verbose:
                self.logger.info(
                    f"Found {len(found_files)} log file(s) for job {safe_job_id}"
                )
                self.logger.debug(f"Primary log file: {primary_log}")
        else:
            self.logger.warning(
                f"No log files found for job {safe_job_id} using common patterns"
            )

            default_patterns: list[str] = []
            if safe_job_name:
                default_patterns.append(f"{safe_job_name}_{safe_job_id}.log")
            default_patterns.append(f"{safe_job_id}.log")
            for pattern in default_patterns:
                quoted_pattern = shlex.quote(pattern)
                stdout_output, _, _ = self._conn.execute_command(
                    f"cat {quoted_pattern} 2>/dev/null || echo ''"
                )
                output_content += stdout_output

        return output_content, error_content


_FILENAME_TOKEN = re.compile(r"%(%|[jJAxuNn]|a)")


def expand_slurm_filename(
    pattern: str,
    *,
    job_id: str,
    job_name: str,
    user: str,
    array_job_id: str | None = None,
    array_task_id: str | None = None,
) -> str:
    """Expand the common sbatch filename-pattern tokens.

    ``%j`` (the job's own ID), ``%A`` (array parent ID, or the job ID when
    not an array task), ``%a`` (array task index, left untouched when
    unknown), ``%x`` (job name), ``%u`` (user) and ``%%``. Tokens that need
    per-node context (``%N``, ``%n``, ``%J``) are left untouched; such paths
    will simply not be found.
    """
    values = {
        "%": "%",
        "j": job_id,
        "A": array_job_id or job_id,
        "x": job_name,
        "u": user,
    }
    if array_task_id:
        values["a"] = array_task_id

    def sub(m: re.Match[str]) -> str:
        return values.get(m.group(1), m.group(0))

    return _FILENAME_TOKEN.sub(sub, pattern)
