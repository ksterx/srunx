"""Transport-agnostic SLURM log discovery and bounded log reading.

``resolve_log_paths`` finds a job's real ``StdOut`` / ``StdErr`` through
scontrol, squeue, sacct, a search under the job's ``WorkDir`` and finally a
filename-pattern search. ``read_log`` reads one file with a byte cap applied
on the machine that holds the file, so a multi-GB log never crosses the wire.

Both take a :data:`RunCmd`: a callable that runs an argv list and returns
``(stdout, stderr, exit_code)``. The local runner passes the argv to
``subprocess`` without a shell and the SSH runner joins it with
``shlex.quote``, so a path that came from another user's job record is never
interpreted by a shell.
"""

from __future__ import annotations

import errno
import os
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Literal

from srunx.common.logging import get_logger
from srunx.domain.job_ids import array_task, base_job_id, normalize_job_id

logger = get_logger(__name__)

RunCmd = Callable[[Sequence[str]], tuple[str, str, int]]

LogSource = Literal["scontrol", "squeue", "sacct", "workdir", "pattern"]

_UNSET = {"", "N/A", "(null)", "None"}
_SAFE_NAME = re.compile(r"[\w\-\.]+")


class LogNotFoundError(Exception):
    """No log path could be found; ``tried`` lists every source consulted."""

    def __init__(self, job_id: str, tried: Sequence[str]) -> None:
        self.job_id = job_id
        self.tried = tuple(tried)
        super().__init__(
            f"No log files found for job {job_id}. Tried: " + "; ".join(self.tried)
        )


class LogUnreadableError(Exception):
    """A log path is known but could not be read."""

    def __init__(self, path: str, detail: str = "") -> None:
        self.path = path
        message = f"Cannot read log file {path}"
        super().__init__(f"{message}: {detail}" if detail else message)


@dataclass(frozen=True)
class LogLocation:
    stdout: str | None
    stderr: str | None
    source: LogSource
    workdir: str | None


@dataclass(frozen=True)
class LogRead:
    content: str
    next_offset: int
    truncated: bool
    size: int | None


@dataclass(frozen=True)
class _JobFacts:
    """What a source told us about the job (all optional)."""

    stdout: str | None = None
    stderr: str | None = None
    workdir: str | None = None
    name: str | None = None
    user: str | None = None
    own_id: str | None = None
    array_job_id: str | None = None
    array_task_id: str | None = None


def _clean(value: str | None) -> str | None:
    if value is None:
        return None
    value = value.strip()
    return None if value in _UNSET else value


def _run(run_cmd: RunCmd, argv: Sequence[str]) -> tuple[str, int]:
    """Run *argv*; a runner exception counts as a failed command."""
    try:
        out, _, rc = run_cmd(argv)
    except Exception as exc:  # noqa: BLE001 - a broken runner must not abort the chain
        logger.debug("log resolution command {} failed: {}", argv[0], exc)
        return "", 1
    return out, rc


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


def _requested_array_ids(job_id: str) -> tuple[str | None, str | None]:
    task = array_task(job_id)
    if task is None or task.startswith("["):
        return None, None
    return base_job_id(job_id), task


def _finalize(
    raw: str | None, facts: _JobFacts, job_id: str, name_fallback: str | None
) -> str | None:
    """Expand filename tokens and anchor a relative path at the WorkDir."""
    path = _clean(raw)
    if path is None:
        return None
    req_array, req_task = _requested_array_ids(job_id)
    array_job_id = facts.array_job_id or req_array
    array_task_id = facts.array_task_id or req_task
    own = facts.own_id
    if own is None:
        # An unknown own id for an array task leaves %j untouched rather
        # than writing the "123_4" form where the numeric id belongs.
        own = "%j" if req_array else job_id
    path = expand_slurm_filename(
        path,
        job_id=own,
        job_name=facts.name or name_fallback or "%x",
        user=facts.user or "%u",
        array_job_id=array_job_id,
        array_task_id=array_task_id,
    )
    if not path.startswith("/") and facts.workdir and facts.workdir.startswith("/"):
        path = f"{facts.workdir.rstrip('/')}/{path}"
    return path


# --- sources ---------------------------------------------------------------


def _from_scontrol(job_id: str, run_cmd: RunCmd) -> _JobFacts | None:
    out, rc = _run(run_cmd, ["scontrol", "show", "job", job_id])
    if rc != 0 or not out.strip():
        return None
    # Several records come back for an array parent; the first is enough.
    records = re.split(r"(?m)^(?=\s*JobId=)", out)
    block = next((r for r in records if "JobId=" in r), out)
    values: dict[str, str] = {}
    for line in block.splitlines():
        stripped = line.strip()
        # Path-bearing fields sit alone on their line, so spaces are safe.
        for key in ("StdOut", "StdErr", "WorkDir"):
            if stripped.startswith(f"{key}="):
                values[key] = stripped[len(key) + 1 :]
        if stripped.startswith("JobId="):
            for tok in re.finditer(r"(\w+)=(\S+)", stripped):
                if tok.group(1) in {"JobId", "ArrayJobId", "ArrayTaskId"}:
                    values[tok.group(1)] = tok.group(2)
            m = re.search(r"JobName=(.*)$", stripped)
            if m:
                values["JobName"] = m.group(1)
        m = re.search(r"UserId=([^(\s]+)", stripped)
        if m:
            values["UserId"] = m.group(1)
    return _JobFacts(
        stdout=_clean(values.get("StdOut")),
        stderr=_clean(values.get("StdErr")),
        workdir=_clean(values.get("WorkDir")),
        name=_clean(values.get("JobName")),
        user=_clean(values.get("UserId")),
        own_id=_clean(values.get("JobId")),
        array_job_id=_clean(values.get("ArrayJobId")),
        array_task_id=_clean(values.get("ArrayTaskId")),
    )


def _squeue_field(run_cmd: RunCmd, job_id: str, field: str) -> str | None:
    out, rc = _run(run_cmd, ["squeue", "-h", "-j", job_id, "-O", f"{field}:2048"])
    if rc != 0:
        return None
    first = out.strip().splitlines()
    return _clean(first[0]) if first else None


def _from_squeue(job_id: str, run_cmd: RunCmd) -> _JobFacts | None:
    # One call per field: a path containing spaces cannot blur the boundary
    # between StdOut and StdErr.
    stdout = _squeue_field(run_cmd, job_id, "StdOut")
    stderr = _squeue_field(run_cmd, job_id, "StdErr")
    if stdout is None and stderr is None:
        return None
    ids = _squeue_field(run_cmd, job_id, "JobID")
    return _JobFacts(
        stdout=stdout,
        stderr=stderr,
        workdir=_squeue_field(run_cmd, job_id, "WorkDir"),
        name=_squeue_field(run_cmd, job_id, "Name"),
        user=_squeue_field(run_cmd, job_id, "UserName"),
        own_id=ids.split("_")[0] if ids and ids.split("_")[0].isdigit() else None,
        array_job_id=_squeue_field(run_cmd, job_id, "ArrayJobID"),
        array_task_id=_squeue_field(run_cmd, job_id, "ArrayTaskID"),
    )


def _first_row(out: str, rc: int) -> list[str]:
    return out.strip().splitlines()[0].split("|") if rc == 0 and out.strip() else []


def _from_sacct(job_id: str, run_cmd: RunCmd) -> _JobFacts | None:
    base = ["sacct", "-j", job_id, "-X", "-n", "-P", "-o"]
    out, rc = _run(
        run_cmd, [*base, "StdOut,StdErr,WorkDir,JobName,User,JobID,JobIDRaw"]
    )
    row = _first_row(out, rc)
    has_paths = len(row) == 7
    if not has_paths:
        # Older Slurm: sacct has no StdOut / StdErr fields.
        out, rc = _run(run_cmd, [*base, "WorkDir,JobName,User,JobID,JobIDRaw"])
        row = _first_row(out, rc)
        if len(row) != 5:
            return None
        row = ["", "", *row]
    stdout, stderr, workdir, name, user, jid, raw = (f.strip() for f in row)
    array_job_id, array_task_id = _requested_array_ids(jid)
    return _JobFacts(
        stdout=_clean(stdout),
        stderr=_clean(stderr),
        workdir=_clean(workdir),
        name=_clean(name),
        user=_clean(user),
        own_id=raw if raw.isdigit() else None,
        array_job_id=array_job_id,
        array_task_id=array_task_id,
    )


def _find_newest(
    run_cmd: RunCmd, directory: str, names: Sequence[str], *, depth: int
) -> list[str]:
    """Files under *directory* matching any of *names*, newest first."""
    argv: list[str] = ["find", directory, "-maxdepth", str(depth), "-type", "f", "("]
    for i, name in enumerate(names):
        if i:
            argv.append("-o")
        argv += ["-name", name]
    argv += [")", "-exec", "ls", "-t", "{}", "+"]
    out, rc = _run(run_cmd, argv)
    if rc != 0:
        return []
    return [line for line in out.splitlines() if line.startswith("/")]


def _id_names(job_id: str, own_id: str | None) -> list[str]:
    ids = [job_id]
    if own_id and own_id != job_id:
        ids.append(own_id)
    names: list[str] = []
    for i in ids:
        names += [f"*[!0-9]{i}.*", f"{i}.*", f"*[!0-9]{i}"]
    return names


def _is_stderr_name(path: str) -> bool:
    return path.rsplit("/", 1)[-1].endswith((".err", ".error", ".stderr"))


def _split_streams(files: list[str]) -> tuple[str | None, str | None]:
    stdout = next((f for f in files if not _is_stderr_name(f)), None)
    stderr = next((f for f in files if _is_stderr_name(f)), None)
    return stdout, stderr


def resolve_log_paths(
    job_id: str,
    run_cmd: RunCmd,
    *,
    job_name: str | None = None,
    search_dirs: Sequence[str] = (),
) -> LogLocation:
    """Find the stdout / stderr paths of *job_id*.

    Tries scontrol, squeue, sacct, a search under the job's ``WorkDir`` and
    finally filename patterns in *search_dirs* (absolute directories only).
    Raises :class:`LogNotFoundError` listing every source consulted.
    """
    job_id = normalize_job_id(job_id)
    safe_name = job_name if job_name and _SAFE_NAME.fullmatch(job_name) else None
    tried: list[str] = []
    workdir: str | None = None
    own_id: str | None = None

    sources: list[tuple[LogSource, Callable[[str, RunCmd], _JobFacts | None]]] = [
        ("scontrol", _from_scontrol),
        ("squeue", _from_squeue),
        ("sacct", _from_sacct),
    ]
    for source, fetch in sources:
        facts = fetch(job_id, run_cmd)
        if facts is None:
            tried.append(f"{source}: no record or command unavailable")
            continue
        workdir = workdir or facts.workdir
        own_id = own_id or facts.own_id
        stdout = _finalize(facts.stdout, facts, job_id, safe_name)
        stderr = _finalize(facts.stderr, facts, job_id, safe_name)
        if stdout or stderr:
            return LogLocation(stdout, stderr, source, facts.workdir or workdir)
        tried.append(f"{source}: record has no StdOut/StdErr")

    if workdir and workdir.startswith("/"):
        files = _find_newest(run_cmd, workdir, _id_names(job_id, own_id), depth=3)
        stdout, stderr = _split_streams(files)
        if stdout or stderr:
            return LogLocation(stdout, stderr, "workdir", workdir)
        tried.append(f"workdir: nothing named after the job id under {workdir}")
    else:
        tried.append("workdir: unknown")

    dirs = [d for d in search_dirs if d.startswith("/")]
    if dirs:
        ident = own_id or job_id
        names = [f"*_{ident}.log", f"*_{ident}.out", f"slurm-{ident}.out"]
        names += [f"slurm-{ident}.err", f"job_{ident}.log", f"{ident}.log"]
        if safe_name:
            names = [f"{safe_name}_{ident}.log", f"{safe_name}_{ident}.out", *names]
        for directory in dirs:
            files = _find_newest(run_cmd, directory, names, depth=1)
            stdout, stderr = _split_streams(files)
            if stdout or stderr:
                return LogLocation(stdout, stderr, "pattern", workdir)
        tried.append("pattern: no match in " + ", ".join(dirs))
    else:
        tried.append("pattern: no search directories")

    raise LogNotFoundError(job_id, tried)


# --- bounded reading ------------------------------------------------------

# Fixed script; the offset, path and cap travel as positional parameters so
# the path is never parsed by the shell.
_WINDOW_SCRIPT = 'tail -c "+$1" -- "$2" | head -c "$3"'


def _checked(run_cmd: RunCmd, argv: Sequence[str]) -> tuple[str, str, int]:
    try:
        return run_cmd(argv)
    except Exception as exc:  # noqa: BLE001 - surfaced as unreadable by the caller
        return "", str(exc), 1


def _read_local(
    path: str, *, offset: int, max_bytes: int, tail_lines: int | None
) -> LogRead:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError as exc:
        # ELOOP is what O_NOFOLLOW reports for a symlink.
        if exc.errno == errno.ELOOP:
            raise LogUnreadableError(path, "refusing to follow a symlink") from exc
        raise LogUnreadableError(path, exc.strerror or str(exc)) from exc
    try:
        with os.fdopen(fd, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            if size == 0:
                return LogRead("", 0, False, 0)
            if tail_lines is not None:
                f.seek(max(0, size - max_bytes))
                # Bounded to the measured size: bytes appended since belong
                # to the next call (next_offset is ``size``).
                data = f.read(min(max_bytes, size))
                cut = size > max_bytes
                lines = data.splitlines(keepends=True)
                if len(lines) > tail_lines:
                    data = b"".join(lines[-tail_lines:])
                    cut = True
                return LogRead(data.decode("utf-8", "replace"), size, cut, size)
            if offset >= size:
                return LogRead("", size, False, size)
            f.seek(offset)
            data = f.read(min(max_bytes, size - offset))
            next_offset = offset + len(data)
            return LogRead(
                data.decode("utf-8", "replace"), next_offset, next_offset < size, size
            )
    except OSError as exc:
        raise LogUnreadableError(path, exc.strerror or str(exc)) from exc


def read_log(
    path: str,
    run_cmd: RunCmd,
    *,
    offset: int = 0,
    max_bytes: int = 65536,
    tail_lines: int | None = None,
    local: bool = False,
) -> LogRead:
    """Read at most *max_bytes* of *path*, capped where the file lives.

    With *tail_lines* the last that many lines are returned (``offset`` is
    ignored) and ``next_offset`` is the file size, so a follow-up call with
    ``offset=next_offset`` continues from the end. Otherwise bytes from
    *offset* onward are returned. ``truncated`` is true when more data
    remains (forward read) or was dropped (tail read).

    ``local=True`` reads the file in this process with ``O_NOFOLLOW`` (a
    symlink as the final component is refused, with no gap between check and
    open) and applies the bounds in Python; *run_cmd* is not used. Otherwise
    the bounds are applied by argv commands run through *run_cmd*.
    """
    if max_bytes <= 0:
        raise ValueError("max_bytes must be positive")
    if offset < 0:
        raise ValueError("offset must not be negative")
    if tail_lines is not None and tail_lines <= 0:
        raise ValueError("tail_lines must be positive")

    if local:
        return _read_local(
            path, offset=offset, max_bytes=max_bytes, tail_lines=tail_lines
        )

    out, err, rc = _checked(run_cmd, ["wc", "-c", "--", path])
    if rc != 0:
        raise LogUnreadableError(path, err.strip())
    first = out.split()
    if not first or not first[0].isdigit():
        raise LogUnreadableError(path, "could not determine file size")
    size = int(first[0])
    if size == 0:
        return LogRead("", 0, False, 0)

    if tail_lines is not None:
        # A window over the measured bytes only; ``tail -c N`` alone would
        # also return bytes appended after the size was taken.
        window = min(max_bytes, size)
        content, err, rc = _checked(
            run_cmd,
            [
                "sh",
                "-c",
                _WINDOW_SCRIPT,
                "sh",
                str(max(0, size - max_bytes) + 1),
                path,
                str(window),
            ],
        )
        if rc != 0:
            raise LogUnreadableError(path, err.strip())
        truncated = size > max_bytes
        lines = content.splitlines(keepends=True)
        if len(lines) > tail_lines:
            content = "".join(lines[-tail_lines:])
            truncated = True
        return LogRead(content, size, truncated, size)

    if offset >= size:
        return LogRead("", size, False, size)
    content, err, rc = _checked(
        run_cmd,
        [
            "sh",
            "-c",
            _WINDOW_SCRIPT,
            "sh",
            str(offset + 1),
            path,
            str(min(max_bytes, size - offset)),
        ],
    )
    if rc != 0:
        raise LogUnreadableError(path, err.strip())
    next_offset = offset + min(max_bytes, size - offset)
    return LogRead(content, next_offset, next_offset < size, size)
