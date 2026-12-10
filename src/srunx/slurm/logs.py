"""Transport-agnostic SLURM log discovery and bounded log reading.

The one place that knows how to find and read a job's log; CLI ``tail``, the
Web log view, MCP ``get_job_logs`` and the workflow runner's failure output
all go through it.

``resolve_log_paths`` finds a job's real ``StdOut`` / ``StdErr`` through
scontrol, squeue, sacct, a search under the job's ``WorkDir`` and finally a
filename-pattern search. ``read_log`` reads one file with a byte cap applied
on the machine that holds the file, so a multi-GB log never crosses the wire.
``read_tail_lines`` and ``read_job_logs`` build ``tail -n`` and incremental
(follow) reads on top of them.

All take a :data:`RunCmd`: a callable that runs an argv list and returns
``(stdout, stderr, exit_code)``. The local runner passes the argv to
``subprocess`` without a shell and the SSH runner joins it with
``shlex.quote``, so a path that came from another user's job record is never
interpreted by a shell. A runner that raises
:class:`~srunx.common.exceptions.TransportError` means the cluster gave no
answer; that error propagates instead of being reported as a missing or
unreadable log.
"""

from __future__ import annotations

import contextlib
import errno
import os
import re
import sys
import threading
from collections import OrderedDict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Literal

from srunx.common.exceptions import TransportError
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
class SearchDir:
    """A directory for the filename-pattern fallback.

    ``path`` is absolute, or starts with ``~`` (expanded to the home directory
    of the machine that holds the logs). ``depth`` is ``find -maxdepth``.
    """

    path: str
    depth: int = 1


@dataclass(frozen=True)
class JobLogChunk:
    """New log content of a job and the byte offsets to continue from."""

    stdout: str
    stderr: str
    stdout_offset: int
    stderr_offset: int
    location: LogLocation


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
    """Run *argv*; a runner exception counts as a failed command.

    Except a :class:`TransportError`: the cluster gave no answer at all, and
    going on would end in "no log found" (#282).
    """
    try:
        out, _, rc = run_cmd(argv)
    except TransportError:
        raise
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
    # The exit status is not checked: find exits 1 when one subdirectory is
    # unreadable, and the matches it printed are still real files.
    out, _ = _run(run_cmd, argv)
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


_HOME_SCRIPT = 'printf "srunx-home=%s\\n" "$HOME"'
_HOME_MARKER = "srunx-home="


def _home_dir(run_cmd: RunCmd) -> str | None:
    """``$HOME`` of the machine *run_cmd* runs on.

    Read from a marker line, so output of a login profile cannot mix in.
    """
    out, rc = _run(run_cmd, ["sh", "-c", _HOME_SCRIPT])
    if rc != 0:
        return None
    for line in out.splitlines():
        if line.startswith(_HOME_MARKER):
            home = line[len(_HOME_MARKER) :]
            return (home.rstrip("/") or "/") if home.startswith("/") else None
    return None


def _absolute_dirs(
    search_dirs: Sequence[str | SearchDir], run_cmd: RunCmd
) -> tuple[list[SearchDir], bool]:
    """*search_dirs* with ``~`` expanded; the flag is true when it could not be.

    ``$HOME`` is asked at most once. Entries that are neither absolute nor
    ``~`` / ``~/...`` are dropped.
    """
    home: str | None = None
    home_unknown = False
    dirs: list[SearchDir] = []
    for entry in search_dirs:
        d = entry if isinstance(entry, SearchDir) else SearchDir(entry)
        path = d.path
        if path == "~" or path.startswith("~/"):
            if home is None and not home_unknown:
                home = _home_dir(run_cmd)
                home_unknown = home is None
            if home is None:
                continue
            path = home if path == "~" else home.rstrip("/") + path[1:]
        if path.startswith("/"):
            dirs.append(SearchDir(path, d.depth))
    return dirs, home_unknown


def default_search_dirs(transport_type: Literal["local", "ssh"]) -> list[SearchDir]:
    """Directories for the filename-pattern fallback on *transport_type*.

    ``$SLURM_LOG_DIR`` when it is absolute (the job template's default
    ``--output`` directory), then the current directory for a local cluster or
    the home directory, three levels deep, on an SSH cluster. ``/tmp`` is
    never searched: another user can plant ``*_<id>.log`` there.
    """
    dirs: list[SearchDir] = []
    log_dir = os.environ.get("SLURM_LOG_DIR", "")
    if log_dir.startswith("/"):
        dirs.append(SearchDir(log_dir))
    if transport_type == "local":
        with contextlib.suppress(OSError):  # the cwd was deleted
            dirs.append(SearchDir(os.getcwd()))
    else:
        dirs.append(SearchDir("~", 3))
    return dirs


def resolve_log_paths(
    job_id: str,
    run_cmd: RunCmd,
    *,
    job_name: str | None = None,
    search_dirs: Sequence[str | SearchDir] = (),
    find_run_cmd: RunCmd | None = None,
) -> LogLocation:
    """Find the stdout / stderr paths of *job_id*.

    Tries scontrol, squeue, sacct, a search under the job's ``WorkDir`` and
    finally filename patterns in *search_dirs* (a bare string is depth 1; see
    :class:`SearchDir`). ``find_run_cmd`` (default *run_cmd*) runs the
    ``find`` searches, so a caller can give them a longer timeout.
    Raises :class:`LogNotFoundError` listing every source consulted.
    """
    find_run = find_run_cmd or run_cmd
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
        files = _find_newest(find_run, workdir, _id_names(job_id, own_id), depth=3)
        stdout, stderr = _split_streams(files)
        if stdout or stderr:
            return LogLocation(stdout, stderr, "workdir", workdir)
        tried.append(f"workdir: nothing named after the job id under {workdir}")
    else:
        tried.append("workdir: unknown")

    dirs, home_unknown = _absolute_dirs(search_dirs, run_cmd)
    note = "; home directory unknown" if home_unknown else ""
    if dirs:
        ident = own_id or job_id
        names = [f"*_{ident}.log", f"*_{ident}.out", f"slurm-{ident}.out"]
        names += [f"slurm-{ident}.err", f"job_{ident}.log", f"{ident}.log"]
        if safe_name:
            names = [f"{safe_name}_{ident}.log", f"{safe_name}_{ident}.out", *names]
        for d in dirs:
            files = _find_newest(find_run, d.path, names, depth=d.depth)
            stdout, stderr = _split_streams(files)
            if stdout or stderr:
                return LogLocation(stdout, stderr, "pattern", workdir)
        tried.append("pattern: no match in " + ", ".join(d.path for d in dirs) + note)
    else:
        tried.append("pattern: no search directories" + note)

    raise LogNotFoundError(job_id, tried)


# --- bounded reading ------------------------------------------------------

# Fixed script; the offset, path and cap travel as positional parameters so
# the path is never parsed by the shell.
_WINDOW_SCRIPT = 'tail -c "+$1" -- "$2" | head -c "$3"'


def _checked(run_cmd: RunCmd, argv: Sequence[str]) -> tuple[str, str, int]:
    try:
        return run_cmd(argv)
    except TransportError:
        raise  # no answer from the cluster: not a fact about the file
    except Exception as exc:  # noqa: BLE001 - surfaced as unreadable by the caller
        return "", str(exc), 1


def _split_lines(text: str) -> list[str]:
    """*text* cut after each ``\\n``.

    Only ``\\n`` ends a line, as for ``tail -n``: a progress bar redrawn with
    ``\\r`` stays one line.
    """
    lines = text.split("\n")
    last = lines.pop()
    out = [line + "\n" for line in lines]
    if last:
        out.append(last)
    return out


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
                text = f.read(min(max_bytes, size)).decode("utf-8", "replace")
                cut = size > max_bytes
                lines = _split_lines(text)
                if len(lines) > tail_lines:
                    text = "".join(lines[-tail_lines:])
                    cut = True
                return LogRead(text, size, cut, size)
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
        lines = _split_lines(content)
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


_TAIL_WINDOW = 64 * 1024
TAIL_CAP = 16 * 1024 * 1024


def read_tail_lines(
    path: str, run_cmd: RunCmd, lines: int, *, local: bool, cap: int = TAIL_CAP
) -> LogRead:
    """The last *lines* lines of *path*, reading at most *cap* bytes.

    Starts with a 64 KiB window at the end of the file and widens it 16 times
    at a time (up to *cap*) while it holds fewer lines than asked and does not
    reach the start of the file. One line more than asked is read, so a
    first line cut by the window edge is never returned. ``next_offset`` is
    the file size measured for the read.
    """
    if lines <= 0:
        raise ValueError("lines must be positive")
    window = min(_TAIL_WINDOW, cap)
    while True:
        r = read_log(path, run_cmd, tail_lines=lines + 1, max_bytes=window, local=local)
        got = _split_lines(r.content)
        if len(got) > lines:
            return LogRead("".join(got[-lines:]), r.next_offset, True, r.size)
        if r.size is None or r.size <= window:
            return LogRead(r.content, r.next_offset, False, r.size)
        if window >= cap:
            # The window starts inside a line; keep it only if it is all there is.
            kept = got[1:] if len(got) > 1 else got
            return LogRead("".join(kept), r.next_offset, True, r.size)
        window = min(window * 16, cap)


class LocationCache:
    """Bounded ``job_id -> LogLocation`` map, so follow polls skip the lookup.

    Where ``scontrol`` is denied the lookup is up to eight ``squeue`` calls,
    too many to repeat on every poll. Thread-safe; the oldest entry goes once
    *size* jobs are held.
    """

    def __init__(self, size: int = 128) -> None:
        self._size = size
        self._entries: OrderedDict[str, LogLocation] = OrderedDict()
        self._lock = threading.Lock()

    def get(self, job_id: str) -> LogLocation | None:
        with self._lock:
            return self._entries.get(job_id)

    def put(self, job_id: str, location: LogLocation) -> None:
        with self._lock:
            self._entries[job_id] = location
            self._entries.move_to_end(job_id)
            while len(self._entries) > self._size:
                self._entries.popitem(last=False)

    def drop(self, job_id: str) -> None:
        with self._lock:
            self._entries.pop(job_id, None)


def read_job_logs(
    job_id: str,
    run_cmd: RunCmd,
    *,
    local: bool,
    job_name: str | None = None,
    search_dirs: Sequence[str | SearchDir] = (),
    find_run_cmd: RunCmd | None = None,
    read_run_cmd: RunCmd | None = None,
    stdout_offset: int = 0,
    stderr_offset: int = 0,
    last_n: int | None = None,
    location: LogLocation | None = None,
    cache: LocationCache | None = None,
) -> JobLogChunk:
    """Find *job_id*'s log (unless *location* is given) and read what is new.

    With both offsets 0 and *last_n* set, the last *last_n* lines of each
    stream are returned; otherwise everything from the offset to the end of
    the file, through *read_run_cmd* (default *run_cmd*), so a caller can give
    an unbounded read a longer timeout. The returned offsets are the file
    sizes measured for the reads. stderr is read only when its path differs
    from stdout's; otherwise it is ``""`` and its offset is unchanged.

    A stream that cannot be read is ``""`` with its offset unchanged;
    :class:`LogUnreadableError` is raised only when every stream with a path
    failed. :class:`LogNotFoundError` and transport errors propagate.

    With a *cache*, every lookup is stored and a call with an offset above 0
    reads the stored location instead of looking up again; if that location
    cannot be read it is dropped and looked up once more. A call with both
    offsets 0 always looks up.
    """
    job_id = normalize_job_id(job_id)

    def read(loc: LogLocation) -> JobLogChunk:
        return _read_streams(
            loc,
            run_cmd,
            local=local,
            read_run_cmd=read_run_cmd,
            stdout_offset=stdout_offset,
            stderr_offset=stderr_offset,
            last_n=last_n,
        )

    if location is not None:
        return read(location)
    if cache is not None and (stdout_offset or stderr_offset):
        cached = cache.get(job_id)
        if cached is not None:
            try:
                return read(cached)
            except LogUnreadableError:
                cache.drop(job_id)
    location = resolve_log_paths(
        job_id,
        run_cmd,
        job_name=job_name,
        search_dirs=search_dirs,
        find_run_cmd=find_run_cmd,
    )
    if cache is not None:
        cache.put(job_id, location)
    return read(location)


def _read_streams(
    location: LogLocation,
    run_cmd: RunCmd,
    *,
    local: bool,
    read_run_cmd: RunCmd | None,
    stdout_offset: int,
    stderr_offset: int,
    last_n: int | None,
) -> JobLogChunk:
    tail = last_n if stdout_offset == 0 and stderr_offset == 0 else None
    forward_run = read_run_cmd or run_cmd

    def read(path: str, offset: int) -> LogRead:
        if tail is not None:
            return read_tail_lines(path, run_cmd, tail, local=local)
        return read_log(
            path, forward_run, offset=offset, max_bytes=sys.maxsize, local=local
        )

    streams = [(location.stdout, stdout_offset)]
    if location.stderr != location.stdout:
        streams.append((location.stderr, stderr_offset))
    results: list[tuple[str, int]] = []
    failures: list[LogUnreadableError] = []
    for path, offset in streams:
        if path is None:
            results.append(("", offset))
            continue
        try:
            r = read(path, offset)
        except LogUnreadableError as exc:
            failures.append(exc)
            results.append(("", offset))
            continue
        results.append((r.content, r.next_offset))
    if failures and len(failures) == sum(1 for p, _ in streams if p is not None):
        raise failures[0]

    (stdout, out_offset), *rest = results
    stderr, err_offset = rest[0] if rest else ("", stderr_offset)
    return JobLogChunk(stdout, stderr, out_offset, err_offset, location)


def job_log_details(
    job_id: str,
    run_cmd: RunCmd,
    *,
    local: bool,
    job_name: str | None = None,
    search_dirs: Sequence[str | SearchDir] = (),
    find_run_cmd: RunCmd | None = None,
    read_run_cmd: RunCmd | None = None,
    skip_content: bool = False,
) -> dict[str, str | list[str] | None]:
    """A job's log paths and whole content, for the workflow runner.

    The dict shape of ``WorkflowJobExecutor.get_job_output_detailed``:
    ``found_files`` (the distinct resolved paths), ``primary_log`` (stdout,
    else stderr), ``output`` / ``error`` (read to the end unless
    *skip_content*; the error message when no stream could be read),
    ``slurm_log_dir`` and ``searched_dirs`` (what was tried, when nothing was
    found). Transport errors propagate.
    """
    slurm_log_dir = os.environ.get("SLURM_LOG_DIR")
    try:
        location = resolve_log_paths(
            job_id,
            run_cmd,
            job_name=job_name,
            search_dirs=search_dirs,
            find_run_cmd=find_run_cmd,
        )
    except LogNotFoundError as exc:
        return {
            "found_files": [],
            "primary_log": None,
            "output": "",
            "error": "",
            "slurm_log_dir": slurm_log_dir,
            "searched_dirs": list(exc.tried),
        }
    output = error = ""
    if not skip_content:
        try:
            chunk = read_job_logs(
                job_id,
                run_cmd,
                local=local,
                read_run_cmd=read_run_cmd,
                location=location,
            )
            output, error = chunk.stdout, chunk.stderr
        except LogUnreadableError as exc:
            output = str(exc)
    paths = [p for p in (location.stdout, location.stderr) if p]
    return {
        "found_files": list(dict.fromkeys(paths)),
        "primary_log": location.stdout or location.stderr,
        "output": output,
        "error": error,
        "slurm_log_dir": slurm_log_dir,
        "searched_dirs": [],
    }
