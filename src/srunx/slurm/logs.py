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
interpreted by a shell. Over SSH every command is handed to the account's
login shell, which may be csh / tcsh: those cannot carry a newline through
quotes and expand ``!`` followed by a character as a history event even in
``-c`` mode. So the scripts are single lines without such a ``!``, and paths
and names travel escaped (see :func:`_wire`). A login profile may also print
on stdout, so the searches, the ``$HOME`` lookup and every read print marker
lines carrying a token new for each call, and only the output after (and,
for reads, before) them is used; SLURM answers are parsed record by record
and ignore lines that are not one. A runner that raises
:class:`~srunx.common.exceptions.TransportError` means the cluster gave no
answer; that error propagates instead of being reported as a missing or
unreadable log.
"""

from __future__ import annotations

import contextlib
import errno
import fnmatch
import os
import re
import secrets
import stat
import sys
import threading
from collections import OrderedDict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import BinaryIO, Literal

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

    @property
    def searched(self) -> bool:
        """The paths came from a directory search, so reads pass ``owned=True``.

        A search accepts only regular files of yours, but someone may replace
        one after it was found (see :func:`read_log`).
        """
        return self.source in ("workdir", "pattern")


@dataclass(frozen=True)
class LogRead:
    content: str
    next_offset: int
    truncated: bool
    size: int | None
    # The file was shorter than the offset asked for (rewritten, e.g. by a
    # requeued job), so it was read from the start.
    reset: bool = False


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
    # A stream was shorter than its offset and was read from the start.
    restarted: bool = False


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

# Slurm's NO_VAL: what ``%a`` becomes in the record of an array's pending tasks.
_NO_VAL = "4294967294"


class _NoUsableRecord(Exception):
    """The source knows the job, but none of its records can name its log.

    ``final``: the source said the job has no log yet (a pending array task),
    so the lookup ends instead of searching directories for it.
    """

    def __init__(self, reason: str, *, final: bool = False) -> None:
        super().__init__(reason)
        self.final = final


@dataclass(frozen=True)
class _Record:
    """One job record of a source, with what decides whether it may be used."""

    facts: _JobFacts
    task: str | None = None  # array task id as reported; None: not an array task
    pending: bool = False


def _single_task(task: str | None) -> bool:
    return task is not None and task.isdigit() and task != _NO_VAL


_TASK_SPAN = re.compile(r"([0-9]+)(?:-([0-9]+))?")


def _digits_key(digits: str) -> tuple[int, str]:
    """Orders digit strings by value without ``int()`` (job ids stay strings)."""
    digits = digits.lstrip("0") or "0"
    return len(digits), digits


def _lists_task(spec: str | None, task: str) -> bool:
    """Whether the task list *spec* (``3-9``, ``[1,4-6%2]``) names *task*.

    A list in another form (Slurm's hex bitmap of a very large array) names
    nothing, so the lookup goes on as for any other record.
    """
    if not spec:
        return False
    body = spec.removeprefix("[").removesuffix("]").split("%", 1)[0]
    for part in body.split(","):
        m = _TASK_SPAN.fullmatch(part)
        if m and _digits_key(m[1]) <= _digits_key(task) <= _digits_key(m[2] or m[1]):
            return True
    return False


def _pick(records: Sequence[_Record], job_id: str) -> _JobFacts | None:
    """The record whose log paths belong to *job_id*.

    A record of several array tasks (``ArrayTaskId=3-9``, ``123_[3-9]``) or
    with Slurm's NO_VAL task id never names a log: its ``%a`` is a range or
    4294967294, as with array states, where range rows never decide a single
    task. For an array's own id the started task with the lowest id is used.
    Raises :class:`_NoUsableRecord` when the source knows the job but no
    record fits; a final one when a pending record lists the requested task.
    """
    if not records:
        return None
    req_array, req_task = _requested_array_ids(job_id)
    if req_task is not None:
        for r in records:
            if r.task == req_task and r.facts.array_job_id in (None, req_array):
                return r.facts
        if all(r.task is None and r.facts.array_job_id is None for r in records):
            # The source answered for the task without array fields; the
            # requested id fills %A / %a (see _finalize).
            return records[0].facts
        if any(
            r.pending
            and r.facts.array_job_id in (None, req_array)
            and _lists_task(r.task, req_task)
            for r in records
        ):
            raise _NoUsableRecord(f"task {job_id} has not started", final=True)
        raise _NoUsableRecord(f"no record of task {job_id}")

    array = [
        r for r in records if r.task is not None and r.facts.array_job_id == job_id
    ]
    if not array:
        usable = [r for r in records if r.task is None or _single_task(r.task)]
        own = [r for r in usable if r.facts.own_id == job_id]
        if own or usable:
            return (own or usable)[0].facts
        raise _NoUsableRecord("only records of several array tasks")
    started = [r for r in array if _single_task(r.task) and not r.pending]
    if started:
        # Digit strings of different lengths: shorter is lower (no int()).
        return min(started, key=lambda r: (len(r.task or ""), r.task or "")).facts
    tasks = ", ".join(dict.fromkeys(r.task or "" for r in array))
    raise _NoUsableRecord(
        f"array job {job_id} has no started task (tasks {tasks}); use {job_id}_<task>"
    )


def _scontrol_record(block: str) -> _Record:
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
        m = re.search(r"\bJobState=(\S+)", stripped)
        if m:
            values["JobState"] = m.group(1)
        m = re.search(r"UserId=([^(\s]+)", stripped)
        if m:
            values["UserId"] = m.group(1)
    task = _clean(values.get("ArrayTaskId"))
    facts = _JobFacts(
        stdout=_clean(values.get("StdOut")),
        stderr=_clean(values.get("StdErr")),
        workdir=_clean(values.get("WorkDir")),
        name=_clean(values.get("JobName")),
        user=_clean(values.get("UserId")),
        own_id=_clean(values.get("JobId")),
        array_job_id=_clean(values.get("ArrayJobId")),
        array_task_id=task if _single_task(task) else None,
    )
    return _Record(facts, task, values.get("JobState") == "PENDING")


def _from_scontrol(job_id: str, run_cmd: RunCmd) -> _JobFacts | None:
    out, rc = _run(run_cmd, ["scontrol", "show", "job", job_id])
    if rc != 0:
        return None
    # One record per array task Slurm keeps apart (its pending tasks share
    # one); text before the first record, such as a login banner, is not one,
    # and neither is a record whose first line login output was glued to.
    blocks = re.split(r"(?m)^(?=[ \t]*JobId=)", out)
    records = [_scontrol_record(b) for b in blocks if re.match(r"[ \t]*JobId=", b)]
    return _pick(records, job_id)


# Each field is followed by this separator, so a row splits into exactly one
# part per field plus an empty tail; any other count (a login banner, a value
# containing the separator) is not used.
_SQUEUE_SEP = "|srunx|"
_SQUEUE_FIELDS = (
    ("JobID", 64),
    ("ArrayJobID", 64),
    ("ArrayTaskID", 1024),
    ("StateCompact", 32),
    ("UserName", 256),
    ("Name", 1024),
    ("WorkDir", 4096),
    ("StdOut", 4096),
    ("StdErr", 4096),
)


def _from_squeue(job_id: str, run_cmd: RunCmd) -> _JobFacts | None:
    # One call for every field, so the values of different rows cannot mix.
    # Pending tasks of an array are left on one row (a range, never used).
    fmt = ",".join(f"{name}:{width}{_SQUEUE_SEP}" for name, width in _SQUEUE_FIELDS)
    out, rc = _run(run_cmd, ["squeue", "-h", "-j", job_id, "-O", fmt])
    if rc != 0:
        return None
    records: list[_Record] = []
    for line in out.split("\n"):
        parts = line.split(_SQUEUE_SEP)
        if len(parts) != len(_SQUEUE_FIELDS) + 1 or parts[-1].strip():
            continue
        jid, array_job_id, task, state, user, name, workdir, stdout, stderr = (
            _clean(p) for p in parts[:-1]
        )
        if jid is None:
            continue
        if task is None:
            array_job_id = None  # squeue reports a plain job's own id here
        facts = _JobFacts(
            stdout=stdout,
            stderr=stderr,
            workdir=workdir,
            name=name,
            user=user,
            own_id=jid if jid.isdigit() else None,
            array_job_id=array_job_id,
            array_task_id=task if _single_task(task) else None,
        )
        records.append(_Record(facts, task, state == "PD"))
    if not any(r.facts.stdout or r.facts.stderr for r in records):
        return None
    return _pick(records, job_id)


_SACCT_JOB_ID = re.compile(r"\d+(?:_(?:\d+|\[[^\]]*\]))?")


def _sacct_rows(out: str, rc: int, width: int) -> list[list[str]]:
    """Rows of *width* fields starting with a job id; anything else is not a row.

    The job id comes first so that login output glued to the first line (a
    profile that printed without a final newline) spoils the field that is
    checked, and the row is dropped instead of yielding a wrong path.
    """
    if rc != 0:
        return []
    rows = []
    for line in out.split("\n"):
        row = [f.strip() for f in line.split("|")]
        if len(row) == width and _SACCT_JOB_ID.fullmatch(row[0]):
            rows.append(row)
    return rows


def _from_sacct(job_id: str, run_cmd: RunCmd) -> _JobFacts | None:
    base = ["sacct", "-j", job_id, "-X", "-n", "-P", "-o"]
    out, rc = _run(
        run_cmd, [*base, "JobID,JobIDRaw,StdOut,StdErr,WorkDir,JobName,User"]
    )
    rows = _sacct_rows(out, rc, 7)
    if not rows:
        # Older Slurm: sacct has no StdOut / StdErr fields.
        out, rc = _run(run_cmd, [*base, "JobID,JobIDRaw,WorkDir,JobName,User"])
        rows = [
            [jid, raw, "", "", *rest] for jid, raw, *rest in _sacct_rows(out, rc, 5)
        ]
    records: list[_Record] = []
    for jid, raw, stdout, stderr, workdir, name, user in rows:
        task = array_task(jid)
        facts = _JobFacts(
            stdout=_clean(stdout),
            stderr=_clean(stderr),
            workdir=_clean(workdir),
            name=_clean(name),
            user=_clean(user),
            own_id=raw if raw.isdigit() else None,
            array_job_id=base_job_id(jid) if task is not None else None,
            array_task_id=task if _single_task(task) else None,
        )
        # A task has its own row once it started; pending ones share a range row.
        records.append(_Record(facts, task, task is not None and task[:1] == "["))
    return _pick(records, job_id)


def _token() -> str:
    """A marker no login banner, log line or job can contain in advance."""
    return secrets.token_hex(8)


def _after_marker(out: str, marker: str) -> list[str] | None:
    """The lines after the first line that is exactly *marker*, if any."""
    lines = out.split("\n")
    try:
        return lines[lines.index(marker) + 1 :]
    except ValueError:
        return None


def _has_control(text: str) -> bool:
    return any(ord(c) < 0x20 or 0x7F <= ord(c) <= 0x9F for c in text)


def _wire(value: str) -> str:
    """*value* as an argument to one of the scripts: printable ASCII, no ``!``.

    Every other byte, ``!`` and ``\\`` become ``\\0ooo`` octal escapes, which
    the script turns back with ``printf %b``. So a path with a newline or a
    ``!`` in it reaches a csh login shell as plain characters it leaves alone.
    """
    out: list[str] = []
    for byte in value.encode("utf-8", "surrogateescape"):
        if 0x20 <= byte < 0x7F and byte not in b"!\\":
            out.append(chr(byte))
        else:
            out.append(f"\\0{byte:03o}")
    return "".join(out)


# Shell code turning the escapes of _wire back (an argument without a
# backslash has none, and is left alone without a subshell).
_UNWIRE = 'case $a in *\\\\*) a=$(printf "%bx" "$a"); a=${a%x};; esac'

# Prints the marker on a line of its own (a login profile may have left a
# line unfinished), then the matches newest first. Every argument after the
# marker comes through _wire. The search root is followed when it is a
# symlink (-H), nothing below it is. Only regular files of the user running
# it count, whose path has no control character: a name with a newline in it
# cannot pose as another path, and a file planted by someone else in a shared
# directory is not a candidate. One line, and its only ``!`` is followed by a
# blank, for csh login shells (see the module docstring).
_FIND_SCRIPT = (
    f'm=$1; shift; for a in "$@"; do shift; {_UNWIRE}; set -- "$@" "$a"; done; '
    'u=$(id -u) || exit 1; printf "\\n%s\\n" "$m"; '
    'exec find -H "$@" -uid "$u" ! -path "*[[:cntrl:]]*" -exec ls -t -- {} +'
)


def _find_newest(
    run_cmd: RunCmd,
    directory: str,
    names: Sequence[str],
    *,
    depth: int,
    keep: Sequence[str] | None = None,
) -> list[str]:
    """Your files under *directory* matching any of *names*, newest first.

    *names* go to ``find -name``; a found file is kept when its name matches
    one of *keep* (default *names*) in Python as well.
    """
    root = directory.rstrip("/") or "/"
    marker = _token()
    argv = ["sh", "-c", _FIND_SCRIPT, "sh", marker, _wire(root)]
    argv += ["-maxdepth", str(depth), "-type", "f", "("]
    for i, name in enumerate(names):
        if i:
            argv.append("-o")
        argv += ["-name", _wire(name)]
    argv.append(")")
    # The exit status is not checked: find exits 1 when one subdirectory is
    # unreadable, and the matches it printed are still real files.
    out, _ = _run(run_cmd, argv)
    lines = _after_marker(out, marker)
    prefix = root if root == "/" else root + "/"
    found: list[str] = []
    for line in lines or ():
        # U+FFFD: a name that is not UTF-8, decoded with errors="replace",
        # which no later read could open under the name received.
        if not line.startswith(prefix) or _has_control(line) or "\ufffd" in line:
            continue
        parts = line[len(prefix) :].split("/")
        if len(parts) > depth or any(p in {"", ".", ".."} for p in parts):
            continue
        if any(fnmatch.fnmatchcase(parts[-1], n) for n in keep or names):
            found.append(line)
    return found


def _ids(job_id: str, own_id: str | None) -> list[str]:
    """*job_id*, and its own id when that differs (an array task's ``%j``)."""
    return list(dict.fromkeys(i for i in (job_id, own_id) if i))


def _id_names(ids: Sequence[str]) -> tuple[list[str], list[str]]:
    """``find`` names and the exact names of files named after one of *ids*.

    Exact: the id at the start or after a non-digit, then a dot or the end.
    ``[!0-9]`` would be a csh history event, so ``find`` gets wider names
    and the exact ones (``fnmatch``'s ``[!...]``) are checked in Python.
    """
    wide = [n for i in ids for n in (f"*{i}.*", f"*{i}")]
    exact = [n for i in ids for n in (f"*[!0-9]{i}.*", f"{i}.*", f"*[!0-9]{i}")]
    return wide, exact


def _pattern_names(ids: Sequence[str]) -> list[str]:
    """Usual log names of *ids*.

    An array task keeps its ``123_4`` name (``%A_%a``) next to its own id
    (``%j``): which one a log is named after depends on the job's ``--output``.
    """
    names: list[str] = []
    for ident in ids:
        names += [f"*_{ident}.log", f"*_{ident}.out", f"slurm-{ident}.out"]
        names += [f"slurm-{ident}.err", f"job_{ident}.log", f"{ident}.log"]
    return names


def _basename(path: str) -> str:
    return path.rsplit("/", 1)[-1]


def _dirname(path: str) -> str:
    return path.rsplit("/", 1)[0]


def _is_stderr_name(path: str) -> bool:
    return _basename(path).endswith((".err", ".error", ".stderr"))


def _split_streams(files: list[str]) -> tuple[str | None, str | None]:
    stdout = next((f for f in files if not _is_stderr_name(f)), None)
    stderr = next((f for f in files if _is_stderr_name(f)), None)
    return stdout, stderr


_HOME_SCRIPT = 'printf "\\nsrunx-home-%s=%s\\n" "$1" "$HOME"'


def _home_dir(run_cmd: RunCmd) -> str | None:
    """``$HOME`` of the machine *run_cmd* runs on.

    Read from a marker line, so output of a login profile cannot mix in.
    """
    token = _token()
    out, rc = _run(run_cmd, ["sh", "-c", _HOME_SCRIPT, "sh", token])
    if rc != 0:
        return None
    marker = f"srunx-home-{token}="
    for line in out.split("\n"):
        if line.startswith(marker):
            home = line[len(marker) :]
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
    not a default: another user can plant ``*_<id>.log`` there (only your own
    files are accepted anyway, see :func:`resolve_log_paths`).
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

    Paths Slurm reports are used as they are. The two searches accept only
    regular files owned by the user running them, whose path has no control
    character, under the directory searched (a symlinked search root is
    followed, nothing below it is); reads check that again (see
    :func:`read_log`'s ``owned``). In the pattern search a file named after
    *job_name* wins for its stream (stdout or stderr), and the other stream
    then comes only from that file's directory; without one each stream takes
    the first match. Raises :class:`LogNotFoundError` listing every
    source consulted, at once when a source reports the job as a pending
    array task.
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
        try:
            facts = fetch(job_id, run_cmd)
        except _NoUsableRecord as exc:
            tried.append(f"{source}: {exc}")
            if exc.final:
                # No log exists yet; searching (a deep find over SSH on every
                # follow poll) could only find another job's file.
                raise LogNotFoundError(job_id, tried) from None
            continue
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

    ids = _ids(job_id, own_id)
    if workdir and workdir.startswith("/"):
        wide, exact = _id_names(ids)
        files = _find_newest(find_run, workdir, wide, depth=3, keep=exact)
        stdout, stderr = _split_streams(files)
        if stdout or stderr:
            return LogLocation(stdout, stderr, "workdir", workdir)
        tried.append(f"workdir: nothing named after the job id under {workdir}")
    else:
        tried.append("workdir: unknown")

    dirs, home_unknown = _absolute_dirs(search_dirs, run_cmd)
    note = "; home directory unknown" if home_unknown else ""
    if dirs:
        names = _pattern_names(ids)
        named: list[str] = []
        if safe_name:
            named = [f"{safe_name}_{i}.{ext}" for i in ids for ext in ("log", "out")]
        seen: list[str] = []
        for d in dirs:
            seen += _find_newest(find_run, d.path, [*named, *names], depth=d.depth)
            # Without a job name the first directory with a match is the
            # answer; with one, later directories may hold a file named so.
            if seen and (not named or any(_basename(f) in named for f in seen)):
                break
        if seen:
            own = [f for f in seen if _basename(f) in named]
            if own:
                # The other stream only from the named file's own directory:
                # a slurm-<id>.err elsewhere may be another job with that id.
                home = _dirname(own[0])
                seen = [f for f in seen if _dirname(f) == home]
            own_out, own_err = _split_streams(own)
            first_out, first_err = _split_streams(seen)
            return LogLocation(
                own_out or first_out, own_err or first_err, "pattern", workdir
            )
        tried.append("pattern: no match in " + ", ".join(d.path for d in dirs) + note)
    else:
        tried.append("pattern: no search directories" + note)

    raise LogNotFoundError(job_id, tried)


# --- bounded reading ------------------------------------------------------

# One fixed script per read; the token, mode, owner check, offset, cap and
# path (through _wire) travel as positional parameters, so the path is never
# parsed by a shell. With the owner check (a path a search found) the file
# must be a regular file of the user running it, not a symlink, at the time
# of the read. It measures the file, then prints a header line
# ``srunx-log-<token> size start length reset``, the window of the measured
# bytes and an end line ``srunx-log-end-<token> size-after``. Output of a
# login shell around it (over SSH every command runs in one) is cut off by
# those two lines, which only this call prints: the token is new for every
# read, and each starts on a line of its own. A file shorter than the offset
# was rewritten and is read from the start, as ``tail -f`` does; the size
# measured after the read tells a file cut while it was read (see read_log).
# One line without a ``!``, for csh login shells (see the module docstring).
_NOT_YOURS = "not a regular file owned by you"
_READ_SCRIPT = (
    "t=$1; m=$2; o=$3; off=$4; max=$5; a=$6; "
    f"{_UNWIRE}; p=$a; "
    'if [ "$o" = 1 ]; then '
    f'if [ -L "$p" ]; then echo "{_NOT_YOURS}" >&2; exit 5; fi; '
    f'[ -f "$p" ] && [ -O "$p" ] || {{ echo "{_NOT_YOURS}" >&2; exit 5; }}; '
    "fi; "
    's=$(wc -c < "$p") || exit 3; s=${s##* }; '
    '[ "$s" -ge 0 ] 2>/dev/null || '
    '{ echo "could not determine file size" >&2; exit 4; }; s=$((s)); '
    'r=0; if [ "$m" = tail ]; then st=0; n=$s; '
    'if [ "$s" -gt "$max" ]; then st=$((s - max)); n=$max; fi; '
    'else if [ "$off" -gt "$s" ]; then off=0; r=1; fi; st=$off; n=$((s - off)); '
    'if [ "$n" -gt "$max" ]; then n=$max; fi; fi; '
    'printf "\\nsrunx-log-%s %s %s %s %s\\n" "$t" "$s" "$st" "$n" "$r"; '
    'if [ "$n" -gt 0 ]; then tail -c "+$((st + 1))" -- "$p" | head -c "$n"; fi; '
    'e=$(wc -c < "$p") && e=${e##* } && [ "$e" -ge 0 ] 2>/dev/null || e=-; '
    'printf "\\nsrunx-log-end-%s %s\\n" "$t" "$e"'
)

# Offsets and caps beyond this are cut to it before they reach the cluster's
# 64-bit shell arithmetic; no file is that large.
_MAX_POSITION = 1 << 62
_DIGITS = re.compile(r"[0-9]+")


def _checked(run_cmd: RunCmd, argv: Sequence[str]) -> tuple[str, str, int]:
    try:
        return run_cmd(argv)
    except TransportError:
        raise  # no answer from the cluster: not a fact about the file
    except Exception as exc:  # noqa: BLE001 - surfaced as unreadable by the caller
        return "", str(exc), 1


@dataclass(frozen=True)
class _Window:
    content: str
    size: int
    start: int
    length: int
    reset: bool
    size_after: int | None  # measured after the read; None: unknown

    @property
    def cut(self) -> bool:
        """The file became shorter than the window while it was read."""
        return (
            self.size_after is not None and self.size_after < self.start + self.length
        )


def _last_line(text: str) -> str:
    lines = [line.strip() for line in text.split("\n") if line.strip()]
    return lines[-1] if lines else ""


def _read_window(
    run_cmd: RunCmd,
    path: str,
    *,
    tail: bool,
    offset: int,
    max_bytes: int,
    owned: bool,
) -> _Window:
    """Run :data:`_READ_SCRIPT` on *path* and cut its window out of the output."""
    token = _token()
    argv = ["sh", "-c", _READ_SCRIPT, "sh", token, "tail" if tail else "forward"]
    argv += ["1" if owned else "0", str(offset), str(max_bytes), _wire(path)]
    out, err, rc = _checked(run_cmd, argv)
    head, end_mark = f"\nsrunx-log-{token} ", f"\nsrunx-log-end-{token} "
    pos = out.find(head)
    if pos < 0:
        raise LogUnreadableError(path, _last_line(err) or f"exit status {rc}")
    nl = out.find("\n", pos + len(head))
    end = out.rfind(end_mark)
    fields = out[pos + len(head) : nl].split() if nl > 0 else []
    after = out[end + len(end_mark) :].split("\n", 1)[0].strip() if end >= 0 else ""
    if (
        end < nl
        or len(fields) != 4
        or not all(_DIGITS.fullmatch(f) for f in fields)
        or not (_DIGITS.fullmatch(after) or after == "-")
    ):
        raise LogUnreadableError(path, "incomplete output from the read")
    size, first, length, reset = (int(f) for f in fields)
    size_after = int(after) if after != "-" else None
    return _Window(out[nl + 1 : end], size, first, length, reset == 1, size_after)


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


def _cut_twice(f: BinaryIO) -> LogRead:
    """Cut again while it was read the second time: nothing was read from a
    known start, so the next read starts over at 0 (as over SSH)."""
    return LogRead("", 0, True, os.fstat(f.fileno()).st_size, True)


def _read_local(
    path: str, *, offset: int, max_bytes: int, tail_lines: int | None, owned: bool
) -> LogRead:
    try:
        # O_NONBLOCK: opening a FIFO must not wait for a writer.
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as exc:
        # ELOOP is what O_NOFOLLOW reports for a symlink.
        if exc.errno == errno.ELOOP:
            raise LogUnreadableError(path, "refusing to follow a symlink") from exc
        raise LogUnreadableError(path, exc.strerror or str(exc)) from exc
    try:
        with os.fdopen(fd, "rb") as f:
            st = os.fstat(f.fileno())
            if owned and not (stat.S_ISREG(st.st_mode) and st.st_uid == os.geteuid()):
                raise LogUnreadableError(path, _NOT_YOURS)
            size = st.st_size
            if size == 0:
                # Shorter than a forward offset: rewritten, as over SSH. No
                # seek here, so an empty FIFO is not an error.
                return LogRead("", 0, False, 0, tail_lines is None and offset > 0)
            if tail_lines is not None:
                # Bounded to the measured size: bytes appended since belong
                # to the next call (next_offset is ``size``).
                want = min(max_bytes, size)
                f.seek(size - want)
                data = f.read(want)
                reset = False
                if len(data) < want:
                    # Cut while it was read (rewritten): the new file's end.
                    size = os.fstat(f.fileno()).st_size
                    want = min(max_bytes, size)
                    f.seek(size - want)
                    data = f.read(want)
                    if len(data) < want:
                        return _cut_twice(f)
                    reset = True
                text = data.decode("utf-8", "replace")
                cut = size > max_bytes
                lines = _split_lines(text)
                if len(lines) > tail_lines:
                    text = "".join(lines[-tail_lines:])
                    cut = True
                return LogRead(text, size - want + len(data), cut, size, reset)
            reset = offset > size
            if reset:
                offset = 0  # the file was rewritten: start over, as tail -f does
            if offset == size:
                return LogRead("", size, False, size, reset)
            f.seek(offset)
            want = min(max_bytes, size - offset)
            data = f.read(want)
            if len(data) < want:
                # Cut while it was read (rewritten): the new file from the start.
                size = os.fstat(f.fileno()).st_size
                want = min(max_bytes, size)
                f.seek(0)
                data = f.read(want)
                if len(data) < want:
                    return _cut_twice(f)
                offset, reset = 0, True
            next_offset = offset + len(data)
            return LogRead(
                data.decode("utf-8", "replace"),
                next_offset,
                next_offset < size,
                size,
                reset,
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
    owned: bool = False,
) -> LogRead:
    """Read at most *max_bytes* of *path*, capped where the file lives.

    With *tail_lines* the last that many lines are returned (``offset`` is
    ignored) and ``next_offset`` is the file size, so a follow-up call with
    ``offset=next_offset`` continues from the end. Otherwise bytes from
    *offset* onward are returned; when the file is shorter than *offset* it
    was rewritten (a requeued job), so it is read from the start and
    ``reset`` is true. A file that became shorter than the window while it
    was read is read once more (forward: from its start; tail: its last
    lines), also with ``reset`` true, so ``next_offset`` never points past
    what was read; if it is cut again during that read, the content is empty
    and ``next_offset`` is 0, so the next read starts over. A rewrite is seen
    only by that size, as with ``tail -f``: one that grew past the window
    again before it was measured is not. ``truncated`` is true when more
    data remains (forward read) or was dropped (tail read). Offsets and caps
    above 2**62 count as 2**62.

    ``owned=True`` (a path a search found, which someone may have replaced
    since) reads only a regular file of the user running the read; a symlink
    or another user's file raises :class:`LogUnreadableError`. Over SSH the
    check runs just before the file is opened by path; a swap in that gap
    needs write access to the log's directory, which already allows
    redirecting the paths Slurm reports (read unchecked).

    ``local=True`` reads the file in this process with ``O_NOFOLLOW`` (a
    symlink as the final component is refused, with no gap between check and
    open) and applies the bounds and the owner check to the opened file;
    *run_cmd* is not used. Otherwise one script run through *run_cmd* checks
    and measures the file and returns the bounded window between two marker
    lines (see :data:`_READ_SCRIPT`), so output of a login shell is not taken
    for log content.
    """
    if max_bytes <= 0:
        raise ValueError("max_bytes must be positive")
    if offset < 0:
        raise ValueError("offset must not be negative")
    if tail_lines is not None and tail_lines <= 0:
        raise ValueError("tail_lines must be positive")
    offset, max_bytes = min(offset, _MAX_POSITION), min(max_bytes, _MAX_POSITION)

    if local:
        return _read_local(
            path,
            offset=offset,
            max_bytes=max_bytes,
            tail_lines=tail_lines,
            owned=owned,
        )

    def window(*, tail: bool, offset: int) -> _Window:
        return _read_window(
            run_cmd, path, tail=tail, offset=offset, max_bytes=max_bytes, owned=owned
        )

    # A tail read is a window over the measured bytes only; ``tail -c N``
    # alone would also return bytes appended after the size was taken.
    tail = tail_lines is not None
    w = window(tail=tail, offset=0 if tail else offset)
    reset = w.reset
    if w.cut:
        # Rewritten while it was read: what arrived may be short or mixed,
        # and the old size must not become the next offset. The new file is
        # read again: a forward read from its start, a tail read at its end.
        w, reset = window(tail=tail, offset=0), True
        if w.cut:
            # Cut again: nothing was read from a known start; start over at 0.
            return LogRead("", 0, True, w.size_after, True)

    if tail_lines is not None:
        content, truncated = w.content, w.size > max_bytes
        lines = _split_lines(content)
        if len(lines) > tail_lines:
            content = "".join(lines[-tail_lines:])
            truncated = True
        return LogRead(content, w.size, truncated, w.size, reset)

    next_offset = w.start + w.length
    return LogRead(w.content, next_offset, next_offset < w.size, w.size, reset)


_TAIL_WINDOW = 64 * 1024
TAIL_CAP = 16 * 1024 * 1024


def read_tail_lines(
    path: str,
    run_cmd: RunCmd,
    lines: int,
    *,
    local: bool,
    cap: int = TAIL_CAP,
    owned: bool = False,
) -> LogRead:
    """The last *lines* lines of *path*, reading at most *cap* bytes.

    Starts with a 64 KiB window at the end of the file and widens it 16 times
    at a time (up to *cap*) while it holds fewer lines than asked and does not
    reach the start of the file. One line more than asked is read, so a
    first line cut by the window edge is never returned. ``next_offset`` is
    the file size measured for the read. *owned* as for :func:`read_log`.
    """
    if lines <= 0:
        raise ValueError("lines must be positive")
    window = min(_TAIL_WINDOW, cap)
    reset = False  # a window read found the file rewritten
    while True:
        r = read_log(
            path,
            run_cmd,
            tail_lines=lines + 1,
            max_bytes=window,
            local=local,
            owned=owned,
        )
        reset = reset or r.reset
        got = _split_lines(r.content)
        if len(got) > lines:
            return LogRead("".join(got[-lines:]), r.next_offset, True, r.size, reset)
        if r.size is None or r.size <= window:
            return LogRead(r.content, r.next_offset, False, r.size, reset)
        if window >= cap:
            # The window starts inside a line; keep it only if it is all there is.
            kept = got[1:] if len(got) > 1 else got
            return LogRead("".join(kept), r.next_offset, True, r.size, reset)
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
    failed, or any stream of a location a search found (its files are read
    only while they are regular files of yours, see :func:`read_log`).
    :class:`LogNotFoundError` and transport errors propagate.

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
    owned = location.searched

    def read(path: str, offset: int) -> LogRead:
        if tail is not None:
            return read_tail_lines(path, run_cmd, tail, local=local, owned=owned)
        return read_log(
            path,
            forward_run,
            offset=offset,
            max_bytes=sys.maxsize,
            local=local,
            owned=owned,
        )

    streams = [(location.stdout, stdout_offset)]
    if location.stderr != location.stdout:
        streams.append((location.stderr, stderr_offset))
    results: list[tuple[str, int]] = []
    failures: list[LogUnreadableError] = []
    restarted = False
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
        restarted = restarted or r.reset
        results.append((r.content, r.next_offset))
    if failures and (
        owned or len(failures) == sum(1 for p, _ in streams if p is not None)
    ):
        # Searched files existed and were yours a moment ago: a failure means
        # one was replaced, so the location is not used at all.
        raise failures[0]

    (stdout, out_offset), *rest = results
    stderr, err_offset = rest[0] if rest else ("", stderr_offset)
    return JobLogChunk(stdout, stderr, out_offset, err_offset, location, restarted)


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
