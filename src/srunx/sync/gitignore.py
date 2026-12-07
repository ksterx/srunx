"""Paths git ignores under a mount, expressed as rsync excludes (issue #266).

A project mount is pushed to shared cluster hosts, so the files git ignores
there — env files holding credentials, virtualenvs, nested agent worktrees —
should not travel with it. Rather than re-implementing gitignore matching (the
two dialects differ: negation, ``**``, per-directory files, ``core.excludesFile``),
git itself is asked which paths it ignores:

    git -C <mount.local> ls-files -z --others --ignored --exclude-standard --directory

That lists only *untracked* paths, so a tracked file is still sent even when an
ignore rule matches it, exactly as git treats it. ``--directory`` collapses an
ignored directory into one ``dir/`` entry, which keeps the list short for a
``.venv`` holding tens of thousands of files.

Each path becomes an anchored rsync exclude (``/path``, ``/dir/``) in a file
passed with ``--exclude-from``. Anchoring matters: a bare ``.env`` would match
that name at every depth, including a tracked ``config/.env``. Excludes also
protect the destination copies from ``--delete``, so a mirror never deletes
remote files at ignored paths.

Fail closed, in both directions where it matters:

* Not a git work tree, or no ``git`` binary: nothing to filter, behaviour as
  before this feature.
* ``git`` fails inside a work tree (corrupt index, ``safe.directory``
  refusal, ...): the push fails with git's error instead of silently sending
  the files the user expected to stay local.
* A name containing a line break cannot be written to a line-based filter
  file, so the push fails naming the path rather than sending it.

One case is deliberately left unfiltered: a mount whose local root is itself
ignored (an extra mount for ``data/`` when ``data/`` is in ``.gitignore``). git
then reports only the root (``./``), and excluding the root would send nothing
from a mount the user configured precisely to send it. The root entry is
dropped, so such a mount syncs as it did before.
"""

from __future__ import annotations

import contextlib
import os
import re
import subprocess
import tempfile
from collections.abc import Iterator, Sequence
from pathlib import Path

from srunx.common import paths
from srunx.common.logging import get_logger
from srunx.common.statefile import read_json, update_json
from srunx.sync.errors import SyncAbortedError

__all__ = [
    "GITIGNORE_FILTER_MARKER",
    "GitIgnoreError",
    "claim_notice",
    "exclude_file",
    "ignored_paths",
    "notice_shown",
    "rsync_excludes",
    "summarize",
]

logger = get_logger(__name__)

# Stands in for the git-ignored paths in an exclude list that is reported or
# fingerprinted rather than passed to rsync. A stable marker rather than the
# expanded paths, so a newly ignored file does not count as a filter change
# and reset the upload manifest (see ``srunx.sync.manifest``).
GITIGNORE_FILTER_MARKER = "<git-ignored paths>"

# How many names a notice shows before eliding the rest.
_SAMPLE_SIZE = 5

# Bounds a pathological tree. A timeout is a failure like any other: the push
# stops rather than sending what git did not get to classify.
_GIT_TIMEOUT_SECONDS = 120

# Variables that would point git at a different repository than the one
# containing the mount — set, for instance, when srunx runs from a git hook.
_REPO_LOCATING_VARS = ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR")

_WILDCARD_RE = re.compile(r"[*?\[]")
_ESCAPE_RE = re.compile(r"([\\*?\[])")


class GitIgnoreError(SyncAbortedError):
    """The git-ignore filter could not be built, so nothing was sent."""


def _git_env() -> dict[str, str]:
    # C locale: the "not a git repository" check below reads git's message,
    # which is otherwise translated.
    env = {k: v for k, v in os.environ.items() if k not in _REPO_LOCATING_VARS}
    env["LC_ALL"] = "C"
    return env


def _run_git(root: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(  # noqa: S603
            ["git", "-C", str(root), *args],  # noqa: S607
            capture_output=True,
            env=_git_env(),
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise GitIgnoreError(
            f"git did not finish listing ignored files under {root} within "
            f"{_GIT_TIMEOUT_SECONDS}s, so nothing was sent. Set gitignore = false "
            "for this mount to sync without the filter."
        ) from exc


def _git_error(root: Path, proc: subprocess.CompletedProcess[bytes]) -> str:
    detail = os.fsdecode(proc.stderr).strip() or f"exit {proc.returncode}"
    return (
        f"Could not list git-ignored files under {root}: {detail}. Nothing was "
        "sent. Fix the repository, or set gitignore = false for this mount to "
        "sync without the filter."
    )


def ignored_paths(root: str | Path) -> list[str] | None:
    """Untracked paths git ignores under *root*, relative to it.

    Directories carry a trailing ``/``. Returns ``None`` when *root* is not in a
    git work tree, is not a directory, or ``git`` is not installed — the "no
    filter" answer. An empty list means a work tree with nothing ignored.

    Raises:
        GitIgnoreError: If git fails inside a work tree.
    """
    root = Path(root)
    if not root.is_dir():
        return None
    try:
        probe = _run_git(root, "rev-parse", "--is-inside-work-tree")
    except FileNotFoundError:
        return None
    if probe.returncode != 0:
        if b"not a git repository" in probe.stderr:
            return None
        raise GitIgnoreError(_git_error(root, probe))
    if probe.stdout.strip() != b"true":
        return None  # inside a .git directory or a bare repository

    listing = _run_git(
        root,
        "ls-files",
        "-z",
        "--others",
        "--ignored",
        "--exclude-standard",
        "--directory",
    )
    if listing.returncode != 0:
        raise GitIgnoreError(_git_error(root, listing))

    out: list[str] = []
    for raw in listing.stdout.split(b"\0"):
        if not raw:
            continue
        path = os.fsdecode(raw)
        # ``./`` is the root itself: git reports it when everything below the
        # root is ignored. The entries under it are listed as well, and the
        # root is never excluded — see the module docstring.
        if path in ("./", "."):
            continue
        out.append(path)
    return out


def rsync_excludes(paths_: Sequence[str]) -> list[str]:
    """Turn git's relative paths into anchored rsync exclude patterns.

    A name containing ``*``, ``?`` or ``[`` would be read by rsync as a
    wildcard, so those characters — and ``\\``, which becomes an escape
    character in a wildcard pattern — are backslash-escaped. Without any of
    them rsync compares the pattern as a plain string, and a backslash is
    left alone.

    Raises:
        GitIgnoreError: For a name containing a line break. rsync reads the
            filter file line by line (``\\r`` ends a line too), so the name
            cannot be expressed; sending the file instead would defeat the
            filter.
    """
    patterns: list[str] = []
    for path in paths_:
        if "\n" in path or "\r" in path:
            raise GitIgnoreError(
                f"The git-ignored path {path!r} contains a line break, which "
                "cannot be expressed as an rsync exclude, so nothing was sent. "
                "Rename or remove it, or set gitignore = false for this mount."
            )
        if _WILDCARD_RE.search(path):
            path = _ESCAPE_RE.sub(r"\\\1", path)
        patterns.append("/" + path)
    return patterns


@contextlib.contextmanager
def exclude_file(patterns: Sequence[str]) -> Iterator[str]:
    """Write *patterns* to a temporary ``--exclude-from`` file for one rsync run.

    Written as bytes so an undecodable filename round-trips to the exact bytes
    on disk. Removed when the block exits.
    """
    fd, name = tempfile.mkstemp(prefix="srunx-gitignore-", suffix=".rsync-filter")
    try:
        with os.fdopen(fd, "wb") as f:
            for pattern in patterns:
                f.write(os.fsencode(pattern) + b"\n")
        yield name
    finally:
        with contextlib.suppress(OSError):
            os.unlink(name)


def _display(path: str) -> str:
    # Local names only, but still printed to a terminal: keep control
    # characters escaped rather than emitted.
    return path if path.isprintable() else repr(path)[1:-1]


def summarize(paths_: Sequence[str]) -> str:
    """One line naming how many git-ignored paths were skipped, and how to opt out."""
    sample = [_display(p) for p in paths_[:_SAMPLE_SIZE]]
    if len(paths_) > _SAMPLE_SIZE:
        sample.append("…")
    return (
        f"Skipped {len(paths_)} git-ignored path(s) ({', '.join(sample)}). "
        "To send them, set gitignore = false on the mount in .srunx/config.toml "
        "or [sync] gitignore = false in your user config."
    )


def _notice_path() -> Path:
    return paths.state_dir() / "gitignore-notices.json"


def notice_shown(cluster: str, remote: str) -> bool:
    """Whether auto-sync already explained the filter for this target."""
    return remote in read_json(_notice_path()).get(cluster, [])


def claim_notice(cluster: str, remote: str) -> bool:
    """Return True the first time this is called for a ``(cluster, remote)`` target.

    Lets auto-sync explain the filter once per target and then stay quiet.
    Remembered in the state dir next to the approved sync targets; the
    check-and-record runs under the file's lock, so two concurrent syncs do not
    both print it.
    """
    if notice_shown(cluster, remote):
        return False
    claimed = False

    def add(data: dict) -> None:
        nonlocal claimed
        targets = data.setdefault(cluster, [])
        if remote not in targets:
            targets.append(remote)
            claimed = True

    update_json(_notice_path(), add)
    return claimed
