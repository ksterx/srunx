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
import unicodedata
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path

from srunx.common import paths
from srunx.common.logging import get_logger
from srunx.common.statefile import read_json, update_json
from srunx.sync.errors import SyncAbortedError

__all__ = [
    "GITIGNORE_FILTER_MARKER",
    "GitIgnoreError",
    "check_ignored",
    "claim_notice",
    "exclude_file",
    "ignored_paths",
    "notice_shown",
    "protect_rules",
    "push_skips",
    "root_ignored_notice",
    "root_is_ignored",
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


def _run_git(
    root: Path, *args: str, stdin: bytes | None = None
) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(  # noqa: S603
            ["git", "-C", str(root), *args],  # noqa: S607
            input=stdin,
            capture_output=True,
            env=_git_env(),
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise GitIgnoreError(
            f"git did not finish checking ignored files under {root} within "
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


def _in_work_tree(root: Path) -> bool:
    """Whether *root* is a directory inside a git work tree.

    False when it is not, or ``git`` is not installed — the "no filter"
    answer. Any other git failure raises, so a broken repository never reads
    as "nothing is ignored".
    """
    if not root.is_dir():
        return False
    try:
        probe = _run_git(root, "rev-parse", "--is-inside-work-tree")
    except FileNotFoundError:
        return False
    if probe.returncode != 0:
        if b"not a git repository" in probe.stderr:
            return False
        raise GitIgnoreError(_git_error(root, probe))
    # "false" inside a .git directory or a bare repository.
    return probe.stdout.strip() == b"true"


def ignored_paths(root: str | Path) -> list[str] | None:
    """Untracked paths git ignores under *root*, relative to it.

    Directories carry a trailing ``/``. Returns ``None`` when *root* is not in a
    git work tree, is not a directory, or ``git`` is not installed — the "no
    filter" answer. An empty list means a work tree with nothing ignored.

    Names come back as git reports them. On macOS git precomposes Unicode
    (``core.precomposeunicode``), so a file stored decomposed (NFD) is reported
    composed (NFC); :func:`rsync_excludes` emits both forms for that reason.

    Raises:
        GitIgnoreError: If git fails inside a work tree.
    """
    root = Path(root)
    if not _in_work_tree(root):
        return None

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


def check_ignored(root: str | Path, paths_: Iterable[str]) -> set[str]:
    """The members of *paths_* (relative to *root*) that git ignores.

    Unlike :func:`ignored_paths` the paths need not exist locally, which is
    what protecting remote-only paths from a mirror needs. A directory must be
    passed with its trailing ``/`` for a directory-only rule (``outputs/``) to
    match it. Tracked paths are never ignored, as in git.

    Each path is also asked in its NFC and NFD forms, and counts as ignored when
    any form is: the rule and the name may be normalised differently, and
    macOS git precomposes what it reads. Over-matching two names that differ
    only in normalisation errs towards keeping a file.

    Returns an empty set outside a git work tree.

    Raises:
        GitIgnoreError: If git fails inside a work tree, or a path holds a NUL.
    """
    root = Path(root)
    wanted = list(dict.fromkeys(paths_))
    if not wanted or not _in_work_tree(root):
        return set()
    queries = list(dict.fromkeys(form for p in wanted for form in _forms(p)))
    if any("\0" in q for q in queries):
        raise GitIgnoreError("A path to check contains a NUL byte; nothing was sent.")
    proc = _run_git(
        root,
        "check-ignore",
        "-z",
        "--stdin",
        stdin=b"".join(os.fsencode(q) + b"\0" for q in queries),
    )
    # Exit 1 means "none of them is ignored"; anything else but 0 is an error.
    if proc.returncode not in (0, 1):
        raise GitIgnoreError(_git_error(root, proc))
    hits = {
        unicodedata.normalize("NFC", os.fsdecode(raw))
        for raw in proc.stdout.split(b"\0")
        if raw
    }
    return {p for p in wanted if unicodedata.normalize("NFC", p) in hits}


def push_skips(root: str | Path, path: str | Path) -> bool:
    """Whether a filtered push of *root* leaves out the file *path*.

    True only when *path* is one of :func:`ignored_paths` or lies under one of
    its ``dir/`` entries, compared in NFC: exactly what :func:`rsync_excludes`
    keeps from being sent. A root that is itself ignored is pushed unfiltered
    (:func:`ignored_paths` lists nothing there), so nothing under it is skipped.

    Raises:
        GitIgnoreError: If git fails inside a work tree.
    """
    root = Path(root)
    rel = Path(path).resolve().relative_to(root.resolve()).as_posix()
    rel = unicodedata.normalize("NFC", rel)
    for entry in ignored_paths(root) or ():
        entry = unicodedata.normalize("NFC", entry)
        if entry == rel or (entry.endswith("/") and rel.startswith(entry)):
            return True
    return False


def root_is_ignored(root: str | Path) -> bool:
    """Whether the mount root itself is git-ignored (see the module docstring)."""
    return bool(check_ignored(root, ["./"]))


def _forms(path: str) -> list[str]:
    """*path* with its NFC and NFD spellings, deduplicated, original first."""
    return list(
        dict.fromkeys(
            [
                path,
                unicodedata.normalize("NFC", path),
                unicodedata.normalize("NFD", path),
            ]
        )
    )


def _check_line(path: str) -> None:
    if "\n" in path or "\r" in path:
        raise GitIgnoreError(
            f"The git-ignored path {path!r} contains a line break, which "
            "cannot be expressed as an rsync filter rule, so nothing was sent. "
            "Rename or remove it, or set gitignore = false for this mount."
        )


def _escape(path: str, *, wildcard: bool = False) -> str:
    """Escape *path* for an rsync pattern.

    rsync matches a pattern literally unless it holds ``*``, ``?`` or ``[``; in
    a wildcard pattern ``\\`` is an escape character too. ``wildcard=True``
    says a wildcard will be appended, so the name must be escaped regardless.
    """
    if wildcard or _WILDCARD_RE.search(path):
        return _ESCAPE_RE.sub(r"\\\1", path)
    return path


def rsync_excludes(paths_: Sequence[str]) -> list[str]:
    """Turn git's relative paths into anchored rsync exclude patterns.

    A name containing ``*``, ``?`` or ``[`` would be read by rsync as a
    wildcard, so those characters — and ``\\``, which becomes an escape
    character in a wildcard pattern — are backslash-escaped. Without any of
    them rsync compares the pattern as a plain string, and a backslash is
    left alone.

    Every name is emitted in both its NFC and NFD form. macOS git reports
    ``café.env`` composed while the file on disk may be stored decomposed, and
    rsync compares the bytes it reads from the directory — a pattern in the
    other form never matches and the file is uploaded.

    Raises:
        GitIgnoreError: For a name containing a line break. rsync reads the
            filter file line by line (``\\r`` ends a line too), so the name
            cannot be expressed; sending the file instead would defeat the
            filter.
    """
    patterns: list[str] = []
    for path in paths_:
        _check_line(path)
        patterns.extend("/" + _escape(form) for form in _forms(path))
    return list(dict.fromkeys(patterns))


def protect_rules(paths_: Iterable[str]) -> list[str]:
    """rsync ``P`` (protect) rules keeping *paths_* from ``--delete``.

    For a ``--filter=merge`` file. Protecting differs from excluding: the path
    is still transferred, only never deleted on the receiving side. Each
    directory (``dir/``) also gets ``dir/**``, because rsync still descends into
    a protected directory that exists on both sides and judges its contents one
    by one. Every parent directory is protected as well, so a protected file is
    not deleted along with the directory holding it. NFC and NFD forms both, as
    in :func:`rsync_excludes`.

    Raises:
        GitIgnoreError: For a name containing a line break.
    """
    rules: list[str] = []
    for path in paths_:
        _check_line(path)
        parts = path.rstrip("/").split("/")
        parents = ["/".join(parts[:i]) + "/" for i in range(1, len(parts))]
        for target in [*parents, path]:
            for form in _forms(target):
                rules.append("P /" + _escape(form))
                if form.endswith("/") and target == path:
                    rules.append("P /" + _escape(form, wildcard=True) + "**")
    return list(dict.fromkeys(rules))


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
    """One line naming how many git-ignored paths were skipped, and how to opt out.

    Also says that copies uploaded before the filter existed are left alone:
    they are excluded now, so neither reported nor removed by a mirror, and
    the user has to delete them on the cluster.
    """
    sample = [_display(p) for p in paths_[:_SAMPLE_SIZE]]
    if len(paths_) > _SAMPLE_SIZE:
        sample.append("…")
    return (
        f"Skipped {len(paths_)} git-ignored path(s) ({', '.join(sample)}). "
        "To send them, set gitignore = false on the mount in .srunx/config.toml "
        "or [sync] gitignore = false in your user config. Copies uploaded "
        "before srunx skipped them stay on the cluster and are no longer "
        "reported or removed by a mirror; delete them there by hand."
    )


def root_ignored_notice() -> str:
    """Why a mount whose root is git-ignored is synced without the filter."""
    return (
        "The git-ignore filter does not apply to this mount: its local root is "
        "itself git-ignored, so git cannot tell which files under it to skip. "
        "Everything under it is sent; add explicit exclude patterns to the "
        "mount for files that must stay local."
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
