"""Rsync-based file synchronization for remote SLURM servers."""

from __future__ import annotations

import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import IO, TYPE_CHECKING, ClassVar

from srunx.common.logging import get_logger
from srunx.sync import gitignore as gitignore_mod

if TYPE_CHECKING:
    from srunx.ssh.core.ssh_config import KeyFilename

logger = get_logger(__name__)

# rsync escapes a byte it will not print as ``\#`` plus three octal digits —
# ``\#012`` for a newline, ``\#134`` for a backslash itself. Escaping the
# backslash is what makes the encoding invertible: a file genuinely named
# ``a\#012b`` comes back as ``a\#134#012b``, and a single left-to-right pass
# turns that into the original rather than into a newline.
#
# Matched in *runs*: one character can span several groups (``データ`` is nine),
# so whether a group is safe to restore can only be decided together with its
# neighbours. Matching runs also leaves everything outside them — the real line
# breaks in a multi-line preview — untouched.
_ESCAPE_RUN_RE = re.compile(r"(?:\\#[0-7]{3})+")
_ESCAPE_GROUP_RE = re.compile(r"\\#([0-7]{3})")

# A deletion in itemize output. The separator's width differs between rsync
# implementations (one space on openrsync, three on GNU rsync), so leading
# whitespace is dropped from the name — a name that itself starts with spaces is
# indistinguishable from the separator here.
_DELETING_RE = re.compile(r"^\*deleting\s+(.*)$")

# A chmod mode reaches the remote shell unquoted, so it is constrained to the
# only shape srunx ever passes.
_MODE_RE = re.compile(r"[0-7]{3}")


def _C_LOCALE_ENV() -> dict[str, str]:  # noqa: N802 — reads as a constant
    """Environment forcing rsync's output into one deterministic encoding.

    Which bytes rsync escapes depends on what the locale calls printable, and
    the two outputs this compares must agree. Verified on openrsync: under a
    UTF-8 locale ``データ.csv`` comes back as a *mix* of raw and escaped bytes
    (``\\ufffd\\#203\\#207\\ufffd...``) while ``LC_ALL=C`` gives the fully escaped
    ``\\#343\\#203\\#207...``. Run the inventory one way and the deletion preview
    the other, and a genuinely stale non-ASCII file matches nothing — it is
    dropped from the report and the mount reads as clean.

    Only output formatting is affected. rsync passes filenames through as bytes
    unless ``--iconv`` is given, which srunx never does.
    """
    return {**os.environ, "LC_ALL": "C"}


def unescape_rsync_path(path: str) -> str:
    """Turn rsync's escaped output back into the filename it stands for.

    Paths are compared in their escaped form — that is what makes an inventory
    entry and a deletion candidate the same string — but a user reading a
    report should see ``データ.csv``, not ``\\#343\\#203\\#207...``.

    **Only printable characters are restored.** rsync escapes control bytes
    because they are not safe to print, and this output goes to a terminal:
    a file named ``innocent\\#033c.py`` would otherwise emit ESC-c and reset the
    terminal, and ``\\#012`` would forge an extra line in a sync preview. Since
    a cluster job can choose the names it writes, that is an injection an
    attacker controls. Anything unprintable — control bytes, bidi overrides,
    undecodable bytes left as surrogates — stays in the escaped form, which is
    still perfectly readable and names the file unambiguously.

    A run that decodes to a mix of printable and not is kept escaped whole. It
    is the conservative direction and such names do not occur by accident.
    """
    if "\\#" not in path:
        return path
    return _ESCAPE_RUN_RE.sub(_restore_run, path)


def decode_rsync_path(path: str) -> str:
    """Turn rsync's escaped output back into the exact filename, control bytes too.

    Unlike :func:`unescape_rsync_path` this restores every escape, because the
    result is handed to git rather than printed. Applied left to right, so an
    escaped backslash (``\\#134``) never starts a second escape.
    """
    if "\\#" not in path:
        return path
    out = bytearray()
    pos = 0
    for match in _ESCAPE_GROUP_RE.finditer(path):
        out += path[pos : match.start()].encode("utf-8", "surrogateescape")
        out.append(int(match.group(1), 8))
        pos = match.end()
    out += path[pos:].encode("utf-8", "surrogateescape")
    return os.fsdecode(bytes(out))


def _restore_run(match: re.Match[str]) -> str:
    run = match.group(0)
    octets = bytes(int(g, 8) for g in _ESCAPE_GROUP_RE.findall(run))
    text = octets.decode("utf-8", "surrogateescape")
    return text if text.isprintable() else run


@dataclass
class RsyncResult:
    """Result of an rsync operation."""

    returncode: int
    stdout: str
    stderr: str
    gitignored: list[str] = field(default_factory=list)
    """Untracked paths git ignores that a ``gitignore=True`` push skipped."""

    @property
    def success(self) -> bool:
        return self.returncode == 0


class RsyncClient:
    """Rsync wrapper for syncing files to/from remote SLURM servers.

    Handles SSH connection options (port, key, ProxyJump, ssh_config)
    and builds rsync commands with sensible defaults for development
    workflow synchronization.
    """

    DEFAULT_EXCLUDES: ClassVar[list[str]] = [
        # No trailing slash: a trailing slash matches only directories, so a
        # worktree's or submodule's `.git` (a *file* containing a local
        # absolute `gitdir:` path) would sync anyway and break git on the
        # remote with a confusing "fatal: not a git repository: <local path>".
        ".git",
        "__pycache__/",
        ".venv/",
        "*.pyc",
        ".mypy_cache/",
        ".pytest_cache/",
        ".ruff_cache/",
        "*.egg-info/",
        ".tox/",
        "node_modules/",
        ".DS_Store",
        # srunx's own control file on the remote side. It has no local
        # counterpart, so without this a mirror (``--delete``) deletes it on
        # every sync — taking with it the ownership marker that stops one
        # machine from syncing over another's mount. Excluding a path also
        # protects it from deletion, which is the point here.
        #
        # Anchored with a leading slash so it matches only the transfer root.
        # A bare ``.srunx-owner.json`` matches that basename at *every* depth,
        # which would silently skip a user's own ``subdir/.srunx-owner.json``;
        # only the file at the mount root is srunx's.
        #
        # Known consequence: mirror paths that don't go through
        # ``mount_sync_session`` (``srunx cluster sync --delete``, the MCP and Web
        # mirror callers) don't rewrite the marker, so after one workstation
        # mirrors over a mount another one owned, the marker still names the old
        # host and the next ordinary auto-sync is refused. That is the safe
        # direction to fail — nothing is lost, and ``--force-sync`` (or
        # ``[sync] owner_check = false``) clears it — but it is only truly fixed
        # by giving every configured-mount push one shared entry point that owns
        # the marker's lifecycle.
        "/.srunx-owner.json",
        # Same reasoning for the upload manifest: remote-only, so without this
        # it shows up as a deletion candidate in every preview, a mirror deletes
        # and recreates it, and ``--pull`` copies srunx's bookkeeping into the
        # user's project.
        "/.srunx-manifest.json",
    ]

    def __init__(
        self,
        hostname: str,
        username: str,
        port: int = 22,
        key_filename: KeyFilename = None,
        proxy_jump: str | None = None,
        ssh_config_path: str | None = None,
        exclude_patterns: Sequence[str] | None = None,
        proxy_command: str | None = None,
        host_key_alias: str | None = None,
        user_known_hosts_file: str | None = None,
    ) -> None:
        rsync_path = shutil.which("rsync")
        if rsync_path is None:
            raise RuntimeError(
                "rsync is not installed or not found in PATH. "
                "Please install rsync before using RsyncClient."
            )

        self.hostname = hostname
        self.username = username
        self.port = port
        self.key_filename = key_filename
        self.proxy_jump = proxy_jump
        # Raw OpenSSH ``ProxyCommand`` (``%h``/``%p`` left for ssh to expand).
        self.proxy_command = proxy_command
        self.host_key_alias = host_key_alias
        self.user_known_hosts_file = user_known_hosts_file
        self.ssh_config_path = ssh_config_path

        # Detect rsync capabilities
        self._supports_protect_args = False
        self._supports_mkpath = False
        self._detect_rsync_capabilities(rsync_path)

        # Merge caller-supplied excludes with defaults (no duplicates)
        self.exclude_patterns = list(self.DEFAULT_EXCLUDES)
        if exclude_patterns:
            seen = set(self.exclude_patterns)
            for pattern in exclude_patterns:
                if pattern not in seen:
                    self.exclude_patterns.append(pattern)
                    seen.add(pattern)

    def _detect_rsync_capabilities(self, rsync_path: str) -> None:
        """Detect which flags the installed rsync binary supports."""
        try:
            result = subprocess.run(
                [rsync_path, "--help"],
                capture_output=True,
                text=True,
            )
            help_text = result.stdout + result.stderr
            self._supports_protect_args = "--protect-args" in help_text
            self._supports_mkpath = "--mkpath" in help_text
        except (OSError, subprocess.SubprocessError):
            pass

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def push(
        self,
        local_path: str | Path,
        remote_path: str | None = None,
        *,
        delete: bool = False,
        dry_run: bool = False,
        itemize: bool = False,
        verbose: bool = False,
        max_delete: int | None = None,
        exclude_patterns: Sequence[str] | None = None,
        gitignore: bool = False,
    ) -> RsyncResult:
        """Sync a local directory/file to the remote server.

        Args:
            local_path: Local file or directory to push.
            remote_path: Destination path on the remote server.
                If None, uses ``get_default_remote_path()``.
            delete: Remove remote files not present locally. **Defaults to
                False**: a push that silently prunes remote-only files
                (training checkpoints, run logs) is a data-loss footgun, and
                every historical incident here came from a caller inheriting
                a mirror-by-default. Mirror semantics are opt-in — callers
                that genuinely want them pass ``delete=True`` explicitly.
            max_delete: Blast-radius cap for a mirror — **not** an atomic
                refusal. rsync deletes up to this many entries, skips the
                remaining deletions, finishes transferring, and only then exits
                25, so on a cap hit the destination *has already changed*
                (verified against openrsync). A caller that needs "refuse
                without touching anything" must count deletions in a separate
                dry run and decide before calling; the MCP
                :func:`~srunx.mcp.tools.sync.sync_files` tool does exactly
                that. Only meaningful with ``delete=True``. Must be >= 1 —
                see :class:`ValueError` below.
            dry_run: Perform a trial run that changes nothing on the remote —
                no transfers, no deletions, and no directory creation. Note
                that rsync without ``--mkpath`` cannot evaluate a transfer
                against a missing destination parent, so a preview of a
                not-yet-created destination fails rather than reporting an
                empty diff.
            itemize: Add ``--itemize-changes`` so the result lists every
                file rsync *would* (or did) touch, with the standard
                ``YXcstpoguax`` flag prefix. Required for ``dry_run``
                callers that want a human-readable preview.
            verbose: Stream rsync's per-file progress to stderr live
                instead of capturing it silently. Adds
                ``--info=progress2`` so users with large mounts see
                progress instead of a frozen terminal.
            exclude_patterns: Additional exclude patterns for this call only.
            gitignore: Also skip the untracked paths git ignores when
                *local_path* is a directory in a git work tree (see
                :mod:`srunx.sync.gitignore`). Skipped paths are protected from
                ``delete`` like any other exclude, and listed in
                :attr:`RsyncResult.gitignored`. With ``delete`` a dry run first
                collects the deletion candidates; those git ignores (paths
                that exist only on the remote, such as job outputs or an old
                ``.env``) are protected for the actual run, so neither a
                mirror nor its preview or ``max_delete`` count includes them.

        Returns:
            RsyncResult with returncode, stdout, and stderr.

        Raises:
            GitIgnoreError: With ``gitignore=True``, if git fails inside a work
                tree or an ignored name cannot be expressed as an exclude.
                Raised before anything touches the remote.
            ValueError: If ``max_delete`` is 0 or negative. Zero cannot be
                forwarded safely (rsync 2.6.x / openrsync read
                ``--max-delete=0`` as *unlimited*, inverting the strictest cap
                into no cap at all), and silently downgrading the call to
                ``delete=False`` would be worse: the caller asked for a mirror
                that refuses rather than one that quietly leaves extra
                destination files behind. To forbid deletion, pass
                ``delete=False`` explicitly.
        """
        if max_delete is not None and max_delete < 1:
            raise ValueError(
                f"max_delete must be >= 1, got {max_delete}. To forbid "
                "deletion entirely, pass delete=False — 0 cannot be forwarded "
                "to rsync safely (2.6.x / openrsync read --max-delete=0 as "
                "unlimited), and quietly dropping --delete instead would turn "
                "a mirror that should refuse into one that silently leaves "
                "extra destination files in place."
            )

        if remote_path is None:
            remote_path = self.get_default_remote_path(local_path)

        local = Path(local_path)
        src = str(local)
        # Trailing slash ensures rsync copies directory *contents*, not the
        # directory itself.
        if local.is_dir() and not src.endswith("/"):
            src += "/"

        dst = self._format_remote(remote_path)

        # Entered before anything touches the remote: a filter that cannot be
        # built fails the push with nothing sent and no directory created.
        with self._gitignore_filter(local, gitignore) as (exclude_from, ignored):
            result = self._push(
                local,
                src,
                dst,
                remote_path,
                delete=delete,
                dry_run=dry_run,
                itemize=itemize,
                verbose=verbose,
                max_delete=max_delete,
                excludes=self._merge_excludes(exclude_patterns),
                exclude_from=exclude_from,
                # A root that is itself ignored is pushed unfiltered, and
                # check-ignore would call every deletion candidate ignored.
                protect_ignored=delete
                and gitignore
                and local.is_dir()
                and not gitignore_mod.root_is_ignored(local),
            )
        result.gitignored = ignored
        return result

    def _push(
        self,
        local: Path,
        src: str,
        dst: str,
        remote_path: str,
        *,
        delete: bool,
        dry_run: bool,
        itemize: bool,
        verbose: bool,
        max_delete: int | None,
        excludes: list[str],
        exclude_from: str | None,
        protect_ignored: bool = False,
    ) -> RsyncResult:
        # Ensure remote directory exists when --mkpath is unavailable.
        #
        # Deliberately restricted to real runs. A dry run must not touch the
        # remote at all: otherwise "nothing was changed" stops being true, and
        # a preview whose destination is a *file* path would create a
        # directory exactly where that file belongs. The cost is that a first
        # mirror against a not-yet-existing destination fails its preflight —
        # a safe, explicit failure that ``sync_files`` explains how to work
        # around, which is a better trade than a preview with side effects.
        if not self._supports_mkpath and not dry_run:
            # A file destination needs its *parent* created. ``mkdir -p`` on
            # the file path itself would put a directory where the file goes,
            # after which rsync can never write it.
            if local.is_dir() or remote_path.endswith("/"):
                self._ensure_remote_dir(remote_path)
            else:
                parent = str(PurePosixPath(remote_path).parent)
                if parent not in (".", "/", ""):
                    self._ensure_remote_dir(parent)

        protect: list[str] = []
        if protect_ignored:
            # ``ls-files`` only knows local paths, so the excludes cannot cover
            # remote-only ones. Ask rsync what a mirror would delete — uncapped,
            # since a capped scan stops listing at the cap and would leave the
            # rest unprotected — and protect whatever of that git ignores.
            scan = self._run_rsync(
                self._build_rsync_cmd(
                    src,
                    dst,
                    delete=True,
                    dry_run=True,
                    itemize=True,
                    excludes=excludes,
                    exclude_from=exclude_from,
                )
            )
            if not scan.success:
                return scan  # fail closed: nothing was deleted
            ignored = gitignore_mod.check_ignored(
                local, self._deletion_candidates(scan.stdout)
            )
            protect = gitignore_mod.protect_rules(sorted(ignored))

        with (
            gitignore_mod.exclude_file(protect) if protect else nullcontext()
        ) as filter_merge:
            cmd = self._build_rsync_cmd(
                src,
                dst,
                delete=delete,
                dry_run=dry_run,
                itemize=itemize,
                verbose=verbose,
                max_delete=max_delete,
                excludes=excludes,
                exclude_from=exclude_from,
                filter_merge=filter_merge,
            )
            if verbose:
                return self._run_rsync_streaming(cmd)
            return self._run_rsync(cmd)

    @staticmethod
    def _deletion_candidates(stdout: str) -> list[str]:
        """Paths an itemized ``--delete`` dry run would delete, as real names."""
        out: list[str] = []
        for line in stdout.splitlines():
            match = _DELETING_RE.match(line)
            if match and match.group(1):
                out.append(decode_rsync_path(match.group(1)))
        return out

    def pull(
        self,
        remote_path: str,
        local_path: str | Path,
        *,
        delete: bool = False,
        dry_run: bool = False,
        itemize: bool = False,
        max_delete: int | None = None,
        exclude_patterns: Sequence[str] | None = None,
        gitignore: bool = False,
    ) -> RsyncResult:
        """Sync a remote directory/file to the local machine.

        Args:
            remote_path: Source path on the remote server.
            local_path: Local destination path.
            delete: Remove local files not present on the remote (default False).
            dry_run: Perform a trial run with no changes made.
            itemize: Add ``--itemize-changes`` so the result enumerates
                every file rsync *would* (or did) touch.
            max_delete: Blast-radius cap for a mirror, with the same caveats
                as :meth:`push` (not an atomic refusal: count deletions in a
                dry run first when "nothing changed" must be guaranteed).
                Only meaningful with ``delete=True``; must be >= 1.
            exclude_patterns: Additional exclude patterns for this call only.
            gitignore: With ``delete``, protect the local paths git ignores
                (``.env``, data directories) — they are never pushed, so the
                remote lacks them and a mirror would delete them locally.
                Nothing is excluded: ignored remote content is still pulled.

        Returns:
            RsyncResult with returncode, stdout, and stderr.

        Raises:
            ValueError: If ``max_delete`` is 0 or negative (see :meth:`push`).
            GitIgnoreError: If git fails while listing the paths to protect.
        """
        if max_delete is not None and max_delete < 1:
            raise ValueError(
                f"max_delete must be >= 1, got {max_delete}. To forbid "
                "deletion entirely, pass delete=False — 0 cannot be forwarded "
                "to rsync safely (2.6.x / openrsync read --max-delete=0 as "
                "unlimited)."
            )
        src = self._format_remote(remote_path)
        dst = str(local_path)

        protect: list[str] = []
        if delete and gitignore:
            ignored = gitignore_mod.ignored_paths(local_path) or []
            protect = gitignore_mod.protect_rules(ignored)

        excludes = self._merge_excludes(exclude_patterns)
        with (
            gitignore_mod.exclude_file(protect) if protect else nullcontext()
        ) as filter_merge:
            cmd = self._build_rsync_cmd(
                src,
                dst,
                delete=delete,
                dry_run=dry_run,
                itemize=itemize,
                max_delete=max_delete,
                excludes=excludes,
                filter_merge=filter_merge,
            )
            return self._run_rsync(cmd)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    @contextmanager
    def _gitignore_filter(
        local: Path, enabled: bool
    ) -> Iterator[tuple[str | None, list[str]]]:
        """Yield ``(exclude_from_path, ignored_paths)`` for one rsync run.

        ``(None, [])`` when the filter is off, *local* is not a directory in a
        git work tree, or git ignores nothing there. Shared by :meth:`push` and
        :meth:`list_local_files` so the upload record is taken with exactly the
        filter the transfer uses.
        """
        ignored: list[str] = []
        if enabled and local.is_dir():
            ignored = gitignore_mod.ignored_paths(local) or []
        if not ignored:
            yield None, []
            return
        patterns = gitignore_mod.rsync_excludes(ignored)
        with gitignore_mod.exclude_file(patterns) as path:
            yield path, ignored

    def _build_ssh_cmd(self) -> list[str]:
        """Build the SSH command list used by rsync's ``-e`` flag."""
        parts: list[str] = ["ssh"]

        if self.port != 22:
            parts.extend(["-p", str(self.port)])
        keys = (
            [self.key_filename]
            if isinstance(self.key_filename, str)
            else list(self.key_filename or ())
        )
        for key in keys:
            if key:
                # Several ``-i`` are tried in order, like IdentityFile lines.
                parts.extend(["-i", os.path.expanduser(key)])
        if self.proxy_command:
            # Command-line ``-o`` wins over ~/.ssh/config, so the command
            # srunx resolved is the one used even when the destination is a
            # bare HostName that no Host block matches.
            parts.extend(["-o", f"ProxyCommand={self.proxy_command}"])
        elif self.proxy_jump:
            parts.extend(["-J", self.proxy_jump])
        if self.host_key_alias:
            parts.extend(["-o", f"HostKeyAlias={self.host_key_alias}"])
        if self.user_known_hosts_file:
            parts.extend(["-o", f"UserKnownHostsFile={self.user_known_hosts_file}"])
        if self.ssh_config_path:
            parts.extend(["-F", self.ssh_config_path])

        # Host-key strictness mirrors the paramiko path (same env var). Default
        # is strict: a host already in known_hosts is required, blocking
        # first-contact MITM. Opt into TOFU with SRUNX_SSH_HOST_KEY_POLICY=accept-new.
        policy = os.environ.get("SRUNX_SSH_HOST_KEY_POLICY", "reject").strip().lower()
        strict_value = {
            "accept-new": "accept-new",
            "warn": "no",
        }.get(policy, "yes")
        parts.extend(["-o", f"StrictHostKeyChecking={strict_value}"])
        parts.extend(["-o", "BatchMode=yes"])

        return parts

    def _build_rsync_cmd(
        self,
        src: str,
        dst: str,
        *,
        delete: bool,
        dry_run: bool,
        itemize: bool = False,
        verbose: bool = False,
        max_delete: int | None = None,
        excludes: list[str],
        exclude_from: str | None = None,
        filter_merge: str | None = None,
    ) -> list[str]:
        """Build the full rsync command."""
        cmd: list[str] = ["rsync", "-az"]

        if self._supports_protect_args:
            cmd.append("--protect-args")
        if self._supports_mkpath:
            cmd.append("--mkpath")

        ssh_cmd = self._build_ssh_cmd()
        cmd.extend(["-e", shlex.join(ssh_cmd)])

        # A zero cap never reaches here — ``push`` rejects it outright, because
        # ``--max-delete=0`` means *unlimited* on rsync 2.6.x / openrsync
        # (stock on macOS) rather than "delete nothing". Verified: a
        # ``--delete --max-delete=0`` run against openrsync deleted every
        # destination-only file and exited 0, turning the strictest possible
        # cap into no cap at all.
        if delete:
            cmd.append("--delete")
            if max_delete is not None:
                # Bounds a mirror's blast radius: rsync stops deleting and
                # exits 25 once the cap is exceeded. Only emitted alongside
                # --delete, since without it rsync deletes nothing and the
                # flag would be inert noise.
                cmd.append(f"--max-delete={max_delete}")
        if dry_run:
            cmd.append("-n")
        if itemize:
            # ``-i`` (``--itemize-changes``) makes rsync emit one line
            # per file with a ``YXcstpoguax``-style flag prefix so the
            # CLI dry-run preview can render exactly what would change.
            cmd.append("-i")
            # Deliberately *not* ``-8``. That flag prints non-ASCII names
            # literally, and the escaped form is what makes this output
            # unambiguous: rsync escapes a newline as ``\#012`` and a backslash
            # as ``\#134``, so one line is always one file. The inventory in
            # ``list_local_files`` is read from the same escaped format, which
            # is what lets a recorded path be compared to a deletion candidate
            # at all. :func:`unescape_rsync_path` turns it back for display.
        if verbose:
            # ``--info=progress2`` is the single-line aggregate progress
            # form that updates in place (via ``\r``). It's the only
            # progress mode that doesn't drown the terminal in per-file
            # output for thousand-file syncs.
            cmd.append("--info=progress2")

        for pattern in excludes:
            cmd.extend(["--exclude", pattern])
        if exclude_from is not None:
            cmd.append(f"--exclude-from={exclude_from}")
        if filter_merge is not None:
            # ``P`` (protect) rules: transferred as usual, never deleted on the
            # receiving side. Sent to the receiver along with the excludes.
            cmd.append(f"--filter=merge {filter_merge}")

        cmd.extend(["--", src, dst])
        return cmd

    def _run_rsync(self, cmd: list[str]) -> RsyncResult:
        """Execute an rsync command and return the result."""
        logger.debug("Running rsync: {}", shlex.join(cmd))

        proc = subprocess.run(  # noqa: S603
            cmd,
            capture_output=True,
            text=True,
            # Decoding never raises on a filename byte; see ``list_local_files``.
            errors="surrogateescape",
            env=_C_LOCALE_ENV(),
        )

        if proc.returncode != 0:
            logger.warning(
                "rsync exited with code {}: {}", proc.returncode, proc.stderr.strip()
            )

        return RsyncResult(
            returncode=proc.returncode,
            stdout=proc.stdout,
            stderr=proc.stderr,
        )

    def _run_rsync_streaming(self, cmd: list[str]) -> RsyncResult:
        """Execute rsync, streaming stdout to stderr live as it arrives.

        Drains both pipes from dedicated threads. A single-thread
        ``readline()`` loop on Popen.stdout would deadlock once
        rsync's stderr pipe buffer fills (typically 64 KiB), and
        ``select`` doesn't work for text-mode pipes on every platform
        — two blocking threads are the simplest correct shape.

        The streamed lines are also accumulated into the returned
        :class:`RsyncResult` so callers that read ``result.stdout`` /
        ``result.stderr`` (e.g. error-message construction) keep
        working unchanged.
        """
        logger.debug("Running rsync (streaming): {}", shlex.join(cmd))

        proc = subprocess.Popen(  # noqa: S603
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="surrogateescape",
            env=_C_LOCALE_ENV(),
            bufsize=1,
        )

        stdout_buf: list[str] = []
        stderr_buf: list[str] = []

        def _pump(src: IO[str], sink: IO[str], buf: list[str]) -> None:
            for line in src:
                buf.append(line)
                sink.write(line)
                sink.flush()

        assert proc.stdout is not None and proc.stderr is not None
        t_out = threading.Thread(
            target=_pump, args=(proc.stdout, sys.stderr, stdout_buf)
        )
        t_err = threading.Thread(
            target=_pump, args=(proc.stderr, sys.stderr, stderr_buf)
        )
        t_out.start()
        t_err.start()

        returncode = proc.wait()
        t_out.join()
        t_err.join()

        stdout_text = "".join(stdout_buf)
        stderr_text = "".join(stderr_buf)

        if returncode != 0:
            logger.warning(
                "rsync exited with code {}: {}", returncode, stderr_text.strip()
            )

        return RsyncResult(
            returncode=returncode,
            stdout=stdout_text,
            stderr=stderr_text,
        )

    def _ensure_remote_dir(self, remote_path: str) -> None:
        """Create the remote directory via ssh mkdir -p (fallback for rsync without --mkpath)."""
        self._ssh_run(f"mkdir -p {shlex.quote(remote_path.rstrip('/'))}")

    def _ssh_dest(self) -> str:
        """Return the ``user@host`` (or just ``host``) string for ssh."""
        if self.username:
            return f"{self.username}@{self.hostname}"
        return self.hostname

    def _ssh_run(
        self,
        remote_cmd: str,
        *,
        stdin: str | None = None,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess[str]:
        """Run *remote_cmd* on the configured host via ssh, under ``sh``.

        Reuses the same SSH options rsync uses (key, port, ProxyJump,
        ssh_config) so that anything rsync can reach, this can reach
        too. ``stdin`` is piped through to the remote process — used
        by the owner-marker writer to send its JSON.

        The command is wrapped in ``sh -c`` instead of being handed to the
        account's login shell. OpenSSH evaluates a remote command *with that
        login shell*, and the ``if ...; then ...; fi`` scripts here are not
        valid csh/tcsh — still the default shell on some HPC accounts. Without
        the wrapper those commands fail on every invocation, and because the
        callers downgrade failures (a missing marker is a warning, an
        unavailable hash skips verification) the breakage would be silent:
        the cross-workstation overwrite guard and the post-sync hash check
        would both quietly stop working.

        The wrapper only holds for a single-line command. csh cannot carry a
        newline through single quotes, so a multi-line script gets split and the
        fragments parsed by csh itself — which not only fails but can run pieces
        of the script as separate commands. Rather than leave that as a trap for
        the next caller, a newline is rejected outright; join steps with ``;``.

        Raises:
            ValueError: If *remote_cmd* spans multiple lines.
        """
        if "\n" in remote_cmd:
            raise ValueError(
                "remote_cmd must be a single line — a csh/tcsh login shell "
                "splits newlines out of the quoted argument and parses the "
                "fragments itself, running part of the script as separate "
                "commands. Join the steps with ';' instead."
            )
        wrapped = f"sh -c {shlex.quote(remote_cmd)}"
        ssh_cmd = [*self._build_ssh_cmd(), self._ssh_dest(), wrapped]
        logger.debug("ssh: {}", shlex.join(ssh_cmd))
        return subprocess.run(  # noqa: S603
            ssh_cmd,
            input=stdin,
            capture_output=True,
            text=True,
            # Remote output can name remote files, whose bytes are equally
            # arbitrary. Manifest JSON itself stays ASCII (``json.dumps``
            # escapes non-ASCII by default), so this round-trips intact.
            errors="surrogateescape",
            timeout=timeout,
        )

    def ssh_command(self) -> list[str]:
        """Return the ssh argv (options only, no destination) for ``GIT_SSH_COMMAND``."""
        return self._build_ssh_cmd()

    def remote_spec(self, path: str) -> str:
        """Return ``[user@]host:path`` for use as an rsync/git remote."""
        return self._format_remote(path)

    def run_script(
        self, script: str, *, timeout: float | None = None
    ) -> subprocess.CompletedProcess[str]:
        """Run a multi-line POSIX ``sh`` *script* remotely, sent on stdin to ``sh -s``.

        The ssh argument stays the single line ``sh -s`` (csh-safe); the
        script body travels on stdin, so newlines are fine here.

        Raises:
            subprocess.TimeoutExpired: When *timeout* elapses.
        """
        return self._ssh_run("sh -s", stdin=script, timeout=timeout)

    def read_remote_file(
        self, remote_path: str, *, require_owned: bool = False
    ) -> str | None:
        """Return the remote file's contents, or ``None`` if it doesn't exist.

        ``require_owned=True`` additionally refuses a file belonging to another
        account. Worth the extra check wherever the contents drive an action —
        the upload manifest decides which paths a user is told are safe to
        delete, so a file another account planted there must not be believed.
        The ownership marker leaves it off: it is advisory, and refusing to read
        a foreign one would turn a warning into a hard failure.

        The check narrows that window rather than closing it: the ownership test
        and the read are two pathname lookups, so a peer able to write the
        directory could swap the file in between. Closing it needs the owner
        verified on the same descriptor that is read, which a shell cannot
        express — it would mean driving this over SFTP rather than ssh.

        Used by the per-machine ownership marker (#137 part 4) to read
        ``.srunx-owner.json`` before each sync. The check needs to
        distinguish "file missing" (legitimate first sync, returns
        ``None``) from "ssh / network failed" (raise so the caller
        knows the marker can't be trusted).

        Implementation: ``ssh ... cat -- <path>`` with a per-file
        existence test wrapped in a single shell command — keeps the
        round-trip count to one per check.
        """
        # A dedicated exit code for "missing", so it is never confused with a
        # failed read. ``test -f X && cat X`` cannot do that: ``cat`` also exits
        # 1 when it cannot open the file, so an unreadable file (bad
        # permissions, an I/O error) looked exactly like an absent one. For the
        # ownership marker that only meant a lost warning, but the upload
        # manifest treats "missing" as a normal first run and rebuilds from
        # scratch — turning an unreadable record into a confident, wrong "clean"
        # report.
        quoted = shlex.quote(remote_path)
        owner_check = (
            # A peer able to write the mount root can also drop in a perfectly
            # ordinary file. Refusing symlinks is not enough when the contents
            # are acted on: a forged upload record becomes a list of paths the
            # user is told are safe to delete. They can only create files owned
            # by themselves, so a uid match rules it out.
            f"if [ \"$(ls -ldn {quoted} | awk 'NR==1{{print $3}}')\" "
            f'!= "$(id -u)" ]; then exit {self._READ_FOREIGN_EXIT}; fi; '
            if require_owned
            else ""
        )
        result = self._ssh_run(
            # Refuse a symlink here as the writer does. Without the check the
            # two halves disagree: writing to a planted link is rejected, but
            # reading through one is trusted, so a peer able to write the mount
            # root can serve arbitrary content as srunx's own control file.
            # ``test -f`` alone follows the link.
            f"if [ -h {quoted} ]; then exit {self._READ_SYMLINK_EXIT}; fi; "
            f"if [ ! -f {quoted} ]; then exit {self._READ_MISSING_EXIT}; fi; "
            f"{owner_check}"
            f"cat -- {quoted}"
        )
        if result.returncode == 0:
            return result.stdout
        if result.returncode == self._READ_MISSING_EXIT:
            return None
        if result.returncode == self._READ_SYMLINK_EXIT:
            raise RuntimeError(
                f"refusing to read {remote_path!r}: it is a symlink, so its "
                "contents are whatever it points at rather than srunx's own "
                "control file"
            )
        if result.returncode == self._READ_FOREIGN_EXIT:
            raise RuntimeError(
                f"refusing to read {remote_path!r}: it belongs to another "
                "account, so it is not a control file srunx wrote and its "
                "contents cannot be acted on"
            )
        raise RuntimeError(
            f"ssh read of {remote_path!r} failed (exit {result.returncode}): "
            f"{result.stderr.strip()}"
        )

    def write_remote_file(
        self, remote_path: str, content: str, *, mode: str = "644"
    ) -> None:
        """Write *content* to *remote_path* atomically (temp file + rename).

        ``mode`` defaults to world-readable, which the ownership marker needs:
        its whole job is telling *another* account that this mount is in use,
        and a marker they cannot read is a marker that does not work. Anything
        only its own writer reads should pass ``600`` — the upload manifest
        does, since it enumerates a project's file names and the workstation
        that pushed them, and a mount root is often traversable even when the
        directories under it are not.

        ``mv`` within one directory is a ``rename(2)``, so a concurrent reader
        sees either the previous file or the complete new one. Writing with
        ``tee`` straight at the target does **not** give that: ``tee``
        truncates first, so a reader in that window sees an empty file. This
        function used to do exactly that while documenting the opposite.

        The target is rejected when it is a symlink (``tee`` / ``mv`` would act
        on whatever it points at, letting a planted link redirect the write
        outside the mount) or a directory (``mv`` would move the new file
        *inside* it and exit 0, reporting success while the control file stays
        unreadable). A probe that cannot be completed is also an error, since
        its silence proves nothing.

        Those checks are made twice — once up front and once immediately before
        the rename — and the result is verified afterwards. GNU coreutils can
        refuse a directory destination outright (``mv -T``) and that path is
        taken when available; elsewhere a swap in the instant before the rename
        is detected rather than prevented, and never reported as success.

        Known limit: a peer could point our temp directory's name at a *different
        directory we own*, which passes the ownership check. That costs nothing
        (they cannot reach inside a directory of ours) beyond the publish
        possibly crossing filesystems. Closing it would need fd-relative
        operations, which a shell cannot express — it would mean driving this
        over SFTP instead of ssh.

        The parent directory is assumed to exist (for the owner-marker case
        the rsync that just ran guarantees it).

        Raises:
            ValueError: If *remote_path* is login-relative. The write anchors
                its working directory inside a private temp directory, which
                would change how such a path resolves. Also if *mode* is not
                three octal digits — it reaches a remote shell unquoted.
            RuntimeError: If the target is a symlink or a directory, if the
                target could not be probed, or if any write / publish step
                exits non-zero — so the caller surfaces the failure instead of
                silently leaving a stale file behind.
        """
        if not _MODE_RE.fullmatch(mode):
            # Interpolated into the remote shell command below, so it is
            # constrained here rather than quoted — a mode is three octal
            # digits and nothing else, and anything else is a caller bug.
            raise ValueError(f"mode must be three octal digits, got {mode!r}")

        if not remote_path.startswith(("/", "~")):
            # The write anchors its working directory inside a private temp
            # directory (so the directory entry cannot be swapped out from under
            # it), which changes how a login-relative path would resolve: the
            # rename would land inside the temp directory and the verification
            # would look somewhere else entirely. Rejecting is better than
            # writing the file somewhere the caller did not ask for.
            raise ValueError(
                f"remote_path must be absolute or ~-relative, got "
                f"{remote_path!r} — a login-relative path cannot be resolved "
                "safely by this writer"
            )

        quoted = shlex.quote(remote_path)
        prefix = shlex.quote(f"{PurePosixPath(remote_path).parent}/.srunx-write.")

        # The whole guarded sequence runs in ONE ssh invocation. Split across
        # several it cost that many connections — that many key exchanges, and
        # that many hardware-key touches — on *every* synced submission, since
        # the owner marker is rewritten each time. Sharing one shell also shrinks
        # the window between checking the target and renaming over it to near
        # zero, and lets the checks repeat immediately before the rename.
        #
        # The temp lives inside a directory we create with ``mkdir -m 700``, and
        # that is what makes writing it safe. Two earlier attempts were not:
        #
        # 1. ``mktemp`` then ``chmod`` then ``cat`` — mktemp closes the file, so
        #    the later steps reopened it **by name**. Another account with write
        #    access to the directory could unlink it and leave a symlink in that
        #    gap. Verified locally: the sequence truncated an unrelated file
        #    through the planted link — arbitrary overwrite, not just a broken
        #    marker.
        # 2. A single ``set -C`` redirection — noclobber only refuses an existing
        #    *regular* file (POSIX XCU 2.7.2). Verified locally: with a FIFO
        #    planted at the predictable name, the redirection did not fail, it
        #    **hung** in open(). An attacker could stall every sync, or read the
        #    marker content, and then have ``mv`` publish their object.
        #
        # ``mkdir`` is the exclusive-create primitive that covers every kind of
        # inode: verified to fail with "File exists" against both a planted FIFO
        # and a planted symlink. Mode 700 means nobody else can enter the
        # directory afterwards, so the file created inside it cannot be swapped —
        # no name is reopened in an untrusted directory at any point.
        #
        # ``umask 022`` fixes the marker's mode at creation, since it must stay
        # readable to other accounts on a shared mount: an unreadable marker
        # reads as "no owner" and disables the guard for them.
        #
        # The directory sits beside the target so publishing is a rename within
        # one filesystem — across filesystems ``mv`` becomes copy+unlink and
        # stops being atomic.
        #
        # Cleanup removes the known filename and then ``rmdir``s, rather than
        # ``rm -rf``, so an unexpected entry is never deleted recursively.
        #
        # Exit codes are distinct so the failure can be reported precisely
        # rather than as one opaque "ssh failed".
        script = (
            f"set -u; "
            f"if [ -h {quoted} ]; then exit 3; fi; "
            f"if [ -d {quoted} ]; then exit 4; fi; "
            f"d={prefix}$$; "
            f'mkdir -m 700 -- "$d" || exit 5; '
            # ``cd`` into the directory we just created and work in relative
            # paths from here on. Mode 700 stops others entering it, but it does
            # NOT protect the directory *entry*: write permission on the parent
            # lets a watcher rename our directory away and recreate one under the
            # same name, after which a path like "$d/file" would resolve into
            # theirs. A shell's working directory follows the inode, not the
            # name, so nothing below reopens a path an attacker controls.
            f'cd -- "$d" || {{ rmdir -- "$d"; exit 5; }}; '
            # ``mkdir`` then ``cd`` is itself a TOCTOU: write permission on the
            # parent lets a peer rename our entry away and put their own
            # directory (or a symlink) under the same name before we open it. We
            # would then create, chmod and write inside *their* directory, where
            # they can swap the file for a symlink — back to the arbitrary
            # overwrite this whole sequence exists to prevent. So verify what we
            # actually entered: a peer can only create directories owned by
            # themselves, so a uid match rules that out. Compared via
            # ``ls -ldn`` + ``id -u`` because ``test -O`` is a bash/ksh
            # extension, absent from POSIX test and from dash — the /bin/sh on
            # most Linux clusters. No cleanup here: if this fails we are standing
            # in someone else's directory and must not delete anything in it.
            f'[ "$(ls -ldn . | awk \'NR==1{{print $3}}\')" = "$(id -u)" ] '
            f"|| exit 5; "
            # Random basename via mktemp — safe to use here precisely because
            # this directory is ours and unreachable by others, which was not
            # true of the mount root. It matters because on a non-GNU ``mv``
            # (BSD, BusyBox) a target swapped for a symlink-to-directory makes
            # the publish land at ``<referent>/<basename>``: a predictable name
            # like the PID could be guessed and made to collide with a file the
            # attacker wants destroyed. ``$$`` was no good — it is already
            # exposed in the directory name.
            f'f=$(mktemp -- ./w.XXXXXX) || {{ cd /; rmdir -- "$d"; exit 5; }}; '
            # mktemp creates 0600, which is right for a private control file and
            # wrong for the ownership marker: an unreadable marker reads as "no
            # owner" to the next account and disables the guard for them. Hence
            # the caller's mode. Reopening by name is fine *inside* this
            # directory — the risk it carried at the mount root does not exist
            # where no one else can reach.
            # No ``--`` here: BSD chmod does not accept it and treats it as a
            # filename ("chmod: --: No such file or directory"), which failed
            # every write on macOS-family remotes. Safe to omit because mktemp's
            # template starts with "./", so the name can never look like a flag.
            f'chmod {mode} "$f" || {{ rm -f -- "$f"; cd /; rmdir -- "$d"; exit 9; }}; '
            f'cat > "$f" || {{ rm -f -- "$f"; cd /; rmdir -- "$d"; exit 6; }}; '
            # Re-check right before the rename: a target swapped in after the
            # first check would otherwise be followed by ``mv``.
            f"if [ -h {quoted} ] || [ -d {quoted} ]; then "
            f'rm -f -- "$f"; cd /; rmdir -- "$d"; exit 3; fi; '
            # GNU coreutils can refuse a directory destination outright with
            # ``-T``, which closes the swap race instead of only detecting it.
            # ``mv --version`` is the reliable probe: it succeeds on GNU and
            # fails on BSD, where ``-T`` does not exist (verified — BSD reports
            # "illegal option -- T"). Blindly retrying without ``-T`` on any
            # error would be wrong, since "no such option" and "target is a
            # directory" would be indistinguishable.
            f"if mv --version >/dev/null 2>&1; then "
            f'mv -fT -- "$f" {quoted} '
            f'|| {{ rm -f -- "$f"; cd /; rmdir -- "$d"; exit 7; }}; '
            f"else "
            f'mv -f -- "$f" {quoted} '
            f'|| {{ rm -f -- "$f"; cd /; rmdir -- "$d"; exit 7; }}; '
            f"fi; "
            # Leave the directory before removing it, or the rmdir can fail with
            # the working directory still inside it.
            f'cd /; rmdir -- "$d" 2>/dev/null; '
            # Verify what the rename actually produced. If the target was
            # swapped for a directory (or a symlink to one) in the instant
            # between the recheck above and this rename, ``mv`` moved the temp
            # *inside* it and exited 0. Preventing that portably is not
            # possible — ``mv -T`` is a GNU extension, and its failure cannot
            # be told apart from "target is a directory", so falling back on
            # error would silently drop the guard on BSD. Detecting it is
            # portable, and refusing to call that success is what matters:
            # otherwise the caller believes the marker was updated when the
            # content landed somewhere else entirely.
            # Nothing is deleted on this path, on purpose. An earlier version
            # removed ``<target>/marker`` to avoid leaving the relocated file
            # behind, but if the target was swapped for a symlink to some other
            # directory, that path resolves to an unrelated pre-existing file and
            # the cleanup deletes it — under the syncing user's credentials, and
            # possibly outside the mount. A leftover file costs disk space; a
            # wrong ``rm`` costs data. The error tells the operator what to
            # inspect instead.
            f"if [ ! -f {quoted} ] || [ -h {quoted} ]; then exit 8; fi"
        )
        result = self._ssh_run(script, stdin=content)
        if result.returncode == 0:
            return

        detail = result.stderr.strip()
        reasons = {
            3: (
                f"refusing to write {remote_path!r}: it is a symlink or a "
                "directory. Following a symlink could write outside the mount, "
                "and renaming onto a directory would move the file inside it "
                "while reporting success"
            ),
            4: (
                f"refusing to write {remote_path!r}: it exists as a directory, "
                "so publishing would move the new file inside it instead of "
                "replacing it"
            ),
            5: (
                f"could not set up the private temp directory beside "
                f"{remote_path!r} — anything already occupying that name "
                "(file, symlink, FIFO) lands here, since the directory is "
                "created exclusively, and so does a directory that turned out "
                "not to be owned by this account (which means another user "
                "swapped it in between creating and entering it)"
            ),
            6: f"could not write the temp file beside {remote_path!r}",
            9: (
                f"could not make the replacement for {remote_path!r} readable "
                "(chmod failed); publishing it owner-only would hide the marker "
                "from other accounts sharing the mount, which reads as "
                '"no owner" and disables the guard for them'
            ),
            7: f"could not publish {remote_path!r} (rename failed)",
            8: (
                f"published {remote_path!r} but it is not a regular file "
                "afterwards — something replaced the target mid-write, so the "
                "content may have landed elsewhere and this file was NOT "
                "updated. Nothing was deleted in response, since the swapped-in "
                "path could point anywhere; inspect it on the cluster and remove "
                "any stray 'marker' file yourself before retrying"
            ),
        }
        reason = reasons.get(
            result.returncode,
            f"ssh write to {remote_path!r} failed",
        )
        raise RuntimeError(
            f"{reason} (exit {result.returncode})" + (f": {detail}" if detail else "")
        )

    # Custom exit codes wired into the remote shell snippet for
    # remote_sha256. Chosen above the common shell-defined range
    # (1=generic error, 2=misuse, 126/127=can't exec / not found,
    # 255=ssh) so they can't be confused with a genuine failure mode
    # we'd want to surface as RuntimeError.
    _SHA256_REMOTE_MISSING_EXIT = 10
    _SHA256_REMOTE_NO_TOOL_EXIT = 11
    # "The file is not there", distinct from any exit code a failing ``cat``
    # can produce, so a read error is never mistaken for an absent file.
    _READ_MISSING_EXIT = 12
    # "The path is a symlink" — refused rather than followed, matching the
    # writer, so control files cannot be served from somewhere else.
    _READ_SYMLINK_EXIT = 13
    # "The file belongs to another account" — refused for control files, whose
    # contents are acted on.
    _READ_FOREIGN_EXIT = 14

    # An itemize line: the ``YXcstpoguax`` flag block, one space, then the
    # path. The flag block is fixed-width per rsync build (9 on openrsync, 11
    # on GNU) but always space-free, so matching it as ``\S+`` works on both
    # while keeping every character after the single separator — including a
    # path's own leading spaces.
    _ITEMIZE_RE: ClassVar[re.Pattern[str]] = re.compile(
        r"^(?P<flags>[<>ch.*+?][fdLDS]\S*) (?P<path>.*)$"
    )

    # sha256sum / shasum -a 256 prefix every output line with the 64-hex
    # digest followed by whitespace. Anchored at start of line so we
    # don't accidentally match a hex-looking substring inside a path.
    _SHA256_HEX_RE = re.compile(r"^([0-9a-f]{64})\b", re.IGNORECASE)

    def remote_sha256(self, remote_path: str) -> str | None:
        """Return the SHA-256 hex digest of *remote_path*, or ``None``.

        Used by :func:`srunx.sync.hash_verify.verify_paths_match`
        (#137 part 5) to detect the silent-rsync-failure case where
        rsync exits 0 but the specific file we're about to ``sbatch``
        never reached the cluster (excluded by a stray rule, lost to
        a path-translation bug, …). A None return defers to the
        caller, which decides whether "missing" or "no tool" should
        block submission.

        Returns:
            The 64-char lowercase hex digest on success.
            ``None`` when the file does not exist on the remote.
            ``None`` when neither ``sha256sum`` nor ``shasum -a 256``
            is available on the remote PATH (logged at debug — the
            rsync that just succeeded is the user's main signal).

        Raises:
            RuntimeError: For any other ssh / network failure (connection
                refused, host key mismatch, host unreachable, …). Callers
                that want "best effort" can catch and downgrade; the
                marker-read code in :func:`check_owner` is the prior art
                for that pattern.
        """
        quoted = shlex.quote(remote_path)
        # Single round-trip: existence check, then prefer sha256sum
        # (Linux), fall back to shasum -a 256 (macOS / BSD). Custom
        # exit codes disambiguate "file missing" and "no tool" from
        # genuine failures so the Python side doesn't have to grep
        # stderr to make that distinction.
        # Written on ONE line. A multi-line script breaks on csh/tcsh login
        # shells even inside ``sh -c '...'``: csh cannot carry a newline through
        # single quotes, so it splits the text and parses the fragments itself.
        # Verified against tcsh — the newline form produced ``Unmatched '``,
        # ``Ambiguous output redirect`` and ``else: endif not found``, and ran
        # part of the script as separate commands.
        script = (
            f"test -f {quoted} || exit {self._SHA256_REMOTE_MISSING_EXIT}; "
            f"if command -v sha256sum >/dev/null 2>&1; then "
            f"sha256sum -- {quoted}; "
            f"elif command -v shasum >/dev/null 2>&1; then "
            f"shasum -a 256 -- {quoted}; "
            f"else exit {self._SHA256_REMOTE_NO_TOOL_EXIT}; fi"
        )
        result = self._ssh_run(script)
        if result.returncode == 0:
            match = self._SHA256_HEX_RE.match(result.stdout.strip())
            if match is None:
                # Unparseable output is a genuine failure — sha256sum
                # / shasum surfaced something we don't understand,
                # better to fail loud than silently fall through to
                # "no hash".
                raise RuntimeError(
                    f"could not parse sha256 output for {remote_path!r}: "
                    f"{result.stdout.strip()!r}"
                )
            return match.group(1).lower()
        if result.returncode == self._SHA256_REMOTE_MISSING_EXIT:
            return None
        if result.returncode == self._SHA256_REMOTE_NO_TOOL_EXIT:
            logger.debug(
                "Remote sha256 verification skipped for {}: "
                "neither sha256sum nor shasum available on remote PATH",
                remote_path,
            )
            return None
        raise RuntimeError(
            f"ssh sha256 of {remote_path!r} failed "
            f"(exit {result.returncode}): {result.stderr.strip()}"
        )

    def list_local_files(
        self,
        local_path: str | Path,
        exclude_patterns: Sequence[str] | None = None,
        *,
        gitignore: bool = False,
    ) -> list[str]:
        """List the files a push of *local_path* would transfer, as relative paths.

        Runs rsync with this client's binary and merged filter, so the answer
        cannot disagree with what a real push would send. Re-implementing the
        matching in Python would drift from rsync's actual semantics for
        anchored patterns, directory rules and ``**``.

        Paths come back in rsync's **escaped** form, the same one a deletion
        preview prints, and that is the point: the two are compared to each
        other. :func:`unescape_rsync_path` converts back for display.

        The inventory is an itemize run against a throwaway empty directory —
        every file is "new" against it — rather than ``--list-only``, whose
        output cannot be parsed safely. That listing prints a newline inside a
        filename literally, so one file becomes two lines; a name crafted to
        look like a listing line then yields *two* paths that do not exist. A
        directory named ``victim\\n-rw-r--r--   1 2026`` was enough to record
        both ``victim`` and a fabricated ``output.py`` — and had a job written
        anything by either name, the comparison would have offered live job
        output for deletion. Itemize escapes the newline (``\\#012``) and the
        backslash (``\\#134``), so one line is always exactly one file.

        Directories are excluded from the result — callers record files.

        ``gitignore`` applies the same git-ignore filter as :meth:`push`; pass
        the value the push uses, or the record disagrees with the transfer.

        Raises:
            RuntimeError: If rsync exits non-zero, so a partial listing is never
                mistaken for a complete one. A failed git-ignore filter raises
                :class:`~srunx.sync.gitignore.GitIgnoreError`, a subclass.
        """
        local = Path(local_path)
        src = str(local)
        if local.is_dir() and not src.endswith("/"):
            src += "/"

        # No ``--protect-args``: it exists to stop a *remote* shell re-splitting
        # arguments, and this listing is entirely local. openrsync does not have
        # the flag at all, so adding it would fail there for no benefit.
        #
        # ``-n`` keeps the destination untouched; the directory only has to be
        # empty so that nothing is filtered out as already up to date.
        with (
            tempfile.TemporaryDirectory(prefix="srunx-inventory-") as empty,
            self._gitignore_filter(local, gitignore) as (exclude_from, _),
        ):
            cmd: list[str] = ["rsync", "-a", "-n", "-i"]
            for pattern in self._merge_excludes(exclude_patterns):
                cmd.extend(["--exclude", pattern])
            if exclude_from is not None:
                cmd.append(f"--exclude-from={exclude_from}")
            cmd.extend(["--", src, empty + "/"])

            logger.debug("Listing local files: {}", shlex.join(cmd))
            result = subprocess.run(  # noqa: S603
                cmd,
                capture_output=True,
                text=True,
                # Escaped output is pure ASCII, so this never has to substitute
                # anything; it is here so an undecodable byte on *stderr* from
                # a remote can't raise in place of the real error.
                errors="surrogateescape",
                env=_C_LOCALE_ENV(),
            )
        if result.returncode != 0:
            raise RuntimeError(
                f"rsync inventory failed (exit {result.returncode}): "
                f"{result.stderr.strip()}"
            )
        return self._parse_inventory(result.stdout)

    @classmethod
    def _parse_inventory(cls, stdout: str) -> list[str]:
        """Extract file paths from an itemize inventory.

        Each line is ``<flags> <path>``: a space-free flag block, one separator
        space, then the name verbatim — leading spaces and all. Because rsync
        escapes a newline as ``\\#012`` and a backslash as ``\\#134``, one line
        is always exactly one file, which is the property the whole comparison
        rests on.

        Regular files (``f``) and symlinks (``L``) are returned; ``rsync -a``
        uploads both, so a symlink deleted locally lingers on the remote exactly
        like a file and has to be trackable. A symlink line carries its target
        as ``name -> target``, and only the name is the path.

        Directories are skipped: a directory that lingers because it still holds
        job output is not itself a stale upload.

        Two names are **dropped with a warning** rather than recorded
        approximately, because the deletion preview cannot express them the same
        way. Recording a mangled path would have a caller looking for a file
        that does not exist under that name while the real one goes unmentioned;
        worse, the mangled form can collide with a real remote path and get job
        output named for deletion. Those are symlinks whose own name contains
        ``" -> "`` (indistinguishable from the target separator), and names
        starting with **whitespace** (the preview pads its ``*deleting`` marker
        with the same characters, so padding and a real leading space are
        identical there).
        """
        paths: list[str] = []
        for line in stdout.splitlines():
            match = cls._ITEMIZE_RE.match(line)
            if match is None:
                continue  # progress lines, stats, blank separators
            flags = match.group("flags")
            path = match.group("path")
            if flags[1] not in "fL":
                continue  # directories, devices, specials
            if flags[1] == "L":
                # Count separators rather than splitting at one. A link legally
                # named ``foo -> bar`` is printed as ``foo -> bar -> target``,
                # so partitioning at the first occurrence silently records
                # ``foo``; checking the prefix for a separator afterwards can
                # never fire, because the prefix is by definition what came
                # before it. With more than one there is no way to tell name
                # from target, so the entry is dropped.
                separators = path.count(" -> ")
                if separators != 1:
                    logger.warning(
                        "Skipping symlink entry whose name cannot be "
                        "unambiguously read from the listing: {!r}",
                        line,
                    )
                    continue
                path = path.split(" -> ", 1)[0]
            path = path.rstrip("/")
            if path in (".", ""):
                continue
            if path[0].isspace():
                logger.warning(
                    "Skipping file whose name starts with whitespace; it cannot "
                    "be matched against rsync's other output: {!r}",
                    path,
                )
                continue
            paths.append(path)
        return paths

    def effective_excludes(
        self,
        exclude_patterns: Sequence[str] | None = None,
        *,
        gitignore: bool = False,
    ) -> list[str]:
        """Return the patterns a call passing *exclude_patterns* would filter on.

        ``push`` / ``pull`` merge per-call patterns on top of the instance's for
        that invocation only, without storing them, so
        :attr:`exclude_patterns` alone under-reports what a given call actually
        filtered on — it omits exactly the mount-level patterns a user
        configured.

        That matters wherever the filter is reported back to a user: an excluded
        path is invisible to an inspection *and* protected from a mirror's
        deletions, so a missing pattern makes the report read as "in sync" when
        it really means "never looked at".

        With ``gitignore=True`` the list ends with
        :data:`~srunx.sync.gitignore.GITIGNORE_FILTER_MARKER` in place of the
        git-ignored paths themselves. Those change whenever an ignored file is
        created, and the upload manifest fingerprints this list: expanding them
        would reset the record on every new log file.
        """
        merged = list(self._merge_excludes(exclude_patterns))
        if gitignore:
            merged.append(gitignore_mod.GITIGNORE_FILTER_MARKER)
        return merged

    def _merge_excludes(self, extra: Sequence[str] | None) -> list[str]:
        """Merge per-call exclude patterns with instance patterns."""
        if not extra:
            return self.exclude_patterns
        seen = set(self.exclude_patterns)
        merged = list(self.exclude_patterns)
        for pattern in extra:
            if pattern not in seen:
                merged.append(pattern)
                seen.add(pattern)
        return merged

    @staticmethod
    def get_default_remote_path(local_path: str | Path | None = None) -> str:
        """Derive a default remote workspace path from the git repo or cwd.

        Args:
            local_path: Optional local directory to derive the project name
                from. If None, uses the current working directory.

        Returns:
            A path like ``~/.local/share/srunx/workspaces/<project_name>/``.
        """
        cwd = str(Path(local_path)) if local_path else None
        try:
            result = subprocess.run(  # noqa: S603, S607
                ["git", "rev-parse", "--show-toplevel"],
                capture_output=True,
                text=True,
                cwd=cwd,
            )
            if result.returncode == 0:
                basename = Path(result.stdout.strip()).name
            else:
                basename = Path(cwd).name if cwd else Path.cwd().name
        except FileNotFoundError:
            # git not installed
            basename = Path(cwd).name if cwd else Path.cwd().name

        return f"~/.local/share/srunx/workspaces/{basename}/"

    def _format_remote(self, path: str) -> str:
        """Format a remote path as ``user@host:path`` or ``host:path``.

        When *username* is empty (e.g. SSH config host alias), the
        ``user@`` prefix is omitted so that rsync delegates to the
        SSH config for user resolution.

        Tilde (``~``) is left unquoted so the remote shell can expand it.
        ``--protect-args`` handles any special characters in the path.
        """
        if self.username:
            return f"{self.username}@{self.hostname}:{path}"
        return f"{self.hostname}:{path}"
