"""High-level workspace sync orchestration for CLI submissions.

Ties together the lower-level pieces that each handle one concern:

* :func:`srunx.sync.mount_helpers.sync_mount_by_name` wraps rsync.
* :func:`srunx.sync.lock.acquire_sync_lock` serialises concurrent
  syncs on the same mount.
* :func:`is_dirty_git_worktree` surfaces uncommitted changes before we
  push them.

The CLI consumes this module via :func:`mount_sync_session`, which is
a context manager wrapping the full lock + sync lifetime. Holding the
lock until ``sbatch`` returns prevents a window where another process
could rsync the mount between our sync and our submission, which would
let the cluster execute bytes the user did not approve. This was Codex
blocker #3 on PR #134.
"""

from __future__ import annotations

import contextlib
import subprocess
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

from srunx.common.config import SyncDefaults
from srunx.common.logging import get_logger
from srunx.ssh.core.config import MountConfig, ServerProfile
from srunx.sync import gitignore
from srunx.sync.errors import SyncAbortedError
from srunx.sync.lock import acquire_sync_lock
from srunx.sync.mount_helpers import (
    build_rsync_client,
    record_upload,
    snapshot_local,
    sync_mount_by_name,
)
from srunx.sync.owner_marker import OwnerMismatch, check_owner, write_owner_marker

__all__ = [
    "SyncAbortedError",
    "SyncOutcome",
    "ensure_mount_synced",
    "is_dirty_git_worktree",
    "mount_sync_session",
]

logger = get_logger(__name__)


@dataclass(frozen=True)
class SyncOutcome:
    """Result of a single sync attempt surfaced to the CLI."""

    mount_name: str
    performed: bool
    """True when rsync actually ran; False when disabled/skipped."""

    warnings: tuple[str, ...] = ()


def is_dirty_git_worktree(path: Path) -> tuple[bool, str]:
    """Return ``(is_dirty, short_summary)`` for the git worktree at *path*.

    Best-effort. Any subprocess failure (``git`` not installed, path
    not inside a repo, timeout) yields ``(False, "")`` so callers can
    treat "unknown" as "clean" rather than blocking submission.

    Skips the ``git status`` call entirely when there is no ``.git``
    directory or file (worktree marker) under *path* — keeps the
    common ""mount is not a git repo"" case free of subprocess
    overhead. Codex follow-up on #134.
    """
    if not (path / ".git").exists():
        return False, ""

    try:
        result = subprocess.run(
            ["git", "-C", str(path), "status", "--porcelain"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return False, ""

    if result.returncode != 0:
        return False, ""

    lines = [ln for ln in result.stdout.splitlines() if ln.strip()]
    if not lines:
        return False, ""

    summary = ", ".join(ln.strip() for ln in lines[:3])
    if len(lines) > 3:
        summary += f", … (+{len(lines) - 3} more)"
    return True, summary


def _gitignore_notice(profile_name: str, mount: MountConfig) -> str | None:
    """Name the git-ignored paths auto-sync skipped, once per target.

    Auto-sync runs on every submission, so repeating the list each time would
    be noise; the first sync to a ``(cluster, remote)`` target that skips
    anything explains it, and later ones stay quiet. git is queried again here
    rather than threading the push's own list through
    :func:`sync_mount_by_name`, and only until the notice has been shown.

    A mount whose root is itself git-ignored is synced unfiltered, and that is
    said once too, so the user knows to add explicit excludes.

    Never raises: the files have already landed, and a notice that cannot be
    produced must not fail the submission.
    """
    if not mount.gitignore:
        return None
    try:
        if gitignore.notice_shown(profile_name, mount.remote):
            return None
        skipped = gitignore.ignored_paths(mount.local) or []
        if skipped:
            text = gitignore.summarize(skipped)
        elif gitignore.root_is_ignored(mount.local):
            text = gitignore.root_ignored_notice()
        else:
            return None
        if not gitignore.claim_notice(profile_name, mount.remote):
            return None
    except Exception as exc:  # noqa: BLE001 — informational only
        logger.debug(
            "Could not build the git-ignore notice for '{}': {}", mount.name, exc
        )
        return None
    return f"Mount '{mount.name}': {text}"


@contextlib.contextmanager
def mount_sync_session(
    *,
    profile_name: str,
    profile: ServerProfile,
    mount: MountConfig,
    config: SyncDefaults,
    sync_required: bool,
    force_sync: bool = False,
    verbose: bool = False,
    verify_paths: list[str] | None = None,
    assume_yes: bool = False,
    on_locked: Callable[[], Callable[[], None]] | None = None,
) -> Iterator[SyncOutcome]:
    """Acquire the per-mount lock, optionally rsync, hold lock until exit.

    The lock is held for the entire ``with`` block so callers can
    submit ``sbatch`` against the just-synced bytes without racing a
    second sync from another process. Closes Codex blocker #3 on
    PR #134 (""sync lock released before remote validation and
    sbatch"").

    When ``sync_required`` is ``False`` (e.g. ``--no-sync``) we still
    take the lock — that lets concurrent ``--no-sync`` callers safely
    observe a stable mount root for the brief sbatch handoff — but
    we skip the rsync invocation itself and return a ``performed=False``
    outcome.

    ``force_sync=True`` (CLI ``--force-sync``) bypasses the
    per-machine ownership marker check (#137 part 4) so the user can
    intentionally take over a mount that another workstation
    previously synced.
    ``on_locked`` is called right after the lock is taken, before any rsync;
    the callable it returns is called just before the lock is released, on
    every exit path (the MCP server registers the mount as busy with it).
    ``verbose=True`` forwards into the underlying rsync call so
    per-file progress streams to stderr (#137 part 3).

    ``verify_paths`` (#137 part 5) is the list of LOCAL paths whose
    remote SHA-256 should be compared against the local SHA-256
    after a successful rsync, gated by ``config.verify_remote_hash``.
    Mismatch → :class:`SyncAbortedError` (a ``HashMismatch`` subtype)
    with both digests in the message. Skipped silently when the flag
    is off, the list is empty/None, or the remote lacks
    ``sha256sum`` / ``shasum``. The check slots in BEFORE the marker
    write so a corrupt-remote state never claims ownership of bytes
    we couldn't actually trust.

    Failure modes:

    * Dirty worktree + ``require_clean=true`` → :class:`SyncAbortedError`
      (rsync does **not** run; lock is released before raising).
    * Dirty worktree + ``warn_dirty=true`` → log warning, sync proceeds.
    * Owner marker shows a different host + ``owner_check=true`` +
      ``force_sync=False`` → :class:`SyncAbortedError` (rsync does
      **not** run).
    * Hash mismatch + ``verify_remote_hash=true`` →
      :class:`SyncAbortedError` (rsync DID run; marker NOT written).
    * Lock contention → :class:`~srunx.sync.lock.SyncLockTimeoutError`
      bubbles up.
    * rsync non-zero exit → :class:`RuntimeError` (from inner helper).
    """

    # ``sync = false`` mounts (shared storage) are translated but never
    # rsynced; the lock is still taken for a stable submission window.
    sync_required = sync_required and mount.sync
    warnings: list[str] = []
    if sync_required:
        from srunx.sync.approval import ensure_approved

        # Raises the structured SyncNotApprovedError (a SyncAbortedError).
        ensure_approved(profile_name, mount.local, mount.remote, assume_yes=assume_yes)
        local_root = Path(mount.local).expanduser()
        if config.warn_dirty or config.require_clean:
            dirty, summary = is_dirty_git_worktree(local_root)
            if dirty:
                msg = f"Mount '{mount.name}' has uncommitted changes: {summary}"
                if config.require_clean:
                    raise SyncAbortedError(
                        f"{msg}. Commit or stash before syncing, or "
                        f"disable ``sync.require_clean``."
                    )
                if config.warn_dirty:
                    logger.warning(msg)
                    warnings.append(msg)

    with (
        acquire_sync_lock(
            profile_name, mount.name, timeout=config.lock_timeout_seconds
        ),
        contextlib.ExitStack() as held,
    ):
        if on_locked is not None:
            held.callback(on_locked())
        if sync_required:
            # Owner-marker check runs INSIDE the lock so two racing
            # workstations can't both pass the check and then both
            # write conflicting markers. The lock guarantees that at
            # most one of them is ever in the read-marker → rsync →
            # write-marker window at a time.
            try:
                check_owner(
                    profile,
                    mount,
                    enabled=config.owner_check,
                    force=force_sync,
                )
            except OwnerMismatch as exc:
                # Re-cast as SyncAbortedError so CLI / Web callers can
                # catch every "we refused to sync" reason via one
                # exception type, while preserving the original
                # message.
                raise SyncAbortedError(str(exc)) from exc

            logger.info("Syncing mount '{}' before submission", mount.name)
            # delete=False (Codex blocker #4): auto-sync must not wipe
            # remote-only outputs (training checkpoints, run logs).
            # ``srunx cluster sync`` keeps the historical mirror behaviour.
            # ``record_manifest=False``: the upload record is written after the
            # hash check below, for the same reason the marker is. rsync can
            # exit 0 while the remote copy differs, and a record written first
            # would assert every file arrived intact just as verification is
            # about to prove otherwise.
            # Taken before the transfer starts and paired with the record
            # below, so a file that appears mid-transfer is not recorded as
            # having been uploaded. See ``snapshot_local``.
            record_client = build_rsync_client(profile)
            before = snapshot_local(record_client, mount)

            sync_mount_by_name(
                profile,
                mount.name,
                delete=False,
                verbose=verbose,
                record_manifest=False,
            )

            # Per-script hash verification (#137 part 5) runs BEFORE
            # the marker write so a hash mismatch refuses to take
            # ownership of corrupt remote state — the next user to
            # rsync sees "no marker" rather than "this machine just
            # claimed it" and the silent rsync bug surfaces instead
            # of compounding. Opt-in: skipped when the config flag is
            # off OR no specific paths were supplied (e.g. ``srunx
            # ssh sync`` has nothing specific to verify).
            if config.verify_remote_hash and verify_paths:
                # Local import to keep the (small) hash_verify module
                # off the import path of unrelated callers and to
                # avoid a circular import — hash_verify imports the
                # ``SyncAbortedError`` we define above.
                from srunx.sync.hash_verify import verify_paths_match

                verify_paths_match(profile, mount, [Path(p) for p in verify_paths])

            # Verification passed (or was not requested), so the remote really
            # does hold what was sent — only now is it honest to record it.
            record_upload(record_client, mount, mirrored=False, before=before)

            notice = _gitignore_notice(profile_name, mount)
            if notice is not None:
                logger.warning(notice)
                warnings.append(notice)

            # Stamp the marker AFTER a successful sync so a failed
            # rsync doesn't claim ownership for a tree we couldn't
            # actually push. Gated by ``owner_check``: if the user
            # opted out of the check, also opt out of writing the
            # marker — otherwise solo-machine setups would still
            # accumulate markers nobody reads.
            #
            # Best-effort on write failure: a write error produces a
            # warning but doesn't abort the run that just
            # successfully shipped its files (network blips at this
            # exact moment shouldn't fail an otherwise-successful
            # submission).
            if config.owner_check:
                try:
                    write_owner_marker(profile, mount)
                except Exception as exc:  # noqa: BLE001 — best-effort
                    msg = f"Could not update owner marker for '{mount.name}': {exc}"
                    logger.warning(msg)
                    warnings.append(msg)

        yield SyncOutcome(
            mount_name=mount.name,
            performed=sync_required,
            warnings=tuple(warnings),
        )


def ensure_mount_synced(
    *,
    profile_name: str,
    profile: ServerProfile,
    mount: MountConfig,
    config: SyncDefaults,
    verbose: bool = False,
    assume_yes: bool = False,
) -> SyncOutcome:
    """Backwards-compatible entry point that performs a one-shot sync.

    Prefer :func:`mount_sync_session` for new code that needs to hold
    the lock across sync + submission. This wrapper exists so the
    one-call ""just sync this mount"" surface stays available for
    contexts (workflow precheck, ad-hoc CLI hooks) that don't need the
    held-lock semantics.
    """
    with mount_sync_session(
        profile_name=profile_name,
        profile=profile,
        mount=mount,
        config=config,
        sync_required=True,
        verbose=verbose,
        assume_yes=assume_yes,
    ) as outcome:
        return outcome
