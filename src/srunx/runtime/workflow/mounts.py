"""Per-mount sync lock + in-place context helpers for workflow runs.

Shared by the CLI (``srunx flow run``) and MCP (``run_workflow``). Nothing
here prints or raises UI exceptions: progress goes to an optional
``on_event`` callback and failures are :class:`WorkflowMountError` (or the
structured :class:`~srunx.sync.errors.SyncNotApprovedError`), which each
surface maps to its own error shape.
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from srunx.common.config import get_config

if TYPE_CHECKING:
    from srunx.domain import Workflow
    from srunx.runtime.rendering import SubmissionRenderContext
    from srunx.ssh.core.config import MountConfig
    from srunx.transport import ResolvedTransport


class WorkflowMountError(Exception):
    """Syncing or locking a workflow mount failed (not the workflow body).

    The underlying error is available as ``__cause__``.
    """


@dataclass(frozen=True)
class MountEvent:
    """One mount lock acquisition; ``synced`` is true when rsync ran."""

    mount: str
    synced: bool


def resolve_sync_flag(sync: bool | None) -> bool:
    """Resolve the effective sync value: explicit flag, else ``[sync] auto``."""
    if sync is not None:
        return sync
    return get_config().sync.auto


def in_place_context(
    rt: ResolvedTransport,
    *,
    locked_mount_names: tuple[str, ...] = (),
) -> SubmissionRenderContext | None:
    """Return ``rt.submission_context`` with ``allow_in_place=True``.

    Only call this while the per-mount locks are held (see
    :func:`hold_workflow_mounts`): the flag lets the SSH adapter run
    ShellJobs straight from the synced mount. ``locked_mount_names`` is a
    defence-in-depth list; the adapter rejects in-place use of any mount
    outside it (empty tuple disables the check).

    Returns ``None`` when there is no context to clone (local transport).
    """
    if rt.submission_context is None:
        return None
    return dataclasses.replace(
        rt.submission_context,
        allow_in_place=True,
        locked_mount_names=locked_mount_names,
    )


def _profile_for(rt: ResolvedTransport) -> Any | None:
    if rt.transport_type != "ssh" or rt.profile_name is None:
        return None
    from srunx.ssh.core.config import ConfigManager

    return ConfigManager().get_profile(rt.profile_name)


def _in_lock_order(profile: Any, mounts: list[MountConfig]) -> list[MountConfig]:
    # Sort by profile.mounts order so concurrent runs over overlapping mount
    # sets always acquire locks in the same global order (no lock inversion).
    order = {m.name: i for i, m in enumerate(profile.mounts)}
    return sorted(mounts, key=lambda m: order.get(m.name, len(order)))


def touched_mounts(
    rt: ResolvedTransport,
    workflow_for_mounts: Workflow | None,
    explicit_mounts: list[MountConfig] | None = None,
    *,
    sync_required: bool = True,
) -> list[MountConfig]:
    """Mounts :func:`hold_workflow_mounts` will lock, in lock order.

    Empty for a local transport, an unknown profile, or a workflow that has
    no ShellJob under a mount. Lets callers pre-check approval per mount.
    A git-ignored in-place script is refused only when the run syncs
    (``sync_required``); otherwise the remote copy is used as is.
    """
    profile = _profile_for(rt)
    if profile is None or (workflow_for_mounts is None and explicit_mounts is None):
        return []
    if explicit_mounts is not None:
        mounts = list(explicit_mounts)
    else:
        from srunx.runtime.submission_plan import collect_touched_mounts

        with _git_failure_as_mount_error():
            mounts = collect_touched_mounts(
                workflow_for_mounts, profile, reject_ignored=sync_required
            )
    return _in_lock_order(profile, mounts)


@contextlib.contextmanager
def _git_failure_as_mount_error() -> Iterator[None]:
    """A git failure while checking for git-ignored job scripts (#266).

    Raised while collecting mounts, before any sync, so it is reported like a
    sync failure. A git-ignored in-place script itself raises
    ``GitIgnoredScriptError``, a ``WorkflowValidationError``, unchanged.
    """
    from srunx.sync.gitignore import GitIgnoreError

    try:
        yield
    except GitIgnoreError as exc:
        raise WorkflowMountError(str(exc)) from exc


@contextlib.contextmanager
def hold_workflow_mounts(
    *,
    rt: ResolvedTransport,
    workflow_for_mounts: Workflow | None,
    sync_required: bool,
    explicit_mounts: list[MountConfig] | None = None,
    assume_yes: bool = False,
    on_event: Callable[[MountEvent], None] | None = None,
    on_locked: Callable[[str], Callable[[], None]] | None = None,
) -> Iterator[tuple[str, ...]]:
    """Lock every mount the workflow touches for the whole ``with`` body.

    Each mount is rsynced at most once, however many jobs or sweep cells use
    it. ``sync_required=False`` still takes the locks and skips the transfer.
    Yields the names of the locked mounts (empty when nothing is locked: local
    transport, no profile, no touched mount).

    Sweep callers pass ``explicit_mounts`` (the union across cells) instead of
    having the single workflow scanned.

    ``on_locked(mount_name)`` runs as each lock is acquired, before its
    rsync; the callable it returns runs just before that lock is released.

    Raises:
        SyncNotApprovedError: a first sync target needs approval and none was
            given (passed through unchanged).
        WorkflowMountError: sync or lock acquisition failed. Exceptions raised
            by the ``with`` body propagate untouched.
    """
    mounts = touched_mounts(
        rt, workflow_for_mounts, explicit_mounts, sync_required=sync_required
    )
    if not mounts or rt.profile_name is None:
        yield ()
        return

    from srunx.sync.errors import SyncNotApprovedError
    from srunx.sync.lock import SyncLockTimeoutError
    from srunx.sync.service import SyncAbortedError, mount_sync_session

    profile = _profile_for(rt)
    if profile is None:  # touched_mounts() only returns mounts for a known profile
        yield ()
        return
    config = get_config()
    with contextlib.ExitStack() as stack:
        # Only acquisition and sync errors are translated; the body below the
        # ``yield`` must surface its own failures verbatim.
        try:
            for mount in mounts:
                hook: dict[str, Any] = {}
                if on_locked is not None:
                    hook["on_locked"] = functools.partial(on_locked, mount.name)
                outcome = stack.enter_context(
                    mount_sync_session(
                        profile_name=rt.profile_name,
                        profile=profile,
                        mount=mount,
                        config=config.sync,
                        sync_required=sync_required,
                        assume_yes=assume_yes,
                        **hook,
                    )
                )
                if on_event is not None:
                    on_event(MountEvent(mount=mount.name, synced=outcome.performed))
        except SyncNotApprovedError:
            raise
        except (SyncAbortedError, SyncLockTimeoutError) as exc:
            raise WorkflowMountError(str(exc)) from exc
        except RuntimeError as exc:
            raise WorkflowMountError(f"rsync failed: {exc}") from exc

        yield tuple(m.name for m in mounts)


def sweep_locked_mounts(
    rt: ResolvedTransport,
    cell_args: list[dict[str, Any]],
    yaml_file: Path,
    *,
    sync_required: bool = True,
) -> list[MountConfig]:
    """Union of the mounts every sweep cell can touch.

    Feeds both the lock step and the adapter's ``locked_mount_names`` so the
    two agree. Empty when no profile is bound or it does not exist.
    ``sync_required`` as in :func:`touched_mounts`.
    """
    from srunx.runtime.submission_plan import collect_touched_mounts_across_cells

    profile = _profile_for(rt)
    if profile is None:
        return []
    with _git_failure_as_mount_error():
        return collect_touched_mounts_across_cells(
            yaml_file, None, cell_args, profile, reject_ignored=sync_required
        )
