"""CLI wrappers over the shared workflow mount helpers.

The logic lives in :mod:`srunx.runtime.workflow.mounts`; this module maps its
exceptions to ``typer.BadParameter`` and its events to Rich output.
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from typing import TYPE_CHECKING

import typer
from rich.console import Console

from srunx.runtime.workflow.mounts import (
    MountEvent,
    WorkflowMountError,
    hold_workflow_mounts,
    in_place_context,
    resolve_sync_flag,
)
from srunx.sync.errors import SyncNotApprovedError

if TYPE_CHECKING:
    from srunx.domain import Workflow
    from srunx.ssh.core.config import MountConfig
    from srunx.transport import ResolvedTransport

_resolve_sync_flag = resolve_sync_flag
_in_place_context = in_place_context


def _print_event(event: MountEvent) -> None:
    if event.synced:
        Console().print(f"⇅  Synced mount [cyan]{event.mount}[/cyan]")


@contextlib.contextmanager
def _hold_workflow_mounts(
    *,
    rt: ResolvedTransport,
    workflow_for_mounts: Workflow | None,
    sync_required: bool,
    explicit_mounts: list[MountConfig] | None = None,
    assume_yes: bool = False,
) -> Iterator[None]:
    """Hold the per-mount locks for the body; sync failures become ``BadParameter``."""
    manager = hold_workflow_mounts(
        rt=rt,
        workflow_for_mounts=workflow_for_mounts,
        sync_required=sync_required,
        explicit_mounts=explicit_mounts,
        assume_yes=assume_yes,
        on_event=_print_event,
    )
    try:
        manager.__enter__()
    except (WorkflowMountError, SyncNotApprovedError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    try:
        yield
    except BaseException as exc:
        # Body errors go back into the shared manager so the locks are
        # released, and propagate unchanged.
        if not manager.__exit__(type(exc), exc, exc.__traceback__):
            raise
    else:
        manager.__exit__(None, None, None)
