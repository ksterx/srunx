"""Private helpers backing ``srunx sbatch``: rendering of service events and the
dry-run sync preview (Rich output). Everything that decides or submits lives
in :mod:`srunx.runtime.sbatch`.
"""

from __future__ import annotations

import typer
from rich.console import Console

from srunx.runtime.sbatch.request import SbatchEvent, SbatchPlan


def _print_event(event: SbatchEvent) -> None:
    """Show service progress: snapshot status on stderr, sync on stdout."""
    if event.kind == "snapshot":
        typer.echo(event.message, err=True)
    elif event.kind == "sync":
        Console().print(f"⇅  Synced mount [cyan]{event.mount}[/cyan]")


def _print_in_place_sync_preview(*, console: Console, plan: SbatchPlan) -> None:
    """Show the rsync ``-n -i`` preview for an SSH in-place dry-run.

    Reads the route and the sync decision from *plan*; quietly no-ops unless
    the plan runs a script in place. Failures from the rsync subprocess itself
    are caught and surfaced as a single coloured line: the preview is
    best-effort and must never abort the larger ``--dry-run`` flow.
    """
    mount = plan.in_place_mount
    if plan.route != "in_place" or mount is None:
        return
    console.print(f"  Mount: {mount.name}  {mount.local} → {mount.remote}")
    if not mount.sync_enabled:
        console.print("  Sync: disabled for this mount (sync = false)")
        return

    if not plan.sync_required:
        console.print(f"  Sync: skipped (--no-sync) for mount '{mount.name}'")
        return

    from srunx.ssh.core.config import ConfigManager

    profile = ConfigManager().get_profile(plan.cluster_name)
    if profile is None:
        return
    console.print(f"  Sync preview for mount [cyan]{mount.name}[/cyan]:")
    try:
        from srunx.sync.mount_helpers import sync_mount_by_name

        output = sync_mount_by_name(profile, mount.name, dry_run=True)
    except RuntimeError as exc:
        console.print(f"    [red]rsync preview failed: {exc}[/red]")
        return

    if not output.strip():
        console.print("    (no changes — remote already up to date)")
        return
    # Itemize output escapes anything it will not print, so a non-ASCII name
    # arrives as ``\#343\#203...``. Show the filename the user recognises.
    from srunx.sync.rsync import unescape_rsync_path

    for line in output.splitlines():
        console.print(f"    {unescape_rsync_path(line)}")
