"""Renderer for the ``sbatch --snapshot`` dry run.

The logic (validation, planning, submission) lives in
:mod:`srunx.runtime.sbatch.snapshot`.
"""

from __future__ import annotations

from collections.abc import Sequence

from rich.console import Console

from srunx.runtime.sbatch.snapshot import snapshot_dry_run_data
from srunx.snapshot import SnapshotPlan


def print_snapshot_dry_run(
    console: Console,
    plan: SnapshotPlan,
    *,
    profile_name: str | None,
    extra_sbatch_args: Sequence[str] = (),
) -> None:
    data = snapshot_dry_run_data(
        plan, profile_name=profile_name, extra_sbatch_args=extra_sbatch_args
    )
    console.print("  Snapshot mode (no remote call in dry run):")
    console.print(f"    Commit: {data['commit']}")
    console.print(f"    Repo id: {data['repo_id']}")
    console.print(f"    Snapshot root: {data['snapshot_root']}")
    console.print(f"    Snapshot path: {data['snapshot_path']}")
    console.print(f"    Script (in commit): {data['script_in_commit']}")
    console.print(f"    Job cwd (in snapshot): {data['job_cwd']}")
    for w in data["warnings"]:
        console.print(f"    [yellow]warning: {w}[/yellow]")
