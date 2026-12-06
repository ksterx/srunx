"""Rendering and execution helpers for ``srunx snapshot list`` / ``prune``.

Pure presentation plus the per-repo deletion loop; all decisions come from
:mod:`srunx.snapshot.prune` and all remote work from
:mod:`srunx.snapshot.inventory`.
"""

from __future__ import annotations

from rich.console import Console
from rich.markup import escape
from rich.table import Table

from srunx.snapshot.gc import (  # noqa: F401 - list_as_json / slurm_runner re-exported for callers
    Pruner,
    execute_prune,
    last_requested,
    leases_for,
    list_as_json,
    slurm_runner,
    snapshot_state,
)
from srunx.snapshot.inventory import Inventory, LeaseRecord
from srunx.snapshot.job_states import JobState, JobStateReport
from srunx.snapshot.prune import (
    PrunePlan,
    PrunePolicy,
    format_age,
    referencing_jobs,
)


def _age_text(now: int | None, then: int | None) -> str:
    if now is None or then is None:
        return "-"
    return f"{format_age(now - then)} ago"


def _job_text(job: JobState | None) -> str:
    if job is None or job.kind == "unknown":
        return "unknown"
    if job.kind == "terminal":
        return f"{job.state} (finished)"
    return str(job.state)


def _lease_text(rec: LeaseRecord, jobs: JobStateReport) -> str:
    lease = rec.lease
    assert lease is not None
    where = f"{lease.profile}, {lease.cluster or 'cluster unknown'}"
    if lease.state == "provisional" or lease.job_id is None:
        return f"provisional (no job id) [{lease.profile}]"
    state = _job_text(jobs.states.get(lease.job_id))
    return f"job {lease.job_id} {state} [{where}]"


def render_list_table(
    console: Console,
    inventory: Inventory,
    jobs: JobStateReport,
    *,
    show_size: bool = False,
) -> None:
    """One table per repo: snapshots, their leases with live job states, referencing jobs."""
    if not inventory.exists:
        console.print(f"No snapshot root yet: {escape(inventory.root)}")
        return
    if not inventory.repos:
        console.print(f"No snapshots under {escape(inventory.root)}")
        return
    for repo in inventory.repos:
        title = escape(f"{repo.repo_id}  ({repo.repo_dir})")
        if repo.locked_since is not None:
            since = _age_text(inventory.now, repo.locked_since)
            title += f"  locked since {escape(since)}"
        console.print(f"[bold]{title}[/bold]")
        if repo.skipped is not None:
            console.print(f"  skipped: {escape(repo.skipped)}")
            continue
        table = Table(show_header=True, header_style="bold")
        table.add_column("SHA")
        table.add_column("State")
        table.add_column("Last requested")
        if show_size:
            table.add_column("Size (KiB)", justify="right")
        table.add_column("Leases")
        table.add_column("Referenced by job")
        for snap in repo.snapshots:
            leases = "\n".join(
                escape(_lease_text(r, jobs)) for r in leases_for(repo, snap.sha)
            )
            refs = referencing_jobs(repo.repo_id, snap.sha, jobs.queue)
            row = [
                snap.sha[:12],
                snapshot_state(snap),
                _age_text(inventory.now, last_requested(snap)),
            ]
            if show_size:
                row.append("-" if snap.size_kb is None else str(snap.size_kb))
            row += [leases or "-", ", ".join(str(i) for i in refs) or "-"]
            table.add_row(*row)
        console.print(table)
        bad = [r for r in repo.leases if r.lease is None]
        for rec in bad:
            console.print(
                escape(f"  unreadable lease {rec.filename}: {rec.error}"),
                style="yellow",
            )
        if repo.trash:
            console.print(f"  {len(repo.trash)} leftover trash director(y/ies)")
        for name in repo.stray:
            console.print(escape(f"  unrecognised entry: {name}"), style="dim")
    for name in inventory.stray:
        console.print(escape(f"unrecognised entry in the root: {name}"), style="dim")


def render_plan(console: Console, plan: PrunePlan, policy: PrunePolicy) -> None:
    """One line per snapshot with the action and the reason."""
    for v in plan.verdicts:
        action = "remove" if v.remove else "keep"
        style = "red" if v.remove else "green"
        console.print(
            f"[{style}]{action:<6}[/{style}] "
            f"{escape(v.repo.repo_id)}/{v.snapshot.sha[:12]}  {escape(v.message)}"
        )
    for repo in plan.skipped_repos:
        console.print(
            f"[yellow]skip  [/yellow] {escape(repo.repo_id)}  {escape(repo.skipped or '')}"
        )
    for repo in plan.trash_repos:
        console.print(
            f"[red]clean [/red] {escape(repo.repo_id)}  "
            f"{len(repo.trash)} leftover trash director(y/ies) from an interrupted prune"
        )
    n = len(plan.removals)
    console.print(
        f"{n} snapshot(s) to remove, {len(plan.verdicts) - n} kept "
        f"(older than {format_age(policy.older_than)})"
    )


def execute_plan(
    store: Pruner,
    inventory: Inventory,
    plan: PrunePlan,
    err: Console,
    out: Console | None = None,
) -> int:
    """Run the locked deletion and print it; 1 when any repo raised or any sha failed.

    A failing repo never stops the others. ``CHANGED`` shas are reported as
    kept and are not errors; left-alone trash entries are warnings only.
    """
    out = out or Console()
    execution = execute_prune(store, inventory, plan)
    for repo in execution.repos:
        name = repo.name
        result = repo.result
        if result is None:
            err.print(
                f"Error: {name}: {repo.error}",
                style="red",
                markup=False,
                highlight=False,
            )
            continue
        for sha in result.removed:
            out.print(f"removed {escape(name)}/{sha[:12]}")
        for sha in result.changed:
            out.print(
                f"kept    {escape(name)}/{sha[:12]}  changed since the inventory (left untouched)"
            )
        for sha, reason in result.failed:
            err.print(
                f"FAILED  {name}/{sha[:12]}  {reason}",
                style="red",
                markup=False,
                highlight=False,
            )
        for warning in repo.warnings:
            err.print(
                f"warning: {warning}", style="yellow", markup=False, highlight=False
            )
    return 0 if execution.ok else 1
