"""Job-history commands.

Two related-but-distinct surfaces live here:

* :func:`history` — srunx's own SQLite history. Only shows jobs
  submitted via srunx itself. Works even on clusters where SLURM
  accounting is disabled.
* :func:`sacct` — real-SLURM ``sacct`` wrapper. Queries the cluster
  accounting DB and thus sees every job SLURM has seen (including
  manual ``sbatch`` runs). Falls flat if the cluster has no
  ``slurmdbd``.

``sreport`` was dropped earlier; see commit history.
"""

import json
import sys
from datetime import UTC, datetime
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

from srunx.cli._helpers.job_id_args import parse_job_ids
from srunx.cli._helpers.state_colors import colorize_state
from srunx.cli._helpers.transport_options import ClusterOpt, QuietOpt
from srunx.common.logging import get_logger

logger = get_logger(__name__)


def history(
    job_filter: Annotated[
        list[str] | None,
        typer.Option(
            "-j",
            "--jobs",
            callback=parse_job_ids,
            help=(
                "Filter to one or more specific job IDs. Replaces the old "
                "``srunx status <id>`` command for finished jobs."
            ),
        ),
    ] = None,
    limit: Annotated[
        int, typer.Option("--limit", "-n", help="Number of jobs to show")
    ] = 50,
    refresh: Annotated[
        bool,
        typer.Option(
            "--refresh/--no-refresh",
            help=(
                "Ask each cluster for the current state of jobs that are not "
                "finished (squeue first, sacct for jobs no longer queued; 500 "
                "jobs per call), and store it. Use --no-refresh to only read "
                "srunx's database, with no scheduler contact (offline, fast)."
            ),
        ),
    ] = True,
    format: Annotated[
        str,
        typer.Option("--format", "-f", help="Output format: table or json."),
    ] = "table",
    cluster: ClusterOpt = None,
    quiet: QuietOpt = False,
) -> None:
    """Show srunx's own submission history.

    Lists jobs that srunx itself submitted (from the local SQLite at
    ``$XDG_STATE_HOME/srunx/srunx.db``). Jobs submitted outside srunx
    — e.g. from a manual ``sbatch`` on the cluster — are **not**
    listed. Use ``srunx sacct`` for that.

    With ``--cluster <name>`` results are filtered to that cluster;
    otherwise history from every cluster is shown.

    Jobs whose recorded status is not terminal are refreshed first,
    batched per cluster: ``squeue`` answers the jobs still in the queue
    (the accounting database ``sacct`` reads can lag behind it), ``sacct``
    the rest, 500 jobs per call. The result is stored unless the row
    changed meanwhile (then the stored row is shown) or the job has an open
    watch (the poller stores those). ``--no-refresh`` skips all scheduler
    contact. When a cluster cannot be queried, neither ``squeue`` nor
    ``sacct`` reports a job, or ``squeue`` no longer lists a job ``sacct``
    has not recorded as ended yet, the row shows ``UNKNOWN`` (the stored
    status is left as it was) and a warning goes to stderr. Submitted times are
    shown in local time with the UTC offset; ``--format json`` keeps the
    stored ISO 8601 values (UTC ``Z`` for times srunx wrote itself; an end
    time written by the Web poller may be the cluster's local time without
    an offset) and adds ``state_source`` (``history`` / ``squeue`` /
    ``sacct`` / ``unavailable`` / ``accounting_behind`` / ``not_found``).
    """
    if format not in ("table", "json"):
        raise typer.BadParameter(
            "must be 'table' or 'json'", param_hint="'--format' / '-f'"
        )
    try:
        from srunx.cli._helpers.transport import (
            peek_scheduler_key,
            resolve_transport_source,
        )
        from srunx.observability import history_refresh
        from srunx.observability.storage.cli_helpers import list_recent_jobs
        from srunx.transport import emit_transport_banner

        # Reading history needs no connection; ``peek_scheduler_key`` gives
        # the WHERE filter without opening an SSH adapter.
        scheduler_key: str | None = None
        if cluster:
            source = resolve_transport_source(cluster=cluster)
            scheduler_key = peek_scheduler_key(cluster=cluster)
            emit_transport_banner(label=cluster, source=source, quiet=quiet)

        # ``-j`` is pushed down into the SQL query so it finds jobs
        # older than ``--limit``. Codex follow-up #2 on PR #134.
        wanted_ids = list(job_filter) if job_filter else None
        jobs = list_recent_jobs(
            limit=limit, job_ids=wanted_ids, scheduler_key=scheduler_key
        )

        if refresh:
            result = history_refresh.refresh_history_rows(
                jobs, history_refresh.query_states_by_scheduler_key
            )
            jobs = result.rows
            err = Console(stderr=True)
            for warning in result.warnings:
                # soft_wrap: one line per warning, also when stderr is not a tty.
                err.print(
                    f"warning: {warning}",
                    style="yellow",
                    markup=False,
                    highlight=False,
                    soft_wrap=True,
                )
        else:
            jobs = [{**job, "state_source": "history"} for job in jobs]

        if format == "json":
            typer.echo(json.dumps(jobs, indent=2, default=str))
            return

        console = Console()
        if not jobs:
            console.print("[yellow]No job history found[/yellow]")
            return

        table = Table()
        table.add_column("Job ID", style="cyan")
        table.add_column("Name", style="magenta")
        table.add_column("Status", style="green")
        table.add_column("Submitted", style="yellow")
        table.add_column("Duration", justify="right")
        table.add_column("GPUs", justify="right")

        for job in jobs:
            table.add_row(
                str(job["job_id"]),
                job["job_name"],
                job["status"],
                _local_time(job["submitted_at"]),
                _format_duration(job["duration_seconds"]),
                str(job["gpus_per_node"] or 0),
            )

        console.print(table)

    except (typer.Exit, typer.BadParameter):
        raise
    except Exception as e:
        logger.error(f"Error retrieving job history: {e}")
        sys.exit(1)


def _format_duration(seconds: int | None) -> str:
    if not seconds:
        return ""
    mins, secs = divmod(int(seconds), 60)
    hours, mins = divmod(mins, 60)
    if hours > 0:
        return f"{hours}h {mins}m"
    if mins > 0:
        return f"{mins}m {secs}s"
    return f"{secs}s"


def _local_time(stored: str | None) -> str:
    """A stored UTC timestamp in local time with its offset (``+09:00``).

    srunx stores ``submitted_at`` in UTC; a value without an offset is
    taken as UTC too.
    """
    if not stored:
        return ""
    try:
        dt = datetime.fromisoformat(stored)
    except ValueError:
        return stored
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone().strftime("%Y-%m-%d %H:%M %:z")


def sacct(
    job_filter: Annotated[
        list[str] | None,
        typer.Option(
            "-j",
            "--jobs",
            callback=parse_job_ids,
            help="Filter to one or more specific job IDs (sacct -j).",
        ),
    ] = None,
    user: Annotated[
        str | None,
        typer.Option(
            "-u",
            "--user",
            help=(
                "Filter to a single username. Omit (and omit -a) to use "
                "sacct's implicit current-user default."
            ),
        ),
    ] = None,
    all_users: Annotated[
        bool,
        typer.Option(
            "-a",
            "--allusers",
            help="Show every user's jobs (overrides -u).",
        ),
    ] = False,
    start_time: Annotated[
        str | None,
        typer.Option(
            "-S",
            "--starttime",
            help="sacct --starttime (e.g. '2026-04-20', 'now-1day').",
        ),
    ] = None,
    end_time: Annotated[
        str | None,
        typer.Option("-E", "--endtime", help="sacct --endtime."),
    ] = None,
    state: Annotated[
        str | None,
        typer.Option(
            "-s",
            "--state",
            help="Comma-separated states (e.g. 'FAILED,TIMEOUT').",
        ),
    ] = None,
    partition: Annotated[
        str | None,
        typer.Option("-p", "--partition", help="Filter to a single partition."),
    ] = None,
    show_steps: Annotated[
        bool,
        typer.Option(
            "--show-steps",
            help=(
                "Include job-step rows (.batch / .extern / .N). Hidden by "
                "default because the parent row already summarises them."
            ),
        ),
    ] = False,
    show_account: Annotated[
        bool,
        typer.Option("--show-account", help="Add the Account column."),
    ] = False,
    show_start_end: Annotated[
        bool,
        typer.Option(
            "--show-times",
            help="Add the Submit / Start / End time columns.",
        ),
    ] = False,
    format: Annotated[
        str,
        typer.Option("--format", "-f", help="Output format: table or json."),
    ] = "table",
    cluster: ClusterOpt = None,
    quiet: QuietOpt = False,
) -> None:
    """Query SLURM accounting via the real ``sacct`` binary.

    Unlike :func:`history` (which reads srunx's own SQLite), this
    shells out to ``sacct`` on the cluster, so it sees **every** job
    SLURM has accounted for — including manual ``sbatch`` runs done
    outside srunx. Requires a cluster with ``slurmdbd`` accounting
    enabled; otherwise the output will be empty.

    Default columns: Job ID, User, Name, Partition, State, ExitCode,
    Elapsed. Use ``--show-account`` / ``--show-times`` to add more.
    ``--format json`` always emits every field.

    Examples:
        srunx sacct
        srunx sacct -j 12345
        srunx sacct -u alice -s FAILED
        srunx sacct -a -S now-1day
        srunx sacct --show-steps
        srunx sacct --cluster dgx -j 9876 --format json
    """
    from typing import cast

    from srunx.cli._helpers.transport import resolve_transport
    from srunx.slurm.accounting import (
        SacctRow,
        fetch_sacct_rows_local,
        fetch_sacct_rows_ssh,
        filter_out_steps,
    )

    try:
        job_ids = list(job_filter) if job_filter else None
        with resolve_transport(cluster=cluster, quiet=quiet) as rt:
            rows: list[SacctRow]
            if rt.transport_type == "ssh":
                from srunx.slurm.clients.ssh import SlurmSSHClient

                adapter = cast(SlurmSSHClient, rt.job_ops)
                rows = fetch_sacct_rows_ssh(
                    adapter,
                    job_ids=job_ids,
                    user=user,
                    all_users=all_users,
                    start_time=start_time,
                    end_time=end_time,
                    state=state,
                    partition=partition,
                )
            else:
                rows = fetch_sacct_rows_local(
                    job_ids=job_ids,
                    user=user,
                    all_users=all_users,
                    start_time=start_time,
                    end_time=end_time,
                    state=state,
                    partition=partition,
                )

        if not show_steps:
            rows = filter_out_steps(rows)

        if format == "json":
            Console().print(json.dumps([row.to_dict() for row in rows], indent=2))
            return

        if not rows:
            Console().print("[yellow]No accounting records[/yellow]")
            return

        table = Table()
        table.add_column("Job ID", style="cyan")
        table.add_column("User")
        table.add_column("Name", style="magenta", overflow="fold")
        table.add_column("Partition")
        if show_account:
            table.add_column("Account")
        table.add_column("State")
        table.add_column("ExitCode", justify="right")
        table.add_column("Elapsed", justify="right")
        if show_start_end:
            table.add_column("Submit")
            table.add_column("Start")
            table.add_column("End")

        for row in rows:
            cells: list[str] = [
                row.job_id,
                row.user or "-",
                row.job_name,
                row.partition or "-",
            ]
            if show_account:
                cells.append(row.account or "-")
            cells += [
                colorize_state(row.state or "UNKNOWN"),
                row.exit_code or "-",
                row.elapsed or "-",
            ]
            if show_start_end:
                cells += [
                    row.submit or "-",
                    row.start or "-",
                    row.end or "-",
                ]
            table.add_row(*cells)

        Console().print(table)

    except (typer.Exit, typer.BadParameter):
        raise
    except Exception as e:
        logger.error(f"Error running sacct: {e}")
        Console().print(f"[red]Error: {e}[/red]")
        sys.exit(1)
