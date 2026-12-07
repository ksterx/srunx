"""``srunx scancel`` — cancel jobs by id, or by ``--name`` / ``--state``.

Several ids go to one native ``scancel`` per cluster. Without ``--cluster``
each id's cluster comes from srunx history and the ids are cancelled per
cluster; an id with no single cluster in history stops the whole command
(exit 2) before anything is cancelled. Each id is reported as cancelled, not
found, not cancelled (scancel refused it) or failed, and the exit code is 1
when any id was not cancelled.

``--name`` / ``--state`` are passed to native ``scancel`` on the selected
cluster, so they cancel exactly what ``scancel --name/--state`` would there.
They cannot be combined with ids: scancel then skips non-matching ids without
saying so, and srunx could not report each id truthfully.
"""

from typing import Annotated

import click
import typer
from rich.console import Console

import srunx.slurm.local as _slurm_local  # noqa: E402,I001 — kept so ``patch("srunx.slurm.local.Slurm")`` intercepts all call sites
from srunx.cli._helpers.job_id_args import parse_job_ids
from srunx.cli._helpers.transport import (
    jobs_by_cluster,
    peek_scheduler_key,
    resolve_transport,
)
from srunx.cli._helpers.transport_options import ClusterOpt, QuietOpt
from srunx.slurm.scancel import (
    CancelOutcome,
    ScancelResult,
    normalize_state_filter,
)
from srunx.transport.registry import ResolvedTransport, TransportSource


def _parse_name(value: str | None) -> str | None:
    if value is not None and not value.strip():
        raise typer.BadParameter("must not be empty")
    return value


def _parse_state(value: str | None) -> str | None:
    if value is None:
        return None
    try:
        return normalize_state_filter(value)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from None


def _cancel_many(
    rt: ResolvedTransport, job_ids: list[str], **filters: str | None
) -> ScancelResult:
    if rt.transport_type == "local":
        return _slurm_local.Slurm().cancel_many(job_ids, **filters)
    return rt.job_ops.cancel_many(job_ids, **filters)


def _cancel_group(
    cluster: str, source: TransportSource | None, job_ids: list[str], quiet: bool
) -> list[CancelOutcome]:
    try:
        with resolve_transport(
            cluster=cluster, source_override=source, quiet=quiet
        ) as rt:
            return _cancel_many(rt, job_ids).outcomes
    except (typer.Exit, typer.BadParameter):
        raise
    except Exception as exc:  # noqa: BLE001 — one cluster failing must not hide the others' results
        return [CancelOutcome(j, "failed", str(exc)) for j in job_ids]


def _report(outcome: CancelOutcome, console: Console) -> None:
    job_id = outcome.job_id
    if outcome.status == "cancelled":
        console.print(f"✅ Job {job_id} cancelled successfully")
        return
    if outcome.status == "not_found":
        message = f"Job {job_id} not found"
    elif outcome.status == "refused":
        message = f"Job {job_id} not cancelled: {outcome.detail}"
    else:
        message = f"Error cancelling job {job_id}: {outcome.detail}"
    typer.secho(message, err=True, fg=typer.colors.RED)


def _cancel_by_filter(
    cluster: str | None, name: str | None, state: str | None, quiet: bool
) -> None:
    try:
        with resolve_transport(cluster=cluster, quiet=quiet) as rt:
            result = _cancel_many(rt, [], name=name, state=state)
    except (typer.Exit, typer.BadParameter):
        raise
    except Exception as exc:  # noqa: BLE001 — reported as one line, exit 1
        typer.secho(f"Error running scancel: {exc}", err=True, fg=typer.colors.RED)
        raise typer.Exit(code=1) from None
    if result.stderr.strip():
        typer.echo(result.stderr.rstrip(), err=True)
    if result.returncode != 0:
        typer.secho(
            f"scancel exited {result.returncode}", err=True, fg=typer.colors.RED
        )
        raise typer.Exit(code=1)
    filters = " ".join(
        f"--{flag}={value}"
        for flag, value in (("name", name), ("state", state))
        if value is not None
    )
    Console().print(f"✅ scancel {filters} done")


def scancel(
    job_ids: Annotated[
        list[str] | None,
        typer.Argument(
            help=(
                "Job IDs to cancel: 123 (a whole array), array task 123_4, "
                "range 123_[1-3]. Several are sent to one scancel per cluster."
            ),
            callback=parse_job_ids,
            show_default=False,
        ),
    ] = None,
    name: Annotated[
        str | None,
        typer.Option(
            "--name",
            "-n",
            help="Cancel jobs with this name (native scancel --name).",
            callback=_parse_name,
        ),
    ] = None,
    state: Annotated[
        str | None,
        typer.Option(
            "--state",
            "-t",
            help=(
                "Cancel jobs in this state: PENDING, RUNNING or SUSPENDED "
                "(native scancel --state)."
            ),
            callback=_parse_state,
        ),
    ] = None,
    cluster: ClusterOpt = None,
    quiet: QuietOpt = False,
) -> None:
    """Cancel jobs by ID, or by --name / --state like native scancel."""
    ids = list(dict.fromkeys(job_ids or []))
    has_filter = name is not None or state is not None
    if not ids and not has_filter:
        raise click.UsageError(
            "Missing argument 'JOB_IDS...': give one or more job IDs, "
            "or --name / --state."
        )
    if ids and has_filter:
        raise click.UsageError(
            "--name / --state cannot be combined with job IDs "
            "(srunx could not tell which IDs matched); use one or the other."
        )
    if not ids:
        _cancel_by_filter(cluster, name, state, quiet)
        return

    groups = jobs_by_cluster(ids, cluster)
    for target, _source, _ids in groups:
        peek_scheduler_key(cluster=target)  # unknown cluster: exit 2, nothing cancelled

    console = Console()
    failed = False
    for target, source, group_ids in groups:
        for outcome in _cancel_group(target, source, group_ids, quiet):
            _report(outcome, console)
            failed |= outcome.status != "cancelled"
    if failed:
        raise typer.Exit(code=1)
