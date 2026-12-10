"""``srunx scancel`` — cancel jobs by id, or your own jobs by ``--name`` / ``--state``.

Several ids go to one native ``scancel -v`` per cluster. Without ``--cluster``
each id's cluster comes from srunx history (an array task or range matches its
recorded parent) and the ids are cancelled per cluster; an id with no single
cluster in history stops the whole command (exit 2) before anything is
cancelled. Each id is reported as cancelled (scancel confirmed it), not found,
not cancelled (scancel refused it) or "may not be cancelled" (scancel confirmed
nothing, e.g. it did not finish), and the exit code is 1 when any id was not
confirmed cancelled. When ``SLURM_CLUSTERS`` names several clusters where
scancel would run, scancel is not run for that cluster's ids (one line).

``--name`` / ``--state`` need an explicit ``--cluster`` and only reach the
caller's own jobs there (``--user=<uid>`` is always added; native scancel
would otherwise ask to cancel every matching job of every user). They cannot
be combined with ids: scancel then skips non-matching ids without saying so.

Errors in the arguments exit 2 with one ``Error: ...`` line.
"""

from typing import Annotated, NoReturn

import typer
from rich.console import Console

import srunx.slurm.local as _slurm_local  # noqa: E402,I001 — kept so ``patch("srunx.slurm.local.Slurm")`` intercepts all call sites
from srunx.cli._helpers.transport import (
    jobs_by_cluster,
    peek_scheduler_key,
    resolve_transport,
)
from srunx.cli._helpers.transport_options import ClusterOpt, QuietOpt
from srunx.common.exceptions import AmbiguousClustersError
from srunx.slurm.scancel import (
    CancelOutcome,
    ScancelResult,
    kill_errors,
    normalize_state_filter,
    other_errors,
    terminated_job_ids,
    validate_scancel_job_id,
)
from srunx.transport.registry import ResolvedTransport, TransportSource


def _usage_error(message: str) -> NoReturn:
    typer.secho(f"Error: {message}", err=True, fg=typer.colors.RED)
    raise typer.Exit(code=2)


def _parse_ids(values: list[str]) -> list[str]:
    ids: list[str] = []
    for value in values:
        try:
            ids.append(validate_scancel_job_id(value))
        except ValueError:
            _usage_error(f"invalid job id {value!r} (expected 123, 123_4 or 123_[1-3])")
    return list(dict.fromkeys(ids))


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
    except (typer.Exit, typer.BadParameter, AmbiguousClustersError):
        raise
    except Exception as exc:  # noqa: BLE001 — one cluster failing must not hide the others' results
        return [CancelOutcome(j, "unknown", str(exc)) for j in job_ids]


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
        message = f"Job {job_id} may not be cancelled: {outcome.detail}"
    typer.secho(message, err=True, fg=typer.colors.RED)


def _cancel_by_filter(
    cluster: str, name: str | None, state: str | None, quiet: bool
) -> None:
    try:
        with resolve_transport(cluster=cluster, quiet=quiet) as rt:
            result = _cancel_many(rt, [], name=name, state=state)
    except (typer.Exit, typer.BadParameter):
        raise
    except AmbiguousClustersError as exc:  # scancel never ran
        typer.secho(f"Error: {exc}", err=True, fg=typer.colors.RED)
        raise typer.Exit(code=1) from None
    except Exception as exc:  # noqa: BLE001 — reported as one line, exit 1
        typer.secho(f"Error running scancel: {exc}", err=True, fg=typer.colors.RED)
        raise typer.Exit(code=1) from None
    if result.not_run:  # e.g. a read-only SCANCEL_* variable on the cluster
        typer.secho(f"Error: {result.not_run}", err=True, fg=typer.colors.RED)
        raise typer.Exit(code=1)

    filters = " ".join(
        f"--{flag}={value}"
        for flag, value in (("name", name), ("state", state))
        if value is not None
    )
    cancelled = terminated_job_ids(result.stderr)
    if not result.completed:
        # "Terminating" lines precede the kill requests, so a scancel that did
        # not finish confirms nothing (see srunx.slurm.scancel).
        for line in other_errors(result.stderr):
            typer.secho(line, err=True, fg=typer.colors.RED)
        message = f"scancel did not finish ({result.returncode})"
        if cancelled:
            message += f"; jobs {', '.join(cancelled)} may not be cancelled"
        typer.secho(message, err=True, fg=typer.colors.RED)
        raise typer.Exit(code=1)
    if cancelled:
        Console().print(
            f"✅ Cancelled {len(cancelled)} of your jobs or array ranges: "
            f"{', '.join(cancelled)}"
        )
    errors = kill_errors(result.stderr)
    for job_id, reason in errors:
        typer.secho(
            f"Job {job_id} not cancelled: {reason}", err=True, fg=typer.colors.RED
        )
    if result.returncode != 0:
        for line in other_errors(result.stderr):
            typer.secho(line, err=True, fg=typer.colors.RED)
        typer.secho(
            f"scancel exited {result.returncode}", err=True, fg=typer.colors.RED
        )
        raise typer.Exit(code=1)
    if errors:
        raise typer.Exit(code=1)
    if not cancelled:
        Console().print(f"No job of yours matched {filters}")


def scancel(
    job_ids: Annotated[
        list[str] | None,
        typer.Argument(
            help=(
                "Job IDs to cancel: 123 (a whole array), array task 123_4, "
                "range 123_[1-3]. Several are sent to one scancel per cluster."
            ),
            show_default=False,
        ),
    ] = None,
    name: Annotated[
        str | None,
        typer.Option(
            "--name",
            "-n",
            help="Cancel your jobs with this name (needs --cluster).",
        ),
    ] = None,
    state: Annotated[
        str | None,
        typer.Option(
            "--state",
            "-t",
            help=(
                "Cancel your jobs in this state: PENDING, RUNNING or "
                "SUSPENDED (needs --cluster)."
            ),
        ),
    ] = None,
    cluster: ClusterOpt = None,
    quiet: QuietOpt = False,
) -> None:
    """Cancel jobs by ID, or your own jobs by --name / --state."""
    ids = _parse_ids(job_ids or [])
    if name is not None and not name.strip():
        _usage_error("--name must not be empty")
    if name is not None and any(ord(c) < 0x20 or ord(c) == 0x7F for c in name):
        _usage_error("--name must not contain control characters")
    if state is not None:
        try:
            state = normalize_state_filter(state)
        except ValueError as exc:
            _usage_error(f"--state: {exc}")
    has_filter = name is not None or state is not None
    if not ids and not has_filter:
        _usage_error(
            "Missing argument 'JOB_IDS...': give one or more job IDs, "
            "or --name / --state with --cluster."
        )
    if ids and has_filter:
        _usage_error(
            "--name / --state cannot be combined with job IDs "
            "(srunx could not tell which IDs matched); use one or the other."
        )

    try:
        if not ids:
            if not cluster:
                _usage_error(
                    "--name / --state need an explicit --cluster "
                    "($SRUNX_CLUSTER and default clusters are not used)."
                )
            peek_scheduler_key(cluster=cluster)
            _cancel_by_filter(cluster, name, state, quiet)
            return
        groups = jobs_by_cluster(ids, cluster)
        for target, _source, _ids in groups:
            peek_scheduler_key(cluster=target)  # unknown cluster: cancel nothing
    except typer.BadParameter as exc:
        _usage_error(" ".join(exc.format_message().split()))

    console = Console()
    failed = False
    for target, source, group_ids in groups:
        try:
            outcomes = _cancel_group(target, source, group_ids, quiet)
        except AmbiguousClustersError as exc:  # scancel never ran: one line
            typer.secho(
                f"Jobs {', '.join(group_ids)} not cancelled on {target}: {exc}",
                err=True,
                fg=typer.colors.RED,
            )
            failed = True
            continue
        for outcome in outcomes:
            _report(outcome, console)
            failed |= outcome.status != "cancelled"
    if failed:
        raise typer.Exit(code=1)
