"""``srunx scancel`` — cancel a running job."""

from typing import Annotated

import typer
from rich.console import Console

import srunx.slurm.local as _slurm_local  # noqa: E402,I001 — kept so ``patch("srunx.slurm.local.Slurm")`` intercepts all call sites
from srunx.cli._helpers.job_id_args import parse_job_id
from srunx.cli._helpers.transport import job_target, resolve_transport
from srunx.cli._helpers.transport_options import ClusterOpt, QuietOpt
from srunx.common.exceptions import JobNotFoundError, TransportError


def scancel(
    job_id: Annotated[
        str, typer.Argument(help="Job ID to cancel", callback=parse_job_id)
    ],
    cluster: ClusterOpt = None,
    quiet: QuietOpt = False,
) -> None:
    """Cancel a running job."""
    try:
        cluster, source = job_target(job_id, cluster)
        with resolve_transport(
            cluster=cluster, source_override=source, quiet=quiet
        ) as rt:
            if rt.transport_type == "local":
                client = _slurm_local.Slurm()
                client.cancel(job_id)
            else:
                rt.job_ops.cancel(job_id)

        console = Console()
        console.print(f"✅ Job {job_id} cancelled successfully")

    except JobNotFoundError:
        typer.secho(
            f"Job {job_id} not found",
            err=True,
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=1) from None
    except (typer.Exit, typer.BadParameter):
        raise
    except TransportError as exc:
        typer.secho(f"Transport error: {exc}", err=True, fg=typer.colors.RED)
        raise typer.Exit(code=1) from None
    except Exception as e:
        typer.secho(
            f"Error cancelling job {job_id}: {e}", err=True, fg=typer.colors.RED
        )
        raise typer.Exit(code=1) from e
