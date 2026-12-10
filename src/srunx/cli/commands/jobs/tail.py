"""``srunx tail`` — display job logs (one-shot or --follow)."""

import sys
from typing import Annotated, Any

import typer

from srunx.cli._helpers.job_id_args import parse_job_id
from srunx.cli._helpers.transport import job_target, resolve_transport
from srunx.cli._helpers.transport_options import ClusterOpt, QuietOpt
from srunx.common.exceptions import JobNotFoundError, TransportError
from srunx.slurm.logs import LogNotFoundError, LogUnreadableError
from srunx.slurm.states import SLURM_TERMINAL_JOB_STATES


def _write(chunk: Any) -> bool:
    """Print a chunk raw (stdout / stderr); true when it held anything."""
    if chunk.stdout:
        sys.stdout.write(chunk.stdout)
        sys.stdout.flush()
    if chunk.stderr:
        sys.stderr.write(chunk.stderr)
        sys.stderr.flush()
    return bool(chunk.stdout or chunk.stderr)


def _job_end(job_ops: Any, job_id: str) -> str | None:
    """A notice saying the job has ended, or ``None`` while it may still write."""
    try:
        # The queue snapshot keeps SLURM's own state (``status()`` has no
        # JobStatus for NODE_FAIL, BOOT_FAIL, DEADLINE, ...). ``status()``
        # is asked only when the queue has no answer, to tell a job SLURM
        # no longer knows from one that could not be looked up.
        snap = job_ops.queue_by_ids([job_id]).get(job_id)
        if snap is not None:
            state = str(snap.status)
        else:
            state = str(job_ops.status(job_id).status.value)
    except JobNotFoundError:
        return f"(job {job_id} is no longer known to SLURM)"
    except Exception:  # noqa: BLE001 — a failed status check just means "keep following"
        return None
    if state in SLURM_TERMINAL_JOB_STATES:
        return f"(job {job_id} finished: {state})"
    return None


def _run_tail_follow(
    job_ops: Any,
    *,
    job_id: str,
    job_name: str | None,
    last: int | None,
    interval: float,
    stop_when_done: bool,
) -> None:
    """Stream incremental log output of a job until Ctrl+C.

    Mirrors the structural pattern of :func:`_run_squeue_live` — each poll
    runs inside a ``try`` that renders transient failures (log file not yet
    created, SSH hiccup) as a dim notice without killing the loop, and
    :class:`KeyboardInterrupt` exits cleanly. A notice is printed only when
    its text differs from the previous one, so a job that has no log yet
    does not repeat the same line every poll. Offsets stay where they were
    on a failed poll, so the log is picked up from its start once it
    appears. A log that became shorter than the offset (a requeued job
    rewrote it) is read again from the start after a notice, as ``tail -f``
    does.

    Log writes go straight to ``sys.stdout`` / ``sys.stderr`` (not
    through Rich) because this is an append-oriented stream, not a
    rewritten snapshot — using :class:`~rich.live.Live` would wipe and
    redraw every tick and destroy the scrollback the user is there to
    read.

    ``last`` applies to the **initial** chunk only; subsequent ticks
    print every new byte. Matches how ``tail -fn N`` works at the OS
    level. With ``stop_when_done`` (local clusters) the loop also ends
    once a poll printed nothing and the job is in a terminal state, after
    one last poll for bytes written just before the end; over SSH it polls
    until Ctrl+C, as ``tail -f`` does.
    """
    import time as _time

    offsets = [0, 0]
    shown: list[str | None] = [None]

    def notice(text: str) -> None:
        if text != shown[0]:
            typer.secho(text, err=True, fg=typer.colors.BRIGHT_BLACK)
            shown[0] = text

    def poll(last_n: int | None) -> bool:
        try:
            chunk = job_ops.tail_log_incremental(
                job_id, offsets[0], offsets[1], last_n=last_n, job_name=job_name
            )
        except (LogNotFoundError, LogUnreadableError) as exc:
            notice(f"(log not yet available: {exc})")
            return False
        except Exception as exc:  # noqa: BLE001 — keep the tail alive through transient errors
            notice(f"(poll failed, retrying: {exc})")
            return False
        if getattr(chunk, "restarted", False) is True:
            # Each rewrite is news, so this bypasses the repeat filter.
            typer.secho(
                "(log file was rewritten; reading it from the start)",
                err=True,
                fg=typer.colors.BRIGHT_BLACK,
            )
            shown[0] = None
        offsets[0], offsets[1] = chunk.stdout_offset, chunk.stderr_offset
        return _write(chunk)

    try:
        # First poll with ``last_n`` so only the tail of a large log is
        # read (over SSH: only the tail crosses the wire).
        printed = poll(last)
        while True:
            if stop_when_done and not printed:
                ended = _job_end(job_ops, job_id)
                if ended is not None:
                    poll(None)
                    typer.secho(ended, err=True, fg=typer.colors.BRIGHT_BLACK)
                    return
            _time.sleep(interval)
            printed = poll(None)
    except KeyboardInterrupt:
        return


def tail(
    job_id: Annotated[
        str,
        typer.Argument(help="Job ID to show logs for", callback=parse_job_id),
    ],
    follow: Annotated[
        bool,
        typer.Option("--follow", "-f", help="Stream logs in real-time (like tail -f)"),
    ] = False,
    interval: Annotated[
        float,
        typer.Option(
            "--interval",
            help="Seconds between polls when --follow is set. Default 2s.",
        ),
    ] = 2.0,
    last: Annotated[
        int,
        typer.Option(
            "--last",
            "-n",
            help=(
                "Show only the last N lines (default 10, matches native "
                "``tail``; at most the last 16 MiB). Use ``--all`` to dump "
                "the entire log."
            ),
        ),
    ] = 10,
    show_all: Annotated[
        bool,
        typer.Option(
            "--all",
            help=(
                "Dump the entire log instead of the last ``--last`` lines. "
                "A multi-GB log will transfer across SSH as-is."
            ),
        ),
    ] = False,
    job_name: Annotated[
        str | None,
        typer.Option("--name", help="Job name for better log file detection"),
    ] = None,
    cluster: ClusterOpt = None,
    quiet: QuietOpt = False,
) -> None:
    """Display job logs with optional real-time streaming.

    Defaults to the last 10 lines of the log (native ``tail``
    convention). Pass ``-n N`` for a different cap, or ``--all`` to
    dump everything. With ``--follow`` / ``-f``, the default also
    applies to the initial frame — subsequent ticks stream only the
    delta regardless.

    The log is found through SLURM (scontrol, squeue, sacct), then under
    the job's working directory, then by file name in ``$SLURM_LOG_DIR``
    and the current directory (local) or the home directory (SSH). Exits 1
    when no log is found or it cannot be read.
    """
    if follow and interval <= 0:
        typer.secho(
            "--interval must be a positive number of seconds.",
            err=True,
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=2)
    if last <= 0 and not show_all:
        typer.secho(
            "--last must be a positive integer (or use --all to dump everything).",
            err=True,
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=2)

    # ``--all`` wins over ``--last``: ``last_n=None`` reads the whole file.
    effective_last: int | None = None if show_all else last

    try:
        cluster, source = job_target(job_id, cluster)
        with resolve_transport(
            cluster=cluster, source_override=source, quiet=quiet
        ) as rt:
            if follow:
                _run_tail_follow(
                    rt.job_ops,
                    job_id=job_id,
                    job_name=job_name,
                    last=effective_last,
                    interval=interval,
                    stop_when_done=rt.transport_type == "local",
                )
            else:
                _write(
                    rt.job_ops.tail_log_incremental(
                        job_id, 0, 0, last_n=effective_last, job_name=job_name
                    )
                )

    except LogNotFoundError as exc:
        typer.secho(
            f"No log found for job {job_id} (tried: {'; '.join(exc.tried)})",
            err=True,
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=1) from None
    except LogUnreadableError as exc:
        typer.secho(str(exc), err=True, fg=typer.colors.RED)
        raise typer.Exit(code=1) from None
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
            f"Error retrieving logs for job {job_id}: {e}",
            err=True,
            fg=typer.colors.RED,
        )
        raise typer.Exit(code=1) from e
