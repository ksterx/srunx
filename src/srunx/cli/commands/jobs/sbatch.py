"""``srunx sbatch`` — submit a SLURM job (script or --wrap)."""

import os
import shlex
from pathlib import Path
from typing import Annotated, Any, NoReturn

import typer
from rich.console import Console
from rich.markup import escape

import srunx.slurm.local as _slurm_local  # noqa: E402,I001 — kept so ``patch("srunx.slurm.local.Slurm")`` intercepts all call sites
from srunx.callbacks import Callback
from srunx.cli._helpers.click_compat import is_commandline
from srunx.cli._helpers.sbatch_helpers import _print_event, _print_in_place_sync_preview
from srunx.cli._helpers.snapshot_submit import print_snapshot_dry_run
from srunx.cli._helpers.transport import resolve_cluster_name, resolve_transport
from srunx.cli._helpers.transport_options import ClusterOpt, QuietOpt
from srunx.common.config import (
    ConfigError,
    activate_config,
    apply_unset,
    load_settings,
    use_project,
)
from srunx.common.logging import get_logger
from srunx.domain import Job, ShellJob
from srunx.observability.notifications.legacy_slack import SlackCallback
from srunx.runtime.sbatch.errors import SbatchError, SbatchUsageError
from srunx.runtime.sbatch.options import SBATCH_ARG_OPT, SCRIPT_ARG_OPT
from srunx.runtime.sbatch.plan import parse_env_vars, plan_sbatch
from srunx.runtime.sbatch.request import SbatchPlan, SbatchRequest
from srunx.runtime.sbatch.submit import submit_sbatch
from srunx.sync.approval import SyncNotApprovedError

logger = get_logger(__name__)


def sbatch(
    ctx: typer.Context,
    script: Annotated[
        Path | None,
        typer.Argument(
            help=(
                "Sbatch script file. Mutually exclusive with --wrap. "
                "Matches the SLURM ``sbatch <script>`` convention."
            ),
        ),
    ] = None,
    wrap: Annotated[
        str | None,
        typer.Option(
            "--wrap",
            help=(
                "Run the supplied command line in the SLURM job. "
                "Equivalent to SLURM's ``sbatch --wrap=...``; mutually "
                "exclusive with the positional script argument."
            ),
        ),
    ] = None,
    cluster: ClusterOpt = None,
    project: Annotated[
        Path | None,
        typer.Option(
            "--project",
            help="Project root (directory holding .srunx/config.toml). "
            "Default: discovered from the current directory.",
        ),
    ] = None,
    unset: Annotated[
        list[str] | None,
        typer.Option(
            "--unset",
            help="Drop an inherited config default (e.g. --unset partition). "
            "Repeatable.",
        ),
    ] = None,
    yes: Annotated[
        bool,
        typer.Option("--yes", "-y", help="Approve a first sync to a new remote path"),
    ] = False,
    quiet: QuietOpt = False,
    name: Annotated[
        str,
        typer.Option("-J", "--job-name", help="Job name (sbatch -J)"),
    ] = "job",
    log_dir: Annotated[
        str | None, typer.Option("--log-dir", help="Log directory")
    ] = None,
    work_dir: Annotated[
        str | None,
        typer.Option("-D", "--chdir", help="Working directory for the job"),
    ] = None,
    # Resource options
    nodes: Annotated[
        int | None, typer.Option("-N", "--nodes", help="Number of nodes")
    ] = None,
    gpus_per_node: Annotated[
        int | None, typer.Option("--gpus-per-node", help="Number of GPUs per node")
    ] = None,
    gres: Annotated[
        str | None,
        typer.Option(
            "--gres",
            help="Generic SLURM resource (sbatch --gres), passed through verbatim.",
        ),
    ] = None,
    ntasks_per_node: Annotated[
        int | None,
        typer.Option("--ntasks-per-node", help="Number of tasks per node"),
    ] = None,
    cpus_per_task: Annotated[
        int | None,
        typer.Option("-c", "--cpus-per-task", help="Number of CPUs per task"),
    ] = None,
    memory: Annotated[
        str | None,
        typer.Option("--mem", help="Memory per node (e.g., '32GB', '1TB')"),
    ] = None,
    time: Annotated[
        str | None,
        typer.Option(
            "-t",
            "--time",
            help="Time limit (e.g., '1:00:00', '30:00', '1-12:00:00')",
        ),
    ] = None,
    nodelist: Annotated[
        str | None,
        typer.Option(
            "-w",
            "--nodelist",
            help="Specific nodes to use (e.g., 'node001,node002')",
        ),
    ] = None,
    partition: Annotated[
        str | None,
        typer.Option(
            "-p", "--partition", help="SLURM partition to use (e.g., 'gpu', 'cpu')"
        ),
    ] = None,
    # Environment options
    conda: Annotated[
        str | None, typer.Option("--conda", help="Conda environment name")
    ] = None,
    venv: Annotated[
        str | None, typer.Option("--venv", help="Virtual environment path")
    ] = None,
    container: Annotated[
        str | None, typer.Option("--container", help="Container image or config")
    ] = None,
    container_runtime: Annotated[
        str | None,
        typer.Option(
            "--container-runtime",
            help="Container runtime: pyxis, apptainer, or singularity",
        ),
    ] = None,
    no_container: Annotated[
        bool,
        typer.Option(
            "--no-container",
            help="Suppress config-default container injection",
        ),
    ] = False,
    env: Annotated[
        list[str] | None,
        typer.Option("--env", help="Environment variables (KEY=VALUE)"),
    ] = None,
    # Job options
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Show what would be submitted without running"),
    ] = False,
    wait: Annotated[
        bool, typer.Option("--wait", help="Wait for job completion")
    ] = False,
    slack: Annotated[
        bool, typer.Option("--slack", help="Send notifications to Slack")
    ] = False,
    endpoint: Annotated[
        str | None,
        typer.Option(
            "--endpoint",
            help=(
                "Name of a configured notification endpoint (see "
                "`/api/endpoints` / Settings UI). Takes precedence over "
                "--slack when both are set."
            ),
        ),
    ] = None,
    preset: Annotated[
        str | None,
        typer.Option(
            "--preset",
            help=(
                "Subscription preset for --endpoint: terminal (default), "
                "running_and_terminal, all, or digest."
            ),
        ),
    ] = None,
    template: Annotated[
        str | None, typer.Option("--template", help="Custom SLURM script template")
    ] = None,
    sync: Annotated[
        bool | None,
        typer.Option(
            "--sync/--no-sync",
            help=(
                "Rsync the script's enclosing mount before sbatch. Default "
                "comes from ``config.sync.auto`` (true unless explicitly "
                "disabled). ``--no-sync`` submits against the remote's "
                "current state — useful when you manage sync yourself."
            ),
        ),
    ] = None,
    force_sync: Annotated[
        bool,
        typer.Option(
            "--force-sync",
            help=(
                "Bypass the per-machine ownership check and sync this "
                "mount even if another workstation last touched it. Use "
                "after confirming the other machine isn't mid-edit. "
                "Disable the check globally via ``[sync] owner_check = "
                "false`` if your setup is solo-machine."
            ),
        ),
    ] = False,
    snapshot: Annotated[
        bool,
        typer.Option(
            "--snapshot",
            help=(
                "Submit from a read-only per-commit snapshot of the current git "
                "repo on the cluster (SSH clusters only; HEAD unless "
                "--snapshot-rev). The job's default cwd is the snapshot; "
                "SRUNX_CODE_DIR / SRUNX_SNAPSHOT_SHA are set. No auto-sync."
            ),
        ),
    ] = False,
    snapshot_rev: Annotated[
        str | None,
        typer.Option(
            "--snapshot-rev",
            metavar="REV",
            help="Snapshot this git revision instead of HEAD (implies --snapshot).",
        ),
    ] = None,
    verbose: Annotated[
        bool, typer.Option("--verbose", "-v", help="Show verbose output")
    ] = False,
    sbatch_arg: Annotated[
        list[str] | None,
        typer.Option(
            SBATCH_ARG_OPT,
            help=(
                "Pass one raw sbatch option token through verbatim "
                "(repeatable). Escape hatch for sbatch options srunx does "
                "not model directly; most native SLURM spellings "
                "(--array, --qos, -d ...) are recognized and routed here "
                "automatically without needing this flag."
            ),
        ),
    ] = None,
    script_arg: Annotated[
        list[str] | None,
        typer.Option(
            SCRIPT_ARG_OPT,
            hidden=True,
            help="Argument for the script (tokens after the script path).",
        ),
    ] = None,
) -> None:
    """Submit a SLURM job (matches the SLURM ``sbatch`` invocation shape).

    Two input modes:

    * ``srunx sbatch [OPTIONS] script.sh [ARGS...]`` — submit a sbatch
      script; like real ``sbatch``, every token after the script path is
      passed to the script, so srunx options must come before it
    * ``srunx sbatch --wrap "cmd ..."`` — wrap a command line into a job

    The two are mutually exclusive, mirroring SLURM's own ``sbatch``
    behaviour. srunx-specific extensions (``--cluster`` / ``--conda`` /
    ``--container`` / ``--template`` etc.) layer on top of the standard
    SLURM flags and are surfaced in this command's --help.
    """
    # Positional script vs --wrap are mutually exclusive (matches
    # ``sbatch <script>`` vs ``sbatch --wrap=...`` semantics).
    if script is not None and wrap is not None:
        raise typer.BadParameter(
            "Positional script and --wrap are mutually exclusive.",
            param_hint="<script> / --wrap",
        )
    if script_arg and script is None:
        raise typer.BadParameter(
            "Script arguments require a script; --wrap takes no arguments.",
            param_hint="<script> / --wrap",
        )
    if script is None and wrap is None:
        raise typer.BadParameter(
            "Missing job source. Provide a script path or use --wrap <command>.",
            param_hint="<script> / --wrap",
        )

    try:
        with use_project(project):
            _sbatch_in_project(**locals())
    except ConfigError as exc:
        raise typer.BadParameter(str(exc), param_hint="--cluster / config") from exc
    except SbatchError as exc:
        _exit_with(exc)
    except SyncNotApprovedError as exc:
        # Same exit as the other "we refused to sync" reasons.
        raise typer.BadParameter(str(exc)) from exc


def _exit_with(exc: SbatchError) -> NoReturn:
    """Report a service error the way the CLI always has.

    Usage errors and the in-place sync / sbatch failures (exit 2) are Typer
    parameter errors; other submit failures print ``Error: ...`` and exit 1.
    """
    if isinstance(exc, SbatchUsageError) or exc.exit_code == 2:
        raise typer.BadParameter(str(exc), param_hint=exc.param_hint) from exc
    typer.echo(f"Error: {exc}", err=True)
    raise typer.Exit(code=exc.exit_code) from exc


def _sbatch_in_project(
    *,
    ctx: typer.Context,
    script: Path | None,
    wrap: str | None,
    cluster: str | None,
    project: Path | None,
    unset: list[str] | None,
    yes: bool,
    quiet: bool,
    name: str,
    log_dir: str | None,
    work_dir: str | None,
    nodes: int | None,
    gpus_per_node: int | None,
    gres: str | None,
    ntasks_per_node: int | None,
    cpus_per_task: int | None,
    memory: str | None,
    time: str | None,
    nodelist: str | None,
    partition: str | None,
    conda: str | None,
    venv: str | None,
    container: str | None,
    container_runtime: str | None,
    no_container: bool,
    env: list[str] | None,
    dry_run: bool,
    wait: bool,
    slack: bool,
    endpoint: str | None,
    preset: str | None,
    template: str | None,
    sync: bool | None,
    force_sync: bool,
    snapshot: bool,
    snapshot_rev: str | None,
    verbose: bool,
    sbatch_arg: list[str] | None,
    script_arg: list[str] | None,
) -> None:
    # Cluster + effective defaults for this (project, cluster) context.
    settings = load_settings(reload=True)
    cluster_name, _transport = resolve_cluster_name(cluster=cluster)
    _, cluster_origin = settings.cluster_source(cluster)
    config = apply_unset(settings.effective(cluster_name), unset or [])

    with activate_config(config):
        _sbatch_with_config(
            ctx=ctx,
            config=config,
            cluster_name=cluster_name,
            cluster_origin=cluster_origin,
            explicit_cluster=cluster,
            script=script,
            wrap=wrap,
            yes=yes,
            quiet=quiet,
            name=name,
            log_dir=log_dir,
            work_dir=work_dir,
            nodes=nodes,
            gpus_per_node=gpus_per_node,
            gres=gres,
            ntasks_per_node=ntasks_per_node,
            cpus_per_task=cpus_per_task,
            memory=memory,
            time=time,
            nodelist=nodelist,
            partition=partition,
            conda=conda,
            venv=venv,
            container=container,
            container_runtime=container_runtime,
            no_container=no_container,
            env=env,
            dry_run=dry_run,
            wait=wait,
            slack=slack,
            endpoint=endpoint,
            preset=preset,
            template=template,
            sync=sync,
            force_sync=force_sync,
            snapshot=snapshot,
            snapshot_rev=snapshot_rev,
            verbose=verbose,
            sbatch_arg=sbatch_arg,
            script_arg=script_arg,
        )


def _sbatch_with_config(
    *,
    ctx: typer.Context,
    config: Any,
    cluster_name: str,
    cluster_origin: str,
    explicit_cluster: str | None,
    script: Path | None,
    wrap: str | None,
    yes: bool,
    quiet: bool,
    name: str,
    log_dir: str | None,
    work_dir: str | None,
    nodes: int | None,
    gpus_per_node: int | None,
    gres: str | None,
    ntasks_per_node: int | None,
    cpus_per_task: int | None,
    memory: str | None,
    time: str | None,
    nodelist: str | None,
    partition: str | None,
    conda: str | None,
    venv: str | None,
    container: str | None,
    container_runtime: str | None,
    no_container: bool,
    env: list[str] | None,
    dry_run: bool,
    wait: bool,
    slack: bool,
    endpoint: str | None,
    preset: str | None,
    template: str | None,
    sync: bool | None,
    force_sync: bool,
    snapshot: bool,
    snapshot_rev: str | None,
    verbose: bool,
    sbatch_arg: list[str] | None,
    script_arg: list[str] | None,
) -> None:
    def typed(param: str) -> bool:
        return is_commandline(ctx.get_parameter_source(param))

    def provided(param: str, value: Any) -> Any:
        """The value only when the user typed it; defaults are never forwarded."""
        return value if value is not None and typed(param) else None

    # Parse environment variables. A malformed ``--env`` is reported after the
    # request's own validation (which always came first), so keep the error
    # and raise it once planning has accepted the rest of the request.
    env_error: ValueError | None = None
    env_vars: dict[str, str] | None = None
    try:
        env_vars = parse_env_vars(env)
    except ValueError as exc:
        env_error = exc

    request = SbatchRequest(
        script=script,
        wrap=wrap,
        script_args=tuple(script_arg or ()),
        # ``-J`` defaults to "job"; only an explicit value may override a
        # script's own ``#SBATCH --job-name``.
        name=name if typed("name") else None,
        nodes=provided("nodes", nodes),
        gpus_per_node=provided("gpus_per_node", gpus_per_node),
        gres=gres,
        ntasks_per_node=provided("ntasks_per_node", ntasks_per_node),
        cpus_per_task=provided("cpus_per_task", cpus_per_task),
        memory_per_node=provided("memory", memory),
        time_limit=provided("time", time),
        nodelist=provided("nodelist", nodelist),
        partition=provided("partition", partition),
        log_dir=provided("log_dir", log_dir),
        work_dir=provided("work_dir", work_dir),
        conda=conda,
        venv=venv,
        container=container,
        container_runtime=container_runtime,
        no_container=no_container,
        env_vars=env_vars,
        template=template,
        sbatch_args=tuple(sbatch_arg or ()),
        sync=sync,
        force_sync=force_sync,
        snapshot=snapshot,
        snapshot_rev=snapshot_rev,
    )
    plan = plan_sbatch(
        request,
        config=config,
        cluster_name=cluster_name,
        cluster_origin=cluster_origin,
        cwd=Path.cwd(),
    )
    if env_error is not None:
        raise env_error
    job = plan.job
    for w in plan.warnings:
        logger.warning(w)

    # Resolve the endpoint for the new watch+subscription pipeline.
    #
    # IMPORTANT: the CLI honours ``--endpoint`` ONLY. We deliberately
    # do NOT consult ``config.notifications.default_endpoint_name`` —
    # that field is a Web UI submit-dialog pre-selection and adopting
    # it here would silently opt users into CLI notifications. (R10)
    effective_endpoint: str | None = endpoint
    effective_preset: str = preset or config.notifications.default_preset

    callbacks: list[Callback]
    if slack:
        # Legacy in-process callback path — kept as a fallback even when
        # --endpoint is also set so users who ask for notifications
        # always get *some* notification pipe. Without this fallback,
        # an attach failure (endpoint missing/disabled/DB error) would
        # silently drop every notification for a run the user explicitly
        # opted into. (R11)
        logger.warning(
            "`--slack` is deprecated; configure an endpoint via "
            "Settings → Notifications and pass `--endpoint <name>`."
        )
        webhook_url = os.getenv("SLACK_WEBHOOK_URL")
        if not webhook_url:
            raise ValueError("SLACK_WEBHOOK_URL is not set")
        callbacks = [SlackCallback(webhook_url=webhook_url)]
    else:
        callbacks = []

    if dry_run:
        _print_dry_run(plan, config=config)
        return

    # The explicit flag (not the resolved name) so the banner reports
    # where the selection came from.
    with resolve_transport(
        cluster=explicit_cluster,
        quiet=quiet,
        callbacks=callbacks,
        submission_source="cli",
    ) as rt:
        client: Any | None
        result = submit_sbatch(
            plan,
            rt,
            callbacks=callbacks,
            assume_yes=yes,
            verbose=verbose,
            on_event=_print_event,
        )
        submitted_job = result.job
        client = (
            _slurm_local.Slurm(callbacks=callbacks)
            if rt.transport_type == "local"
            else None
        )

        # Attach a durable notification watch if the user asked for one.
        if effective_endpoint and submitted_job.job_id is not None:
            from srunx.cli._helpers.notification_setup import attach_notification_watch

            attach_notification_watch(
                job_id=submitted_job.job_id,
                endpoint_name=effective_endpoint,
                preset=effective_preset,
                scheduler_key=rt.scheduler_key,
            )

        console = Console()
        console.print(
            f"✅ Job submitted successfully: [bold green]{submitted_job.job_id}[/bold green]"
        )
        console.print(f"   Job name: {submitted_job.name}")
        if isinstance(submitted_job, Job) and submitted_job.command:
            command_str = (
                submitted_job.command
                if isinstance(submitted_job.command, str)
                else " ".join(submitted_job.command)
            )
            console.print(f"   Command: {command_str}")
        elif isinstance(submitted_job, ShellJob):
            console.print(f"   Script: {submitted_job.script_path}")

        if wait:
            if client is None:
                # JobOperations does not define a blocking
                # monitor method, so --wait on SSH transports is a
                # no-op until the Protocol grows one (tracked by the
                # SSH monitor wiring follow-up).
                console.print(
                    "⚠️  --wait is not yet supported for SSH transports; "
                    "submitted job continues to run."
                )
            else:
                try:
                    final_job = client.monitor(submitted_job)
                    if final_job.status.name == "COMPLETED":
                        console.print("✅ Job completed successfully")
                    else:
                        console.print(
                            f"❌ Job failed with status: {final_job.status.name}"
                        )
                        raise typer.Exit(code=1)
                except KeyboardInterrupt:
                    console.print("\n⚠️  Monitoring interrupted by user")
                    console.print(
                        f"Job {submitted_job.job_id} is still running in the background"
                    )


def _print_dry_run(plan: SbatchPlan, *, config: Any) -> None:
    """Render a plan the way ``--dry-run`` always has."""
    job = plan.job
    merge = plan.merge
    console = Console()
    console.print("🔍 Dry run mode - would submit job:")
    console.print(
        f"  Cluster: [cyan]{plan.cluster_name}[/cyan]"
        + (
            f"  [dim]({escape(plan.cluster_origin)})[/dim]"
            if plan.cluster_origin
            else ""
        )
    )
    if config.project_root:
        console.print(f"  Project: {config.project_root}")
    if plan.code_dir:
        console.print(f"  SRUNX_CODE_DIR: {plan.code_dir}")
    console.print(f"  Name: {job.name}")
    if isinstance(job, Job):
        command_str = (
            job.command if isinstance(job.command, str) else " ".join(job.command or [])
        )
        console.print(f"  Command: {command_str}")
        for resolved in plan.resolved:
            console.print(
                f"  {resolved.key}: {resolved.value}"
                + (
                    f"  [dim]({escape(resolved.source)})[/dim]"
                    if resolved.source
                    else ""
                )
            )
    elif isinstance(job, ShellJob):
        console.print(f"  Script: {job.script_path}")
        if job.script_args:
            console.print(f"  Script arguments: {escape(shlex.join(job.script_args))}")
        for option, value in plan.directives.items():
            console.print(f"  {option}={value}  [dim](#SBATCH)[/dim]")
        for option, (value, source) in merge.forwarded.items():
            shown = f"{option}={value}" if value else option
            console.print(f"  {shown}  [dim]({escape(source)})[/dim]")
    if isinstance(job, Job):
        for token in merge.sbatch_args:
            option = token.split("=", 1)[0]
            value, source = merge.forwarded[option]
            shown = f"{option}={value}" if value else option
            console.print(f"  {shown}  [dim]({escape(source)})[/dim]")
    for w in merge.warnings:
        console.print(f"  [yellow]warning: {escape(w)}[/yellow]")
    if plan.extra_sbatch_args:
        console.print(f"  sbatch arguments: {' '.join(plan.extra_sbatch_args)}")
    # #137 part 2: when the dry run targets an SSH in-place candidate
    # (positional script under a mount), also show rsync's preview of what
    # *would* transfer.
    if plan.snapshot_plan is not None:
        print_snapshot_dry_run(
            console,
            plan.snapshot_plan,
            profile_name=plan.snapshot_profile_name,
            extra_sbatch_args=plan.extra_sbatch_args,
        )
    else:
        _print_in_place_sync_preview(
            console=console,
            script=plan.script_path,
            cluster=plan.cluster_name,
            sync_flag=plan.sync,
            config=config,
        )
