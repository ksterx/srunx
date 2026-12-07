"""Plan an ``sbatch`` submission: resolve every value and its source.

``plan_sbatch`` is the single implementation of what ``srunx sbatch`` decides
before it touches a scheduler: validate the request, resolve the job name,
build the job models, merge configured defaults with the script's ``#SBATCH``
directives, and order the final ``sbatch`` tokens (passthrough last).

It is not offline: ``code_dir_for`` / ``translate_local_paths`` and the mount
lookup read the SSH profile, which can open SSH once to resolve and cache the
remote environment, exactly as the CLI always did. It never syncs, records an
approval, creates a snapshot, takes a lock, or submits (REQ-A6); a dry run
stops after :func:`plan_sbatch` and :func:`render_plan_script`.
"""

from __future__ import annotations

import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Literal

from srunx.common.config import (
    Settings,
    SrunxConfig,
    activate_config,
    apply_unset,
    load_settings,
)
from srunx.common.logging import get_logger
from srunx.common.sbatch_options import config_option_token
from srunx.domain import (
    ContainerResource,
    Job,
    JobEnvironment,
    JobResource,
    ShellJob,
)
from srunx.runtime.sbatch.errors import SbatchSubmissionError, SbatchUsageError
from srunx.runtime.sbatch.options import OWN_OPTION_SPECS, validate_passthrough_args
from srunx.runtime.sbatch.request import (
    MountRef,
    ResolvedValue,
    SbatchPlan,
    SbatchRequest,
    redact_container_env,
)
from srunx.runtime.sbatch.resolve import (
    CODE_DIR_ENV,
    code_dir_for,
    has_clusters_option,
    merge_script_defaults,
    option_names,
    parse_directives,
    resolve_job_name,
    script_options,
    script_sbatch_tokens,
    translate_local_paths,
)
from srunx.runtime.sbatch.snapshot import (
    build_snapshot_plan,
    reject_clusters_in_script,
    require_ssh_transport,
    validate_snapshot_options,
)
from srunx.runtime.submission_plan import (
    GitIgnoredScriptError,
    SubmissionMode,
    SubmissionPlan,
    plan_sbatch_submission,
)
from srunx.sync.gitignore import GitIgnoreError

logger = get_logger(__name__)

SOURCE_FLAGS_HINT = "<script> / --wrap"

# Request field -> (sbatch flag) for the options forwarded to ``sbatch`` in
# script mode, in the order they appear on the command line.
_SBATCH_FLAG_BY_FIELD: dict[str, str] = {
    "nodes": "--nodes",
    "gpus_per_node": "--gpus-per-node",
    "ntasks_per_node": "--ntasks-per-node",
    "cpus_per_task": "--cpus-per-task",
    "memory_per_node": "--mem",
    "time_limit": "--time",
    "nodelist": "--nodelist",
    "partition": "--partition",
    "work_dir": "--chdir",
}

_RESOURCE_FIELDS = (
    "nodes",
    "gpus_per_node",
    "ntasks_per_node",
    "cpus_per_task",
    "memory_per_node",
    "time_limit",
    "nodelist",
    "partition",
)


def load_sbatch_config(
    cluster_name: str,
    unset: Sequence[str] = (),
    *,
    settings: Settings | None = None,
) -> SrunxConfig:
    """Effective defaults for *cluster_name* in the current project, minus *unset*.

    Pass the *settings* the caller already loaded (it needs them for the
    cluster's origin too) to avoid reading the files twice.
    """
    settings = settings or load_settings(reload=True)
    return apply_unset(settings.effective(cluster_name), list(unset))


def typed_sbatch_args(request: SbatchRequest) -> list[str]:
    """``sbatch`` flags for the options the caller provided, in a fixed order.

    ``--log-dir`` expands into the ``--output`` / ``--error`` pair; ``--gres``
    comes last. Values the caller did not provide (``None``) and empty values
    are skipped, so scripts' own ``#SBATCH`` directives stay authoritative.
    """
    args: list[str] = []
    for field_name, flag in _SBATCH_FLAG_BY_FIELD.items():
        value = getattr(request, field_name)
        if value is None or value == "":
            continue
        args.append(f"{flag}={value}")
    if request.log_dir:
        args.append(f"--output={request.log_dir}/%x_%j.log")
        args.append(f"--error={request.log_dir}/%x_%j.log")
    if request.gres is not None:
        args.append(f"--gres={request.gres}")
    return args


def plan_sbatch(
    request: SbatchRequest,
    *,
    config: SrunxConfig,
    cluster_name: str,
    cluster_origin: str = "",
    cwd: Path,
) -> SbatchPlan:
    """Resolve *request* against *config* for *cluster_name*.

    Raises:
        SbatchUsageError: the request is invalid (conflicting options, rejected
            passthrough tokens, ``--clusters``, snapshot preconditions).
        ConfigError: two configured values decide the same thing.
    """
    with activate_config(config):
        return _plan(
            request,
            config=config,
            cluster_name=cluster_name,
            cluster_origin=cluster_origin,
            cwd=cwd,
        )


def _plan(
    request: SbatchRequest,
    *,
    config: SrunxConfig,
    cluster_name: str,
    cluster_origin: str,
    cwd: Path,
) -> SbatchPlan:
    script, wrap = request.script, request.wrap
    if script is not None and wrap is not None:
        raise SbatchUsageError(
            "Positional script and --wrap are mutually exclusive.",
            param_hint=SOURCE_FLAGS_HINT,
        )
    if request.script_args and script is None:
        raise SbatchUsageError(
            "Script arguments require a script; --wrap takes no arguments.",
            param_hint=SOURCE_FLAGS_HINT,
        )
    if script is None and wrap is None:
        raise SbatchUsageError(
            "Missing job source. Provide a script path or use --wrap <command>.",
            param_hint=SOURCE_FLAGS_HINT,
        )

    # --snapshot / --snapshot-rev: reject conflicting options, then validate
    # the local repo before any remote call.
    snapshot_mode = validate_snapshot_options(
        snapshot=request.snapshot,
        snapshot_rev=request.snapshot_rev,
        script=script,
        wrap=wrap,
        template=request.template,
        sync=request.sync,
        force_sync=request.force_sync,
        sbatch_args=request.sbatch_args,
    )
    snapshot_plan = None
    snapshot_profile_name: str | None = None
    if snapshot_mode:
        snapshot_profile_name = require_ssh_transport(cluster=cluster_name)
        snapshot_plan = build_snapshot_plan(
            script=script, rev=request.snapshot_rev, cwd=cwd
        )
        reject_clusters_in_script(snapshot_plan.script_text)

    # Format + reject list, once, before any I/O.
    passthrough = validate_passthrough_args(request.sbatch_args, OWN_OPTION_SPECS)
    # Slurm's --clusters/-M would send the job somewhere other than the
    # cluster srunx records it under.
    if has_clusters_option(passthrough):
        raise SbatchUsageError(
            "--clusters/-M is not supported: choose the target with --cluster.",
            param_hint="--clusters",
        )

    script_text: str | None = None
    directives: dict[str, str] = {}
    if script is not None:
        if snapshot_plan is not None:
            script_text = snapshot_plan.script_text
        else:
            try:
                script_text = script.read_text(encoding="utf-8", errors="replace")
            except OSError:
                script_text = None
        directives = parse_directives(script_text or "")
        raw_tokens = [
            t for line in script_sbatch_tokens(script_text or "") for t in line
        ]
        if "--clusters" in directives or has_clusters_option(raw_tokens):
            raise SbatchUsageError(
                "The script's #SBATCH --clusters/-M is not supported: choose "
                "the target with --cluster.",
                param_hint="--clusters",
            )

    env_vars = dict(request.env_vars or {})

    # Only values the caller provided go into the models; everything else is
    # filled from the activated config by the domain models.
    resource_data = {
        k: v for k in _RESOURCE_FIELDS if (v := getattr(request, k)) is not None
    }
    # ``--gres`` decides GPUs itself: drop an inherited GPU default rather
    # than requesting both (the GRES string is passed through untouched).
    if request.gres is not None and "gpus_per_node" not in resource_data:
        resource_data["gpus_per_node"] = 0
    resources = JobResource.model_validate(resource_data)

    env_config: dict[str, Any] = {}
    # $SRUNX_CODE_DIR: the project's code location on the target, so a script
    # can use the same paths from a mount or a snapshot (snapshot submission
    # overrides it with the snapshot path). srunx's value wins over --env.
    code_dir = None if snapshot_plan is not None else code_dir_for(cluster_name, script)
    if env_vars or code_dir:
        env_config["env_vars"] = {
            **config.environment.env_vars,
            **env_vars,
            **({CODE_DIR_ENV: code_dir} if code_dir else {}),
        }
    if request.conda is not None:
        env_config["conda"] = request.conda
    if request.venv is not None:
        env_config["venv"] = request.venv
    _apply_container(env_config, request, config)
    environment = JobEnvironment.model_validate(env_config)

    # ``inject_job_name``: should ``--job-name`` go on the sbatch command
    # line? Only a positional script that declares its own ``#SBATCH
    # --job-name`` (and no explicit name) suppresses it, so the script's
    # directive wins. ``--wrap`` always injects: it has no user-authored
    # directive to protect, and suppressing would let a stray
    # ``SBATCH_JOB_NAME`` in the environment rename the job out from under
    # the name srunx records.
    inject_job_name = True
    job: Job | ShellJob
    if script is not None:
        # ShellJob's schema is intentionally thin: it records the script
        # path + script_vars. Resource configuration (``resources`` /
        # ``log_dir`` / ``work_dir``) travels with the script itself, so those
        # flags are sbatch tokens in script mode. ``environment`` IS forwarded
        # (env vars travel via the submission environment).
        #
        # The name is resolved the way SLURM will name the job (explicit name
        # > script's #SBATCH --job-name > script basename) so srunx's display
        # and history match the scheduler without a post-submit query.
        effective_name, inject_job_name = resolve_job_name(
            script,
            request.name or "job",
            cli_name_explicit=request.name is not None,
            script_text=(snapshot_plan.script_text if snapshot_plan else None),
        )
        job = ShellJob.model_validate(
            {
                "name": effective_name,
                "script_path": str(script),
                "environment": environment,
                "script_args": list(request.script_args),
            }
        )
    else:
        # ``--wrap`` matches real ``sbatch --wrap``: the string runs under a
        # shell on the compute node, so ``&&`` / ``|`` / ``>`` / ``;`` are
        # evaluated there. The three-token list renders as
        # ``srun bash -c '<cmd>'`` with the payload safely quoted (#138).
        assert wrap is not None
        job_data: dict[str, Any] = {
            "name": request.name if request.name is not None else "job",
            "command": ["bash", "-c", wrap],
            "resources": resources,
            "environment": environment,
        }
        if request.log_dir is not None:
            job_data["log_dir"] = request.log_dir
        if request.work_dir is not None:
            job_data["work_dir"] = request.work_dir
        job = Job.model_validate(job_data)

    # Every sbatch option the caller provided, in any spelling (own flags such
    # as ``-p``, passthrough such as ``-x`` / ``--excl``): these always win
    # over configured defaults.
    typed_args = typed_sbatch_args(request)
    explicit_options = set(option_names([*typed_args, *passthrough]))

    transport = load_settings().cluster(cluster_name).transport
    profile: Any = None
    if transport == "ssh":
        from srunx.ssh.core.config import ConfigManager

        profile = ConfigManager().get_profile(cluster_name)

    if script is not None:
        merge = merge_script_defaults(
            config,
            directives,
            explicit_options=explicit_options,
            script_opts=script_options(script_text or ""),
        )
        inherited = merge.args
        if profile is not None and profile.mounts:
            inherited = translate_local_paths(inherited, profile.mounts)
        # inherited config values, then configured sbatch options, then what the
        # caller typed, then the passthrough tokens last (passthrough wins ties).
        extra_sbatch_args = (
            inherited + merge.sbatch_args + typed_args + list(passthrough)
        )
        own_directives = script_options(script_text or "")
    else:
        # The rendered template carries the resources; only the configured
        # ``defaults.sbatch`` options (minus what the caller provided or a
        # custom template's own ``#SBATCH`` lines set) join the passthrough.
        template_directives = _template_options(
            request.template,
            job,
            [
                *(config_option_token(k, v) for k, v in config.sbatch.items()),
                *passthrough,
            ],
        )
        merge = merge_script_defaults(
            config,
            {},
            explicit_options=explicit_options,
            # Render as submitted: configured options such as
            # ``cpus-per-gpu`` change what the template itself emits.
            script_opts=template_directives,
        )
        extra_sbatch_args = merge.sbatch_args + list(passthrough)
        if request.gres is not None:
            extra_sbatch_args.insert(0, f"--gres={request.gres}")
        own_directives = template_directives

    # Decided from what will actually be sent (configured defaults, typed
    # options, passthrough) plus the directives of the script or template.
    is_array = "--array" in option_names(extra_sbatch_args) or (
        "--array" in own_directives
    )

    # The submission route and whether a sync precedes it: decided once here.
    submission: SubmissionPlan | None = None
    route: Literal["local", "temp_upload", "in_place", "snapshot"]
    if transport == "local":
        route = "local"
    elif snapshot_plan is not None:
        route = "snapshot"
    else:
        # ``--template`` produced a generated artifact: even a script under a
        # mount would run the wrong bytes "in place".
        try:
            submission = plan_sbatch_submission(
                script_path=script,
                profile=profile,
                cwd=cwd,
                sync_enabled=(
                    config.sync.auto if request.sync is None else request.sync
                ),
                is_rendered_artifact=request.template is not None,
            )
        except GitIgnoredScriptError as exc:
            raise SbatchUsageError(str(exc)) from exc
        except GitIgnoreError as exc:
            # Same exit code as the other in-place sync failures.
            raise SbatchSubmissionError(str(exc), exit_code=2) from exc
        route = (
            "in_place"
            if submission.mode == SubmissionMode.IN_PLACE
            else ("temp_upload")
        )

    in_place_mount: MountRef | None = None
    sync_required = False
    if submission is not None and submission.mount is not None:
        mount = submission.mount
        in_place_mount = MountRef(
            name=mount.name,
            local=mount.local,
            remote=mount.remote,
            sync_enabled=mount.sync,
        )
        sync_required = submission.sync_required and mount.sync

    resolved: list[ResolvedValue] = []
    if isinstance(job, Job):
        for field_name, value in job.resources.model_dump().items():
            if value is None:
                continue
            if getattr(request, field_name, None) is not None:
                source = "command line"
            else:
                source = config.sources.get(f"resources.{field_name}", "")
            resolved.append(ResolvedValue(field_name, str(value), source))

    return SbatchPlan(
        cluster_name=cluster_name,
        cluster_origin=cluster_origin,
        transport=transport,
        mode=(
            "snapshot"
            if snapshot_plan is not None
            else "script"
            if script is not None
            else "wrap"
        ),
        job=job,
        script_path=script,
        template=request.template,
        extra_sbatch_args=tuple(extra_sbatch_args),
        inject_job_name=inject_job_name,
        sync=request.sync,
        force_sync=request.force_sync,
        snapshot_plan=snapshot_plan,
        snapshot_profile_name=snapshot_profile_name,
        code_dir=code_dir,
        directives=directives,
        merge=merge,
        resolved=tuple(resolved),
        warnings=tuple(merge.warnings),
        in_place_mount=in_place_mount,
        is_array=is_array,
        route=route,
        sync_required=sync_required,
        submission=submission,
        project_root=Path(config.project_root) if config.project_root else None,
        cwd=cwd,
        sync_config=config.sync,
        script_text=script_text,
    )


def _apply_container(
    env_config: dict[str, Any], request: SbatchRequest, config: SrunxConfig
) -> None:
    """Resolve the container: ``no_container`` suppresses config defaults."""
    if request.no_container:
        env_config["container"] = None
        return
    if request.container is not None:
        parsed = parse_container_args(request.container)
        if parsed is not None:
            if request.container_runtime is not None:
                # Explicit runtime overrides
                parsed = parsed.model_copy(
                    update={"runtime": request.container_runtime}
                )
            elif parsed.runtime == "pyxis":
                # No explicit runtime in the container string or the runtime
                # option: apply the config default runtime if available
                # (REQ-9 resolution order).
                default_container = config.environment.container
                if (
                    default_container is not None
                    and default_container.runtime != "pyxis"
                ):
                    parsed = parsed.model_copy(
                        update={"runtime": default_container.runtime}
                    )
        env_config["container"] = parsed
    elif request.container_runtime is not None:
        # No explicit container, but a runtime was given: override the runtime
        # on the config-default container if one exists (it must have an
        # image). A runtime without an image is not actionable, so it is a
        # no-op.
        default_container = config.environment.container
        if default_container is not None and default_container.image:
            container_dict = default_container.model_dump()
            container_dict["runtime"] = request.container_runtime
            env_config["container"] = container_dict


def _template_options(
    template: str | None, job: Job | ShellJob, passthrough: list[str]
) -> dict[str, str]:
    """``#SBATCH`` options a user's custom ``--template`` sets itself.

    They count as the script's own directives, so a configured
    ``defaults.sbatch`` option never overrides them from the command line.
    The template is rendered for this job first, so directives inside Jinja
    conditionals or includes are seen exactly as submitted. Built-in
    templates are srunx's own and carry only what srunx renders.
    """
    from srunx.runtime.rendering import render_job_script
    from srunx.runtime.templates import BUILTIN_TEMPLATES, get_template_path

    if template is None or template in BUILTIN_TEMPLATES or not isinstance(job, Job):
        return {}
    try:
        path = Path(template) if Path(template).is_file() else None
        if path is None:
            path = Path(get_template_path(template))
        with tempfile.TemporaryDirectory() as tmp:
            rendered = render_job_script(
                path, job, output_dir=tmp, extra_sbatch_args=passthrough
            )
            text = Path(rendered).read_text(encoding="utf-8", errors="replace")
    except Exception:  # noqa: BLE001 — submission reports template errors itself
        return {}
    return script_options(text)


def render_plan_script(plan: SbatchPlan) -> str | None:
    """The script a dry run shows.

    Wrap / template jobs: the rendered script. Script mode: the script's own
    ``#SBATCH`` lines (``None`` when the script cannot be read). Rendering
    writes into a temporary directory and nothing else.
    """
    from srunx.runtime.rendering import render_job_script
    from srunx.runtime.templates import get_template_path

    job = redact_container_env(plan.job)
    if isinstance(job, Job):
        template = plan.template or "base"
        path = (
            Path(template)
            if Path(template).is_file()
            else Path(get_template_path(template))
        )
        with tempfile.TemporaryDirectory() as tmp:
            rendered = render_job_script(
                path,
                job,
                output_dir=tmp,
                extra_sbatch_args=list(plan.extra_sbatch_args),
            )
            return Path(rendered).read_text(encoding="utf-8", errors="replace")

    if plan.script_text is None:
        return None
    lines = [
        line.strip()
        for line in plan.script_text.splitlines()
        if line.strip().startswith("#SBATCH")
    ]
    return "\n".join(lines)


def parse_env_vars(env_var_list: list[str] | None) -> dict[str, str]:
    """Parse environment variables from list of KEY=VALUE strings."""
    if not env_var_list:
        return {}

    env_vars = {}
    for env_str in env_var_list:
        if "=" not in env_str:
            raise ValueError(f"Invalid environment variable format: {env_str}")
        key, value = env_str.split("=", 1)
        env_vars[key] = value
    return env_vars


def _parse_bool(value: str) -> bool:
    """Parse a boolean string value."""
    return value.lower() in ("true", "1", "yes")


def parse_container_args(container_arg: str | None) -> ContainerResource | None:
    """Parse container argument into ContainerResource.

    Supports simple image path or key=value pairs separated by commas:
      image=<path>, mounts=<m1>;<m2>, bind=<m1>;<m2> (alias for mounts),
      workdir=<path>, runtime=<name>, nv=true, rocm=true, cleanenv=true,
      fakeroot=true, writable_tmpfs=true, overlay=<path>,
      env=KEY1=VAL1;KEY2=VAL2
    """
    if not container_arg:
        return None

    # Simple case: just image path (no commas, no braces, no key=value)
    if not container_arg.startswith("{") and "," not in container_arg:
        # Check if it looks like a bare key=value (e.g. "runtime=apptainer")
        if "=" in container_arg:
            first_key = container_arg.split("=", 1)[0]
            known_keys = {
                "image",
                "mounts",
                "bind",
                "workdir",
                "runtime",
                "nv",
                "rocm",
                "cleanenv",
                "fakeroot",
                "writable_tmpfs",
                "overlay",
                "env",
            }
            if first_key not in known_keys:
                return ContainerResource(image=container_arg)
        else:
            return ContainerResource(image=container_arg)

    # Complex case: parse key=value pairs
    kwargs: dict[str, Any] = {}
    raw = container_arg
    if raw.startswith("{") and raw.endswith("}"):
        raw = raw[1:-1]

    for pair in raw.split(","):
        if "=" not in pair:
            continue
        key, value = pair.strip().split("=", 1)

        match key:
            case "image":
                kwargs["image"] = value
            case "mounts" | "bind":
                kwargs["mounts"] = value.split(";")
            case "workdir":
                kwargs["workdir"] = value
            case "runtime":
                kwargs["runtime"] = value
            case "nv":
                kwargs["nv"] = _parse_bool(value)
            case "rocm":
                kwargs["rocm"] = _parse_bool(value)
            case "cleanenv":
                kwargs["cleanenv"] = _parse_bool(value)
            case "fakeroot":
                kwargs["fakeroot"] = _parse_bool(value)
            case "writable_tmpfs":
                kwargs["writable_tmpfs"] = _parse_bool(value)
            case "overlay":
                kwargs["overlay"] = value
            case "env":
                env_dict: dict[str, str] = {}
                for env_pair in value.split(";"):
                    if "=" in env_pair:
                        ek, ev = env_pair.split("=", 1)
                        env_dict[ek] = ev
                kwargs["env"] = env_dict

    if kwargs:
        return ContainerResource(**kwargs)
    else:
        return ContainerResource(image=container_arg)
