"""MCP tools: effective srunx configuration + cluster listing."""

from __future__ import annotations

from typing import Any

from srunx.mcp.app import blocking_tool
from srunx.mcp.helpers import error_from_exception, ok


@blocking_tool()
def get_config(
    cluster: str | None = None, project: str | None = None
) -> dict[str, Any]:
    """Get the effective job defaults for a cluster (and optionally a project).

    Every value is reported with the config file it came from (``built-in``
    when no file sets it). Configured ``env_vars`` are reported by name only
    (``env_var_names``), as ``show_cluster`` does: they may hold API keys, so
    their values never leave the machine through MCP (``srunx config show``
    prints them for the user).

    Args:
        cluster: Cluster whose cluster-specific defaults apply. Omit to see
            only the global defaults.
        project: Project root (directory holding ``.srunx/config.toml``).
    """
    try:
        from srunx.common.config import load_settings, project_scope

        with project_scope(project):
            settings = load_settings(project_root=None, reload=True)
            if cluster is not None:
                settings.cluster(cluster)
            config = settings.effective(cluster)
        return ok(
            cluster=cluster,
            project=str(settings.project_root) if settings.project_root else None,
            resources=config.resources.model_dump(),
            environment={
                "conda": config.environment.conda,
                "venv": config.environment.venv,
                "env_var_names": sorted(config.environment.env_vars),
            },
            log_dir=config.log_dir,
            work_dir=config.work_dir,
            sources=config.sources,
        )
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def list_clusters(project: str | None = None) -> dict[str, Any]:
    """List configured clusters (job targets).

    With ``project``, each SSH cluster also lists that project's mounts on it
    (the names ``sync_files`` / ``inspect_mount`` / ``run_workflow`` accept).
    """
    try:
        from srunx.common.config import load_settings, project_scope

        with project_scope(project):
            settings = load_settings(reload=True)
            result = []
            for name, cfg in sorted(settings.clusters.items()):
                entry: dict[str, Any] = {
                    "name": name,
                    "transport": cfg.transport,
                    "host": cfg.host or cfg.hostname,
                    "description": cfg.description,
                }
                if project and cfg.transport == "ssh":
                    entry["mounts"] = [
                        {"name": m.name, "local": m.local, "remote": m.remote}
                        for m in settings.mounts(name)
                    ]
                result.append(entry)
        return ok(clusters=result, count=len(result))
    except Exception as e:
        return error_from_exception(e)


def _require_cluster(cluster: str | None) -> str:
    name = cluster.strip() if cluster else ""
    if not name:
        raise ValueError("a cluster name is required (cluster='<name>')")
    return name


def _container_view(container: Any) -> dict[str, Any] | None:
    """Container defaults with env values replaced by their names."""
    if container is None:
        return None
    data = container.model_dump()
    data["env_var_names"] = sorted(data.pop("env", {}) or {})
    return data  # type: ignore[no-any-return]


@blocking_tool()
def show_cluster(
    cluster: str | None = None, project: str | None = None
) -> dict[str, Any]:
    """Show one cluster's connection settings, defaults and the project's mounts.

    Read-only and secret-free: configured ``env_vars`` are reported by name
    only (``env_var_names``), ``key_file`` is a path (never the key), and no
    secrets file or webhook URL is ever read. Contacts no cluster.
    ``connect_timeout`` / ``command_timeout`` are the SSH timeouts in effect,
    in seconds (``None`` for a local cluster).

    Args:
        cluster: Cluster name (required; see ``list_clusters``).
        project: Project root (directory holding ``.srunx/config.toml``)
            whose mounts on this cluster are listed.
    """
    try:
        from srunx.common.config import (
            DEFAULT_COMMAND_TIMEOUT,
            DEFAULT_CONNECT_TIMEOUT,
            load_settings,
            project_scope,
        )

        name = _require_cluster(cluster)
        with project_scope(project):
            settings = load_settings(reload=True)
            cfg = settings.cluster(name)
            effective = settings.effective(name)
            remote_dir = None
            mounts: list[dict[str, Any]] = []
            if settings.project is not None and cfg.transport == "ssh":
                remote_dir = settings.project_cluster(name).remote_dir
                # fetch_remote=False: never open SSH just to describe a cluster.
                mounts = [
                    {
                        "name": m.name,
                        "local": m.local,
                        "remote": m.remote,
                        "sync": m.sync,
                        "exclude": list(m.exclude),
                    }
                    for m in settings.mounts(name, fetch_remote=False)
                ]
        env = effective.environment
        ssh = cfg.transport == "ssh"
        return ok(
            name=name,
            transport=cfg.transport,
            host=cfg.host,
            hostname=cfg.hostname,
            username=cfg.username,
            port=cfg.port if cfg.transport == "ssh" else None,
            proxy_jump=cfg.proxy_jump,
            key_file=cfg.key_filename,
            description=cfg.description,
            snapshot_root=cfg.snapshot_root,
            # Effective seconds (configured, else default); SSH clusters only.
            connect_timeout=(cfg.connect_timeout or DEFAULT_CONNECT_TIMEOUT)
            if ssh
            else None,
            command_timeout=(cfg.command_timeout or DEFAULT_COMMAND_TIMEOUT)
            if ssh
            else None,
            remote_dir=remote_dir,
            mounts=mounts,
            defaults={
                "resources": effective.resources.model_dump(),
                "environment": {
                    "conda": env.conda,
                    "venv": env.venv,
                    "container": _container_view(env.container),
                    "env_var_names": sorted(env.env_vars),
                },
                "log_dir": effective.log_dir,
                "work_dir": effective.work_dir,
                "sbatch": dict(effective.sbatch),
            },
        )
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def test_cluster(cluster: str | None = None) -> dict[str, Any]:
    """Check that a cluster is reachable.

    For an SSH cluster this connects and probes the remote ``$HOME`` / XDG
    directories (the result is cached in the srunx state directory, exactly as
    ``srunx cluster test`` does); for a local cluster it checks that ``sbatch``
    is on ``PATH``. Writes no configuration. An unreachable cluster is a normal
    result (``reachable: false`` with ``detail``), not a tool error.

    Args:
        cluster: Cluster name (required; see ``list_clusters``).
    """
    try:
        import shutil

        from srunx.common.config import load_settings, project_scope
        from srunx.common.remote_env import fetch_remote_env

        name = _require_cluster(cluster)
        with project_scope(None):
            cfg = load_settings(reload=True).cluster(name)
        if cfg.transport == "local":
            found = shutil.which("sbatch")
            return ok(
                reachable=found is not None,
                remote_home=None,
                detail=f"sbatch found at {found}" if found else "sbatch is not on PATH",
            )
        try:
            env = fetch_remote_env(name)
        except Exception as exc:  # noqa: BLE001 - an unreachable host is a result
            return ok(reachable=False, remote_home=None, detail=str(exc))
        if env is None:
            return ok(
                reachable=False,
                remote_home=None,
                detail="connection or environment probe failed",
            )
        return ok(
            reachable=True,
            remote_home=env.home,
            detail=(
                f"connected; data directory {env.data_home}, "
                f"config directory {env.config_home}"
            ),
        )
    except Exception as e:
        return error_from_exception(e)


@blocking_tool()
def config_paths(project: str | None = None) -> dict[str, Any]:
    """List the config files srunx reads (lowest precedence first) and the state dir.

    Args:
        project: Project root whose ``.srunx/config.toml`` is included. The
            server's working directory is never used to find a project.
    """
    try:
        from srunx.common import paths
        from srunx.common.config import load_settings, project_scope

        with project_scope(project):
            root = load_settings(reload=True).project_root
        files: list[dict[str, Any]] = [
            {
                "path": str(paths.system_config_path()),
                "kind": "system",
                "exists": paths.system_config_path().exists(),
            },
            {
                "path": str(paths.user_config_path()),
                "kind": "user",
                "exists": paths.user_config_path().exists(),
            },
        ]
        if root is not None:
            project_file = paths.project_config_path(root)
            files.append(
                {
                    "path": str(project_file),
                    "kind": "project",
                    "exists": project_file.exists(),
                }
            )
        return ok(files=files, state_dir=str(paths.state_dir()))
    except Exception as e:
        return error_from_exception(e)
