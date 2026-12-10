"""Every MCP failure carries a machine-readable ``error_code``.

Each tool is called in a failing configuration (an unknown cluster, a scheduler
whose binaries are missing, or arguments that point at nothing). Whatever the
failure, ``success is False`` must come with a non-empty ``error_code``.
"""

from __future__ import annotations

import importlib
import inspect
import os
import subprocess
from pathlib import Path
from typing import Any

import anyio
import pytest

from srunx.common.config import clear_settings_cache
from tests.architecture.test_mcp_tool_surface import (
    CLUSTER_TOUCHING_TOOLS,
    EXPECTED_TOOLS,
    NO_CLUSTER_TOOLS,
    OPTIONAL_CLUSTER_TOOLS,
)

_MODULES = (
    "config",
    "history",
    "jobs",
    "notifications",
    "resources",
    "snapshots",
    "sync",
    "templates",
    "workflow_runs",
    "workflows",
)

_REQUIRED: dict[str, dict[str, Any]] = {
    "get_job_status": {"job_id": "1"},
    "cancel_job": {"job_id": "1"},
    "get_job_logs": {"job_id": "1"},
    "wait_for_job": {"job_id": "1", "timeout_seconds": 1, "interval_seconds": 1},
    "attach_notification": {"job_id": "1", "endpoint": "e"},
    "cancel_workflow_run": {"run_id": 99999},
    "run_workflow": {"yaml_path": "nope.yaml"},
    "wait_for_gpus": {"timeout_seconds": 1, "interval_seconds": 1},
    "submit_job": {"command": "echo hi"},
    "prune_snapshots": {"plan_token": "t"},
    "snapshot_create": {"project": "."},
    "sync_files": {"project": ".", "mount": "m"},
    "inspect_mount": {"project": ".", "mount": "m"},
    "create_workflow": {"name": "w", "jobs": [{"command": "x"}], "output_path": ""},
    "validate_workflow": {"yaml_path": "nope.yaml"},
    "get_workflow": {"yaml_path": "nope.yaml"},
    "get_workflow_run": {"run_id": 99999},
    "show_template": {"name": "no-such-template"},
}


def _tool(name: str) -> Any:
    for mod in _MODULES:
        fn = getattr(importlib.import_module(f"srunx.mcp.tools.{mod}"), name, None)
        if fn is not None and callable(fn):
            return fn
    raise LookupError(name)


def _call(tool_name: str, /, **kwargs: Any) -> dict[str, Any]:
    result = _tool(tool_name)(**kwargs)
    if inspect.isawaitable(result):

        async def run() -> Any:
            return await result

        result = anyio.run(run)
    assert isinstance(result, dict)
    return result


@pytest.fixture
def no_scheduler(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cluster ``local`` exists, but no SLURM binary can be found."""
    cfg = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
    cfg.write_text(
        'default_cluster = "local"\n\n[clusters.local]\ntransport = "local"\n'
    )
    empty = tmp_path / "empty-bin"
    empty.mkdir()
    monkeypatch.setenv("PATH", str(empty))

    # tests/conftest.py replaces ``subprocess.run``; make it behave like a host
    # without SLURM: the executable cannot be found.
    def missing(cmd: Any, *_a: Any, **_k: Any) -> Any:
        raise FileNotFoundError(2, "No such file or directory", str(cmd[0]))

    monkeypatch.setattr(subprocess, "run", missing)
    monkeypatch.chdir(tmp_path)
    clear_settings_cache()


def _assert_contract(name: str, out: dict[str, Any]) -> None:
    if out.get("success") is False:
        assert out.get("error_code"), f"{name} failed without error_code: {out}"


@pytest.mark.parametrize("name", sorted(EXPECTED_TOOLS))
def test_failure_with_unknown_cluster_has_error_code(
    name: str, no_scheduler: None
) -> None:
    kwargs = dict(_REQUIRED.get(name, {}))
    if name in CLUSTER_TOUCHING_TOOLS | OPTIONAL_CLUSTER_TOOLS:
        kwargs["cluster"] = "nope"
    _assert_contract(name, _call(name, **kwargs))


@pytest.mark.parametrize("name", sorted(CLUSTER_TOUCHING_TOOLS - {"sync_files"}))
def test_cluster_failure_has_error_code_with_a_missing_scheduler(
    name: str, no_scheduler: None
) -> None:
    kwargs = dict(_REQUIRED.get(name, {}))
    kwargs["cluster"] = "local"
    if name in {"snapshot_create"}:
        kwargs["project"] = "."
    _assert_contract(name, _call(name, **kwargs))


@pytest.mark.parametrize("name", sorted(NO_CLUSTER_TOOLS))
def test_non_cluster_failure_has_error_code(name: str, no_scheduler: None) -> None:
    _assert_contract(name, _call(name, **dict(_REQUIRED.get(name, {}))))


@pytest.mark.parametrize(
    "name",
    [
        "list_jobs",
        "get_job_status",
        "cancel_job",
        "submit_job",
        "get_resources",
        "wait_for_job",
    ],
)
def test_missing_scheduler_binary_is_unavailable(name: str, no_scheduler: None) -> None:
    kwargs = dict(_REQUIRED.get(name, {}))
    kwargs["cluster"] = "local"
    out = _call(name, **kwargs)
    assert out["success"] is False, out
    assert out["error_code"] == "unavailable", out


def test_failing_calls_are_actually_failing(no_scheduler: None) -> None:
    # guard: the parametrised contract tests must exercise real failures
    failures = [
        n
        for n in sorted(EXPECTED_TOOLS)
        if _call(
            n,
            **{
                **_REQUIRED.get(n, {}),
                **(
                    {"cluster": "nope"}
                    if n in CLUSTER_TOUCHING_TOOLS | OPTIONAL_CLUSTER_TOOLS
                    else {}
                ),
            },
        ).get("success")
        is False
    ]
    assert len(failures) >= 25, failures


@pytest.fixture
def unreachable_ssh(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cluster ``gone`` is an SSH host that refuses connections (#282)."""
    import socket

    from srunx.ssh.core import ssh_config

    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()  # nothing listens there now: connect is refused at once
    cfg = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
    cfg.write_text(
        '[clusters.gone]\ntransport = "ssh"\nhostname = "127.0.0.1"\n'
        'username = "me"\nconnect_timeout = 2\n'
    )
    monkeypatch.setattr(
        ssh_config,
        "resolve_ssh_host",
        lambda host, **_kw: ssh_config.SSHHost(hostname=host, user="me", port=port),
    )
    clear_settings_cache()


@pytest.mark.parametrize(
    "name",
    [
        "list_jobs",
        "get_job_status",
        "cancel_job",
        "get_resources",
        "sinfo",
        "get_job_logs",
    ],
)
def test_unreachable_ssh_cluster_is_unavailable(
    name: str, unreachable_ssh: None
) -> None:
    """Nothing reached the cluster, so the agent may simply ask again."""
    kwargs = dict(_REQUIRED.get(name, {}))
    kwargs["cluster"] = "gone"
    out = _call(name, **kwargs)
    assert out["success"] is False, out
    assert out["error_code"] == "unavailable", out
