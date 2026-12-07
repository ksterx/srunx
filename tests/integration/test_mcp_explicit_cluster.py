"""MCP tools never fall back to an ambient cluster (REQ-H5).

With ``$SRUNX_CLUSTER``, the cwd project's ``cluster`` and ``default_cluster``
all set, a cluster-touching tool called without ``cluster`` (or with an empty
one) must fail before any transport is built.
"""

from __future__ import annotations

import importlib
import inspect
import os
from pathlib import Path
from typing import Any
from unittest.mock import patch

import anyio
import pytest

from srunx.common.config import clear_settings_cache
from tests.architecture.test_mcp_tool_surface import CLUSTER_TOUCHING_TOOLS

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

# Minimal arguments for parameters that have no default.
_REQUIRED: dict[str, dict[str, Any]] = {
    "get_job_status": {"job_id": "1"},
    "cancel_job": {"job_id": "1"},
    "get_job_logs": {"job_id": "1"},
    "wait_for_job": {"job_id": "1", "timeout_seconds": 1},
    "attach_notification": {"job_id": "1", "endpoint": "e"},
    "cancel_workflow_run": {"run_id": 1},
    "run_workflow": {"yaml_path": "nope.yaml"},
    "wait_for_gpus": {"timeout_seconds": 1},
    "submit_job": {"command": ["echo", "hi"]},
    "prune_snapshots": {"plan_token": "t"},
    "snapshot_create": {"project": "."},
    "snapshot_lease": {
        "job_ids": ["1"],
        "snapshot_path": "/r/repo-0123456789ab/trees/" + "a" * 40,
    },
    "sync_files": {"project": ".", "mount": "m"},
    "inspect_mount": {"project": ".", "mount": "m"},
}


def _tool(name: str) -> Any:
    for mod in _MODULES:
        fn = getattr(importlib.import_module(f"srunx.mcp.tools.{mod}"), name, None)
        if fn is not None and callable(fn):
            return fn
    raise LookupError(name)


@pytest.fixture
def ambient_cluster(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
    cfg.write_text(
        'default_cluster = "ambient"\n\n'
        '[clusters.ambient]\ntransport = "local"\n\n'
        '[clusters.envsel]\ntransport = "ssh"\nhostname = "h.example.com"\n'
        'username = "u"\n'
    )
    proj = tmp_path / "proj"
    (proj / ".srunx").mkdir(parents=True)
    (proj / ".srunx" / "config.toml").write_text('name = "proj"\ncluster = "ambient"\n')
    monkeypatch.chdir(proj)
    monkeypatch.setenv("SRUNX_CLUSTER", "envsel")
    clear_settings_cache()


def _call(name: str, **kwargs: Any) -> Any:
    fn = _tool(name)
    result = fn(**kwargs)
    if inspect.isawaitable(result):

        async def run() -> Any:
            return await result

        return anyio.run(run)
    return result


@pytest.mark.parametrize("omit", [True, False], ids=["omitted", "empty"])
@pytest.mark.parametrize("name", sorted(CLUSTER_TOUCHING_TOOLS))
def test_no_ambient_cluster_fallback(
    name: str, omit: bool, ambient_cluster: None
) -> None:
    kwargs = dict(_REQUIRED.get(name, {}))
    cluster_param = inspect.signature(_tool(name)).parameters["cluster"]
    with (
        patch(
            "srunx.transport.registry._build_ssh_handle",
            side_effect=AssertionError("ssh transport built"),
        ) as ssh,
        patch(
            "srunx.transport.registry._build_local_handle",
            side_effect=AssertionError("local transport built"),
        ) as local,
    ):
        if omit and cluster_param.default is inspect.Parameter.empty:
            # ``cluster`` is a required argument: omitting it is a call error.
            with pytest.raises(TypeError):
                _call(name, **kwargs)
        else:
            if not omit:
                kwargs["cluster"] = ""
            result = _call(name, **kwargs)
            assert result["success"] is False
            assert "cluster" in result["error"].lower()
            assert result["error_code"] == "usage_error"
            assert result.get("param") in (None, "cluster")
            assert "--cluster" not in result["error"]
    ssh.assert_not_called()
    local.assert_not_called()
