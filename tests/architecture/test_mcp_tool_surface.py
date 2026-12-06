"""Pins the MCP tool surface (REQ-H4): names, cluster classification, safety.

A new tool, a renamed parameter, or a tool that skips the explicit-cluster
rule must show up here as a deliberate edit.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Any

import anyio
import pytest

from srunx.mcp import server  # noqa: F401 - registers every tool
from srunx.mcp.app import mcp

TOOLS_DIR = Path(__file__).resolve().parents[2] / "src" / "srunx" / "mcp" / "tools"

# Cluster-touching: a required, non-empty ``cluster``; no ambient fallback.
CLUSTER_TOUCHING_TOOLS = frozenset(
    {
        "submit_job",
        "list_jobs",
        "get_job_status",
        "cancel_job",
        "get_job_logs",
        "wait_for_job",
        "job_history",
        "sacct",
        "sinfo",
        "get_resources",
        "wait_for_gpus",
        "sync_files",
        "inspect_mount",
        "snapshot_create",
        "snapshot_list",
        "plan_snapshot_prune",
        "prune_snapshots",
        "run_workflow",
        "cancel_workflow_run",
        "show_cluster",
        "test_cluster",
        "attach_notification",
    }
)

# Optional ``cluster`` only selects configuration; no scheduler contact.
OPTIONAL_CLUSTER_TOOLS = frozenset({"validate_workflow", "get_workflow", "get_config"})

NO_CLUSTER_TOOLS = frozenset(
    {
        "create_workflow",
        "list_workflows",
        "get_workflow_run",
        "list_workflow_runs",
        "list_clusters",
        "config_paths",
        "list_templates",
        "show_template",
        "list_endpoints",
    }
)

EXPECTED_TOOLS = CLUSTER_TOUCHING_TOOLS | OPTIONAL_CLUSTER_TOOLS | NO_CLUSTER_TOOLS

# Endpoint creation, cluster add / update / remove, config set / unset /
# delete and secrets are CLI-only.
FORBIDDEN_NAME = re.compile(
    r"(endpoint.*(create|add|update|delete|remove)|(create|add|update|delete|remove).*endpoint"
    r"|(add|update|remove|delete)_cluster|cluster_(add|update|remove|delete)"
    r"|config_(set|unset|delete|init)|(set|unset|delete)_config|secret)"
)
FORBIDDEN_PARAMS = frozenset(
    {"include_unbound", "secret", "secrets", "webhook_url", "password", "token"}
)


def _registered() -> dict[str, dict[str, Any]]:
    async def collect() -> dict[str, dict[str, Any]]:
        return {
            t.name: dict(t.inputSchema.get("properties", {}))
            for t in await mcp.list_tools()
        }

    return anyio.run(collect)


@pytest.fixture(scope="module")
def tools() -> dict[str, dict[str, Any]]:
    return _registered()


def test_registered_tool_set_is_the_planned_one(tools: dict[str, Any]) -> None:
    assert set(tools) == EXPECTED_TOOLS


def test_classification_sets_are_disjoint() -> None:
    sets = [CLUSTER_TOUCHING_TOOLS, OPTIONAL_CLUSTER_TOOLS, NO_CLUSTER_TOOLS]
    assert sum(len(s) for s in sets) == len(EXPECTED_TOOLS)


def test_every_tool_with_a_cluster_parameter_is_classified_once(
    tools: dict[str, Any],
) -> None:
    with_cluster = {name for name, params in tools.items() if "cluster" in params}
    assert with_cluster == CLUSTER_TOUCHING_TOOLS | OPTIONAL_CLUSTER_TOOLS
    assert not (with_cluster & NO_CLUSTER_TOOLS)


def test_cluster_touching_tools_take_cluster(tools: dict[str, Any]) -> None:
    missing = [n for n in CLUSTER_TOUCHING_TOOLS if "cluster" not in tools[n]]
    assert not missing


def _tool_functions() -> list[tuple[str, str, bool]]:
    """``(file, function, ok)`` for every registered tool function.

    ok: decorated with ``blocking_tool`` or declared ``async def``.
    """
    out: list[tuple[str, str, bool]] = []
    for path in sorted(TOOLS_DIR.glob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in tree.body:
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            kinds = set()
            for dec in node.decorator_list:
                call = dec.func if isinstance(dec, ast.Call) else dec
                if isinstance(call, ast.Name) and call.id == "blocking_tool":
                    kinds.add("blocking")
                elif (
                    isinstance(call, ast.Attribute)
                    and call.attr == "tool"
                    and isinstance(call.value, ast.Name)
                    and call.value.id == "mcp"
                ):
                    kinds.add("plain")
            if kinds:
                ok = "blocking" in kinds or isinstance(node, ast.AsyncFunctionDef)
                out.append((path.name, node.name, ok))
    return out


def test_cluster_touching_tools_do_not_run_on_the_event_loop() -> None:
    # Tools without scheduler contact (config / template / YAML reads) may stay
    # plain ``def``; every tool that can talk to a cluster must not.
    funcs = _tool_functions()
    assert {name for _, name, _ in funcs} == EXPECTED_TOOLS
    bad = [
        f"{file}:{name}"
        for file, name, ok in funcs
        if name in CLUSTER_TOUCHING_TOOLS and not ok
    ]
    assert not bad, f"tools neither blocking_tool nor async def: {bad}"


def test_no_forbidden_tool_name_or_parameter(tools: dict[str, Any]) -> None:
    names = [n for n in tools if FORBIDDEN_NAME.search(n)]
    params = [(n, p) for n, ps in tools.items() for p in ps if p in FORBIDDEN_PARAMS]
    assert not names and not params


def test_prune_snapshots_has_no_include_unbound(tools: dict[str, Any]) -> None:
    assert "include_unbound" not in tools["prune_snapshots"]
    assert "include_unbound" not in tools["plan_snapshot_prune"]
    assert "plan_token" in tools["prune_snapshots"]


@pytest.mark.parametrize(
    "name", ["validate_workflow", "get_workflow", "list_workflows", "get_config"]
)
def test_workflow_read_tools_take_project(name: str, tools: dict[str, Any]) -> None:
    assert "project" in tools[name]
