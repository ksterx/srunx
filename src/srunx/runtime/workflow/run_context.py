"""Remember which cluster a background workflow run targets.

Recorded when the run is created (plain runs here, in
``<state_dir>/workflow-run-context.json``; sweeps in
:mod:`srunx.runtime.sweep.context`), so a later cancel can verify that the
caller names the same cluster before touching anything.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from srunx.common import paths
from srunx.common.statefile import read_json, update_json
from srunx.runtime.workflow.control import RunKind


@dataclass(frozen=True)
class RunTarget:
    cluster: str
    scheduler_key: str
    project_root: str | None


def _path() -> Path:
    return paths.state_dir() / "workflow-run-context.json"


def record_run_target(run_id: int, target: RunTarget) -> None:
    entry = {
        "cluster": target.cluster,
        "scheduler_key": target.scheduler_key,
        "project_root": target.project_root,
    }
    update_json(_path(), lambda data: data.__setitem__(str(run_id), entry))


def load_run_target(kind: RunKind, run_id: int) -> RunTarget | None:
    """The recorded target of a plain run or sweep, or ``None``."""
    if kind == "sweep":
        from srunx.runtime.sweep.context import load_sweep_context

        ctx = load_sweep_context(run_id)
        if ctx is None:
            return None
        return RunTarget(
            cluster=ctx.cluster,
            scheduler_key=ctx.scheduler_key or "",
            project_root=ctx.project_root,
        )
    entry = read_json(_path()).get(str(run_id))
    if not isinstance(entry, dict) or not entry.get("cluster"):
        return None
    return RunTarget(
        cluster=str(entry["cluster"]),
        scheduler_key=str(entry.get("scheduler_key") or ""),
        project_root=entry.get("project_root"),
    )


__all__ = ["RunTarget", "load_run_target", "record_run_target"]
