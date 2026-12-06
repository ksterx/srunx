"""Tests for :mod:`srunx.runtime.workflow.prep`."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from srunx.common.exceptions import WorkflowValidationError
from srunx.runtime.workflow.mounts import sweep_locked_mounts
from srunx.runtime.workflow.prep import (
    PreparedWorkflow,
    prepare_workflow,
    validate_all_sweep_cells,
)
from srunx.ssh.core.config import MountConfig, ServerProfile


def _write(tmp_path: Path, data: dict[str, Any]) -> Path:
    path = tmp_path / "wf.yaml"
    path.write_text(yaml.dump(data))
    return path


def _base(**extra: Any) -> dict[str, Any]:
    return {
        "name": "wf",
        "args": {"lr": 0.01, "seed": 1},
        "jobs": [{"name": "t", "command": ["echo", "{{ lr }}"]}],
        **extra,
    }


class TestPrepareWorkflow:
    def test_no_sweep(self, tmp_path: Path) -> None:
        prepared = prepare_workflow(
            _write(tmp_path, _base()),
            args_override={"seed": 2},
            sweep_axes=None,
            fail_fast=None,
            max_parallel=None,
        )
        assert prepared.sweep_spec is None
        assert prepared.cell_args == []
        assert prepared.args_override == {"seed": 2}

    def test_yaml_sweep_alone(self, tmp_path: Path) -> None:
        wf = _base(sweep={"matrix": {"lr": [0.1, 0.2]}, "max_parallel": 2})
        prepared = prepare_workflow(
            _write(tmp_path, wf),
            args_override=None,
            sweep_axes=None,
            fail_fast=None,
            max_parallel=None,
        )
        assert prepared.sweep_spec is not None
        assert [c["lr"] for c in prepared.cell_args] == [0.1, 0.2]
        assert all(c["seed"] == 1 for c in prepared.cell_args)

    def test_caller_axes_merge_over_yaml(self, tmp_path: Path) -> None:
        wf = _base(sweep={"matrix": {"lr": [0.1, 0.2]}, "max_parallel": 2})
        prepared = prepare_workflow(
            _write(tmp_path, wf),
            args_override=None,
            sweep_axes={"lr": [9], "seed": [1, 2]},
            fail_fast=True,
            max_parallel=3,
        )
        spec = prepared.sweep_spec
        assert spec is not None
        assert spec.matrix == {"lr": [9], "seed": [1, 2]}
        assert spec.fail_fast is True
        assert spec.max_parallel == 3
        assert len(prepared.cell_args) == 2

    def test_caller_only_sweep_needs_max_parallel(self, tmp_path: Path) -> None:
        with pytest.raises(WorkflowValidationError):
            prepare_workflow(
                _write(tmp_path, _base()),
                args_override=None,
                sweep_axes={"lr": [1, 2]},
                fail_fast=None,
                max_parallel=None,
            )

    def test_evaluates_nothing(self, tmp_path: Path, monkeypatch) -> None:
        from srunx.runtime.workflow.runner import WorkflowRunner

        def boom(*a: Any, **k: Any) -> None:
            raise AssertionError("must not load or evaluate")

        monkeypatch.setattr(WorkflowRunner, "from_yaml", boom)
        monkeypatch.setattr("srunx.runtime.workflow.safe_eval._safe_eval", boom)
        wf = _base(args={"x": "python: __import__('os').getcwd()"})
        wf["sweep"] = {"matrix": {"lr": [1]}, "max_parallel": 1}
        prepared = prepare_workflow(
            _write(tmp_path, wf),
            args_override=None,
            sweep_axes=None,
            fail_fast=None,
            max_parallel=None,
        )
        assert prepared.cell_args[0]["x"].startswith("python:")

    def test_invalid_yaml_sweep_block(self, tmp_path: Path) -> None:
        with pytest.raises(WorkflowValidationError, match="sweep"):
            prepare_workflow(
                _write(tmp_path, _base(sweep=["nope"])),
                args_override=None,
                sweep_axes=None,
                fail_fast=None,
                max_parallel=None,
            )


class TestValidateAllSweepCells:
    def test_fails_on_bad_non_zero_cell(self, tmp_path: Path) -> None:
        wf = _base(
            sweep={"matrix": {"mode": ["ok", "bad"]}, "max_parallel": 1},
        )
        # Only the "bad" cell makes a job depend on an unknown job.
        wf["jobs"] = [
            {"name": "t", "command": ["echo", "x"]},
            {"name": "u", "command": ["echo", "x"], "depends_on": ["{{ dep }}"]},
        ]
        wf["args"]["dep"] = "t"
        wf["sweep"]["matrix"] = {"dep": ["t", "ghost"]}
        prepared = prepare_workflow(
            _write(tmp_path, wf),
            args_override=None,
            sweep_axes=None,
            fail_fast=None,
            max_parallel=None,
        )
        with pytest.raises(WorkflowValidationError, match="cell 1"):
            validate_all_sweep_cells(prepared)

    def test_passes_for_valid_cells(self, tmp_path: Path) -> None:
        wf = _base(sweep={"matrix": {"lr": [1, 2]}, "max_parallel": 1})
        prepared = prepare_workflow(
            _write(tmp_path, wf),
            args_override=None,
            sweep_axes=None,
            fail_fast=None,
            max_parallel=None,
        )
        validate_all_sweep_cells(prepared)


class TestSweepLockedMounts:
    @pytest.fixture
    def profile(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ServerProfile:
        key = tmp_path / "k"
        key.write_text("x")
        mounts = []
        for name in ("a", "b"):
            (tmp_path / name).mkdir()
            (tmp_path / name / "run.sh").write_text("#!/bin/bash\n")
            mounts.append(
                MountConfig(name=name, local=str(tmp_path / name), remote=f"/r/{name}")
            )
        prof = ServerProfile(
            hostname="h", username="u", key_filename=str(key), mounts=tuple(mounts)
        )
        from srunx.ssh.core.config import ConfigManager

        monkeypatch.setattr(ConfigManager, "get_profile", lambda self, n: prof)
        return prof

    def test_union_across_cells(self, tmp_path: Path, profile: ServerProfile) -> None:
        wf = {
            "name": "wf",
            "args": {"d": "a"},
            "jobs": [{"name": "s", "path": f"{tmp_path}/{{{{ d }}}}/run.sh"}],
            "sweep": {"matrix": {"d": ["a", "b"]}, "max_parallel": 2},
        }
        prepared = prepare_workflow(
            _write(tmp_path, wf),
            args_override=None,
            sweep_axes=None,
            fail_fast=None,
            max_parallel=None,
        )
        rt: Any = SimpleNamespace(transport_type="ssh", profile_name="c")
        got = sweep_locked_mounts(rt, prepared.cell_args, prepared.yaml_file)
        assert sorted(m.name for m in got) == ["a", "b"]

    def test_no_profile_is_empty(self, tmp_path: Path) -> None:
        rt: Any = SimpleNamespace(transport_type="local", profile_name=None)
        assert sweep_locked_mounts(rt, [{}], tmp_path / "x.yaml") == []


def test_prepared_workflow_is_frozen(tmp_path: Path) -> None:
    prepared = PreparedWorkflow(tmp_path / "x", {}, {}, None, [])
    with pytest.raises(AttributeError):
        prepared.args_override = {}  # type: ignore[misc]
