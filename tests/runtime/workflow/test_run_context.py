"""Tests for :mod:`srunx.runtime.workflow.run_context`."""

from __future__ import annotations

from pathlib import Path

import pytest

from srunx.runtime.workflow.run_context import (
    RunTarget,
    load_run_target,
    record_run_target,
)


@pytest.fixture(autouse=True)
def _state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))


class TestRunTarget:
    def test_records_and_loads_a_plain_run_target(self) -> None:
        target = RunTarget(
            cluster="pyxis", scheduler_key="ssh:pyxis", project_root="/p"
        )
        record_run_target(7, target)
        assert load_run_target("workflow", 7) == target

    def test_unknown_run_has_no_target(self) -> None:
        assert load_run_target("workflow", 99) is None
        assert load_run_target("sweep", 99) is None

    def test_targets_are_kept_per_run(self) -> None:
        record_run_target(1, RunTarget("a", "local", None))
        record_run_target(2, RunTarget("b", "ssh:b", "/x"))
        assert load_run_target("workflow", 1) == RunTarget("a", "local", None)
        assert load_run_target("workflow", 2) == RunTarget("b", "ssh:b", "/x")

    def test_sweep_target_comes_from_the_sweep_context(self) -> None:
        from srunx.common.config import SrunxConfig, activate_config
        from srunx.runtime.sweep.context import record_sweep_context

        config = SrunxConfig()
        config.cluster = "pyxis"
        config.project_root = "/proj"
        with activate_config(config):
            record_sweep_context(4, scheduler_key="ssh:pyxis")
        assert load_run_target("sweep", 4) == RunTarget(
            cluster="pyxis", scheduler_key="ssh:pyxis", project_root="/proj"
        )

    def test_plain_and_sweep_ids_do_not_collide(self) -> None:
        record_run_target(3, RunTarget("a", "local", None))
        assert load_run_target("sweep", 3) is None
