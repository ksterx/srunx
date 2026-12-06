"""Tests for srunx.snapshot.gc (shared by the CLI and MCP snapshot tools)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from srunx.snapshot.errors import SnapshotValidationError
from srunx.snapshot.gc import (
    build_inventory_store,
    job_report,
    list_as_json,
    slurm_runner,
)
from srunx.snapshot.inventory import Inventory
from tests.snapshot.test_prune import (
    REPO_DIR,
    SHA,
    active,
    inv,
    repo,
    report,
    row,
    snap,
)


class TestBuildInventoryStore:
    def test_root_mount_conflict_is_a_validation_error_before_any_remote_call(self):
        profile = SimpleNamespace(
            snapshot_root="/data/snap",
            mounts=[SimpleNamespace(remote="/data/snap")],
        )
        with patch("srunx.sync.mount_helpers.build_rsync_client") as build:
            with pytest.raises(SnapshotValidationError):
                build_inventory_store(profile)  # type: ignore[arg-type]
        build.assert_not_called()

    def test_builds_a_store_for_a_clean_profile(self):
        profile = SimpleNamespace(
            snapshot_root="/snaps", mounts=[SimpleNamespace(remote="/work/proj")]
        )
        with patch("srunx.sync.mount_helpers.build_rsync_client") as build:
            store = build_inventory_store(profile)  # type: ignore[arg-type]
        build.assert_called_once_with(profile)
        assert hasattr(store, "read")


class TestJobReport:
    def test_empty_inventory_never_asks_the_scheduler(self):
        rt = MagicMock()
        out = job_report(rt, Inventory("/r", True, 1, None, ()))
        assert out.error is None and out.states == {}
        rt.job_ops.run_slurm_command.assert_not_called()

    def test_scheduler_runs_when_a_snapshot_exists(self):
        rt = MagicMock()
        inventory = inv(repo([snap(SHA)]))
        with patch("srunx.snapshot.gc.query_job_states") as query:
            query.return_value = report(active(100))
            out = job_report(rt, inventory)
        query.assert_called_once()
        assert query.call_args.args[1] is rt.job_ops.run_slurm_command
        assert 100 in out.states

    def test_missing_runner_is_a_report_error_not_an_exception(self):
        rt = MagicMock()
        rt.job_ops = MagicMock(spec=[])
        out = job_report(rt, inv(repo([snap(SHA)])))
        assert out.error is not None


def test_slurm_runner_returns_the_clients_runner_or_none():
    rt = MagicMock()
    assert slurm_runner(rt) is rt.job_ops.run_slurm_command
    rt.job_ops = MagicMock(spec=[])
    assert slurm_runner(rt) is None


def test_list_as_json_keeps_every_field():
    inventory = inv(repo([snap(SHA)]))
    q = (row(55, workdir=f"{REPO_DIR}/trees/{SHA}"),)
    data = list_as_json(inventory, report(queue=q))
    assert data["root"] == "/r/snap"
    assert data["repos"][0]["snapshots"][0]["referenced_by"] == [55]
