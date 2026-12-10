"""Tests for srunx.snapshot.gc (shared by the CLI and MCP snapshot tools)."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from srunx.common.slurm_env import QUERY_ENV_PREFIXES
from srunx.snapshot.errors import SnapshotRemoteError, SnapshotValidationError
from srunx.snapshot.gc import (
    build_inventory_store,
    execute_prune,
    job_report,
    list_as_json,
    plan_token,
    slurm_runner,
)
from srunx.snapshot.inventory import Inventory, PruneRepoResult
from srunx.snapshot.prune import PrunePolicy, decide
from tests.snapshot.test_prune import (
    DAY,
    HOUR,
    REPO_DIR,
    SHA,
    SHA2,
    active,
    inv,
    lrec,
    make_lease,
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
        query.call_args.args[1]("squeue -h")
        rt.job_ops.run_slurm_command.assert_called_once_with(
            "squeue -h",
            timeout=rt.job_ops.long_command_timeout,
            unset_env_prefixes=QUERY_ENV_PREFIXES,
        )
        assert 100 in out.states

    def test_missing_runner_is_a_report_error_not_an_exception(self):
        rt = MagicMock()
        rt.job_ops = MagicMock(spec=[])
        out = job_report(rt, inv(repo([snap(SHA)])))
        assert out.error is not None


def test_slurm_runner_returns_the_clients_runner_or_none():
    rt = MagicMock()
    rt.job_ops.long_command_timeout = 300.0
    rt.job_ops.run_slurm_command.return_value = ("out", "", 0)

    run = slurm_runner(rt)

    assert run is not None
    assert run("squeue -h") == ("out", "", 0)
    # One sacct per 500 jobs can stay silent for minutes (#282). A login
    # profile's SQUEUE_PARTITION would hide a job using a snapshot (#296).
    rt.job_ops.run_slurm_command.assert_called_once_with(
        "squeue -h", timeout=300.0, unset_env_prefixes=QUERY_ENV_PREFIXES
    )
    rt.job_ops = MagicMock(spec=[])
    assert slurm_runner(rt) is None


def test_slurm_runner_for_short_lookups_keeps_the_command_timeout():
    """The bind-time lookup is bounded by ``timeout 10`` per command."""
    rt = MagicMock()
    rt.job_ops.run_slurm_command.return_value = ("out", "", 0)

    run = slurm_runner(rt, long_running=False)

    assert run is not None
    assert run("squeue -h") == ("out", "", 0)
    rt.job_ops.run_slurm_command.assert_called_once_with(
        "squeue -h", unset_env_prefixes=QUERY_ENV_PREFIXES
    )


def test_list_as_json_keeps_every_field():
    inventory = inv(repo([snap(SHA)]))
    q = (row(55, workdir=f"{REPO_DIR}/trees/{SHA}"),)
    data = list_as_json(inventory, report(queue=q))
    assert data["root"] == "/r/snap"
    assert data["repos"][0]["snapshots"][0]["referenced_by"] == [55]


def test_list_as_json_shows_who_wrote_each_lease():
    sbatch = make_lease(1)
    external = make_lease(2).model_copy(update={"source": "lease"})
    ids = (sbatch.lease_id, external.lease_id)
    inventory = inv(repo([snap(SHA, lease_ids=ids)], [lrec(sbatch), lrec(external)]))
    leases = list_as_json(inventory, report())["repos"][0]["snapshots"][0]["leases"]
    assert [x["source"] for x in leases] == [None, "lease"]


def _removable_plan(*snaps):
    inventory = inv(repo(list(snaps)))
    policy = PrunePolicy(older_than=2 * HOUR, include_unbound=False)
    return inventory, policy, decide(inventory, report(), policy)


class TestPlanToken:
    def test_stable_for_the_same_plan(self):
        _, policy, plan = _removable_plan(snap(SHA))
        assert plan.removals
        assert plan_token(plan, policy, cluster="c") == plan_token(
            plan, policy, cluster="c"
        )

    def test_changes_with_a_fingerprint(self):
        _, policy, plan = _removable_plan(snap(SHA))
        _, _, other = _removable_plan(snap(SHA, marker_age=11 * DAY))
        assert plan_token(plan, policy, cluster="c") != plan_token(
            other, policy, cluster="c"
        )

    def test_changes_with_the_sha_set(self):
        _, policy, one = _removable_plan(snap(SHA))
        _, _, two = _removable_plan(snap(SHA), snap(SHA2))
        assert plan_token(one, policy, cluster="c") != plan_token(
            two, policy, cluster="c"
        )

    def test_changes_with_older_than_and_cluster(self):
        _, policy, plan = _removable_plan(snap(SHA))
        longer = PrunePolicy(older_than=3 * HOUR, include_unbound=False)
        base = plan_token(plan, policy, cluster="c")
        assert base != plan_token(plan, longer, cluster="c")
        assert base != plan_token(plan, policy, cluster="d")

    def test_kept_snapshots_do_not_matter(self):
        _, policy, plan = _removable_plan(snap(SHA))
        _, _, with_kept = _removable_plan(snap(SHA), snap(SHA2, marker_age=60))
        assert plan_token(plan, policy, cluster="c") == plan_token(
            with_kept, policy, cluster="c"
        )

    def test_unrelated_message_text_does_not_matter(self):
        # ages in verdict messages move with the clock
        _, policy, plan = _removable_plan(snap(SHA))
        from dataclasses import replace

        moved = replace(
            plan,
            verdicts=tuple(replace(v, message=v.message + "!") for v in plan.verdicts),
        )
        assert plan_token(plan, policy, cluster="c") == plan_token(
            moved, policy, cluster="c"
        )


class _Store:
    def __init__(self, results=None, raises=None):
        self.results = results or {}
        self.raises = raises or {}
        self.calls: list[str] = []

    def prune_repo(self, *, repo_dir, git, targets):
        self.calls.append(repo_dir)
        if repo_dir in self.raises:
            raise self.raises[repo_dir]
        return self.results.get(repo_dir, PruneRepoResult((SHA,), (), (), 0, ()))


class TestExecutePrune:
    def test_returns_per_repo_data(self):
        inventory, _, plan = _removable_plan(snap(SHA))
        out = execute_prune(_Store(), inventory, plan)
        assert out.ok
        (r,) = out.repos
        assert r.name == "proj-0123456789ab" and r.result.removed == (SHA,)

    def test_failing_repo_does_not_stop_others(self):
        inventory = inv(
            repo([snap(SHA)], repo_id="a-000000000000"),
            repo([snap(SHA)], repo_id="b-000000000000"),
        )
        plan = decide(inventory, report(), PrunePolicy(2 * HOUR, False))
        store = _Store(raises={"/r/snap/a-000000000000": SnapshotRemoteError("boom")})
        out = execute_prune(store, inventory, plan)
        assert not out.ok
        assert store.calls == ["/r/snap/a-000000000000", "/r/snap/b-000000000000"]
        assert out.repos[0].error == "boom" and out.repos[1].result is not None

    def test_failed_sha_and_unfinished_sweep_are_not_ok(self):
        inventory, _, plan = _removable_plan(snap(SHA))
        failed = PruneRepoResult((), (), ((SHA, "tree"),), 0, ())
        assert not execute_prune(_Store({REPO_DIR: failed}), inventory, plan).ok
        sweep = PruneRepoResult((SHA,), (), (), 0, (), sweep_incomplete=True)
        assert not execute_prune(_Store({REPO_DIR: sweep}), inventory, plan).ok

    def test_changed_is_not_an_error(self):
        inventory, _, plan = _removable_plan(snap(SHA))
        changed = PruneRepoResult((), (SHA,), (), 0, ())
        assert execute_prune(_Store({REPO_DIR: changed}), inventory, plan).ok

    def test_missing_git_path_fails_closed(self):
        from dataclasses import replace

        inventory, _, plan = _removable_plan(snap(SHA))
        store = _Store()
        out = execute_prune(store, replace(inventory, git=None), plan)
        assert not out.ok and store.calls == [] and out.repos[0].error
