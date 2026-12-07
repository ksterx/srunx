"""Tests for srunx.mcp.tools.snapshots."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from srunx.mcp.tools.snapshots import (
    plan_snapshot_prune,
    prune_snapshots,
    snapshot_create,
    snapshot_lease,
    snapshot_list,
)
from srunx.snapshot.errors import SnapshotRemoteError, SnapshotValidationError
from srunx.snapshot.inventory import PruneRepoResult
from tests.snapshot.test_prune import SHA, inv, repo, report, snap


def _fake_transport(rt, seen=None):
    @contextmanager
    def _cm(cluster, **kwargs):
        if seen is not None:
            seen.append((cluster, kwargs))
        yield rt

    return _cm


def _ssh_rt(name="c"):
    rt = MagicMock()
    rt.transport_type = "ssh"
    rt.profile_name = name
    return rt


def _plan():
    return SimpleNamespace(
        repo_top=Path("/repo"),
        repo_id="repo-0123456789ab",
        sha="a" * 40,
        warnings=("w",),
    )


@pytest.fixture
def repo_dir(tmp_path: Path) -> Path:
    d = tmp_path / "repo"
    d.mkdir()
    return d


class TestSnapshotCreate:
    def _run(self, repo_dir, rt=None, rev=None, plan=None, service=None, **kw):
        rt = rt or _ssh_rt()
        seen: list = []
        service = service or MagicMock()
        service.return_value.create.return_value = SimpleNamespace(
            path="/snaps/repo/trees/aaa", status="created"
        )
        with (
            patch("srunx.mcp.tools.snapshots.mcp_transport", _fake_transport(rt, seen)),
            patch(
                "srunx.mcp.tools.snapshots.plan_snapshot", return_value=plan or _plan()
            ) as ps,
            patch("srunx.mcp.tools.snapshots.SnapshotService", service),
            patch("srunx.mcp.tools.snapshots.ConfigManager") as cm,
        ):
            cm.return_value.get_profile.return_value = MagicMock()
            result = snapshot_create(cluster="c", project=str(repo_dir), rev=rev, **kw)
        return result, ps, service, seen

    def test_uses_project_as_repo_dir_never_cwd(self, repo_dir):
        with patch.object(Path, "cwd", side_effect=AssertionError("cwd used")):
            result, ps, _, _ = self._run(repo_dir, rev="v1")
        assert result["success"] is True
        kwargs = ps.call_args.kwargs
        assert kwargs["start"] == repo_dir.resolve()
        assert kwargs["cwd"] == repo_dir.resolve()
        assert kwargs["rev"] == "v1"
        assert kwargs["script"] is None

    def test_returns_path_repo_id_sha(self, repo_dir):
        result, _, service, _ = self._run(repo_dir)
        assert result["path"] == "/snaps/repo/trees/aaa"
        assert result["repo_id"] == "repo-0123456789ab"
        assert result["sha"] == "a" * 40
        assert result["status"] == "created"
        assert result["warnings"] == ["w"]
        assert service.call_args.kwargs["profile_name"] == "c"

    def test_local_cluster_is_usage_error(self, repo_dir):
        rt = MagicMock()
        rt.transport_type = "local"
        service = MagicMock()
        result, _, service, _ = self._run(repo_dir, rt=rt, service=service)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        service.return_value.create.assert_not_called()

    @pytest.mark.parametrize("project", [None, "", "/definitely/not/here"])
    def test_project_required_and_must_exist(self, project):
        result = snapshot_create(cluster="c", project=project)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"

    def test_cluster_required(self, repo_dir):
        result = snapshot_create(cluster=None, project=str(repo_dir))
        assert result["error_code"] == "usage_error"

    def test_validation_error_from_plan_is_usage_error(self, repo_dir):
        with (
            patch(
                "srunx.mcp.tools.snapshots.plan_snapshot",
                side_effect=SnapshotValidationError("not a git repo"),
            ),
        ):
            result = snapshot_create(cluster="c", project=str(repo_dir))
        assert result["error_code"] == "usage_error"
        assert "not a git repo" in result["error"]

    def test_remote_failure_is_snapshot_failed(self, repo_dir):
        service = MagicMock()
        rt = _ssh_rt()
        with (
            patch("srunx.mcp.tools.snapshots.mcp_transport", _fake_transport(rt)),
            patch("srunx.mcp.tools.snapshots.plan_snapshot", return_value=_plan()),
            patch("srunx.mcp.tools.snapshots.SnapshotService", service),
            patch("srunx.mcp.tools.snapshots.ConfigManager") as cm,
        ):
            cm.return_value.get_profile.return_value = MagicMock()
            service.return_value.create.side_effect = SnapshotRemoteError("boom")
            result = snapshot_create(cluster="c", project=str(repo_dir))
        assert result["error_code"] == "snapshot_failed"

    def test_project_scope_only_when_it_has_a_config(self, repo_dir):
        _, _, _, seen = self._run(repo_dir)
        assert seen[0][1].get("project") is None
        (repo_dir / ".srunx").mkdir()
        (repo_dir / ".srunx" / "config.toml").write_text('name = "p"\n')
        _, _, _, seen = self._run(repo_dir)
        assert seen[0][1]["project"] == str(repo_dir.resolve())


class TestSnapshotList:
    def _run(self, rt, store, jobs, **kw):
        with (
            patch("srunx.mcp.tools.snapshots.mcp_transport", _fake_transport(rt)),
            patch("srunx.mcp.tools.snapshots.ConfigManager") as cm,
            patch(
                "srunx.mcp.tools.snapshots.build_inventory_store", return_value=store
            ),
            patch("srunx.mcp.tools.snapshots.job_report", return_value=jobs),
        ):
            cm.return_value.get_profile.return_value = MagicMock()
            return snapshot_list(cluster="c", **kw)

    def test_returns_the_list_as_json_structure(self):
        store = MagicMock()
        store.read.return_value = inv(repo([snap(SHA)]))
        result = self._run(_ssh_rt(), store, report())
        assert result["success"] is True
        assert result["root"] == "/r/snap"
        assert result["repos"][0]["snapshots"][0]["sha"] == SHA
        assert "warnings" not in result or result["warnings"] == []
        store.read.assert_called_once_with(with_size=False)

    def test_size_forwarded(self):
        store = MagicMock()
        store.read.return_value = inv()
        self._run(_ssh_rt(), store, report(), size=True)
        store.read.assert_called_once_with(with_size=True)

    def test_scheduler_failure_is_success_with_warning_and_unknown_states(self):
        store = MagicMock()
        store.read.return_value = inv(repo([snap(SHA)]))
        result = self._run(_ssh_rt(), store, report(error="squeue failed"))
        assert result["success"] is True
        assert result["scheduler_error"] == "squeue failed"
        assert any("squeue failed" in w for w in result["warnings"])

    def test_local_cluster_is_usage_error(self):
        rt = MagicMock()
        rt.transport_type = "local"
        result = self._run(rt, MagicMock(), report())
        assert result["error_code"] == "usage_error"

    def test_store_conflict_is_usage_error(self):
        with (
            patch(
                "srunx.mcp.tools.snapshots.mcp_transport", _fake_transport(_ssh_rt())
            ),
            patch("srunx.mcp.tools.snapshots.ConfigManager") as cm,
            patch(
                "srunx.mcp.tools.snapshots.build_inventory_store",
                side_effect=SnapshotValidationError("root conflicts with mount"),
            ),
        ):
            cm.return_value.get_profile.return_value = MagicMock()
            result = snapshot_list(cluster="c")
        assert result["error_code"] == "usage_error"

    def test_cluster_required(self):
        assert snapshot_list(cluster=None)["error_code"] == "usage_error"


class _PruneEnv:
    """Patches the transport, profile and the three snapshot I/O seams."""

    def __init__(self, store, jobs, rt=None):
        self.store = store
        self.jobs = jobs
        self.rt = rt or _ssh_rt()

    def call(self, tool, **kw):
        with (
            patch("srunx.mcp.tools.snapshots.mcp_transport", _fake_transport(self.rt)),
            patch("srunx.mcp.tools.snapshots.ConfigManager") as cm,
            patch(
                "srunx.mcp.tools.snapshots.build_inventory_store",
                return_value=self.store,
            ),
            patch("srunx.mcp.tools.snapshots.job_report", return_value=self.jobs),
        ):
            cm.return_value.get_profile.return_value = MagicMock()
            return tool(**kw)


def _store(*snaps, result=None):
    store = MagicMock()
    store.read.return_value = inv(repo(list(snaps)))
    store.prune_repo.return_value = result or PruneRepoResult((SHA,), (), (), 0, ())
    return store


class TestPlanSnapshotPrune:
    def test_returns_removals_kept_and_a_token_without_deleting(self):
        from tests.snapshot.test_prune import SHA2

        store = _store(snap(SHA), snap(SHA2, marker_age=60))
        out = _PruneEnv(store, report()).call(plan_snapshot_prune, cluster="c")
        assert out["success"] is True and out["scheduler_ok"] is True
        assert [r["sha"] for r in out["removals"]] == [SHA]
        assert [k["sha"] for k in out["kept"]] == [SHA2]
        assert out["removals"][0]["repo_id"] and out["removals"][0]["reason"]
        assert isinstance(out["plan_token"], str) and out["plan_token"]
        store.read.assert_called_once()
        store.prune_repo.assert_not_called()

    def test_token_is_stable_between_calls(self):
        env = _PruneEnv(_store(snap(SHA)), report())
        a = env.call(plan_snapshot_prune, cluster="c")
        b = env.call(plan_snapshot_prune, cluster="c")
        assert a["plan_token"] == b["plan_token"]

    def test_scheduler_unavailable_plans_nothing_to_remove(self):
        env = _PruneEnv(_store(snap(SHA)), report(error="squeue failed"))
        out = env.call(plan_snapshot_prune, cluster="c")
        assert out["success"] is True and out["scheduler_ok"] is False
        assert out["removals"] == []
        assert any("squeue failed" in w for w in out["warnings"])

    def test_older_than_floor(self):
        env = _PruneEnv(_store(snap(SHA)), report())
        out = env.call(plan_snapshot_prune, cluster="c", older_than="30m")
        assert out["error_code"] == "usage_error"

    def test_min_job_age_check(self):
        env = _PruneEnv(_store(snap(SHA)), replace(report(), min_job_age=7200))
        out = env.call(plan_snapshot_prune, cluster="c", older_than="2h")
        assert out["error_code"] == "usage_error" and "MinJobAge" in out["error"]

    def test_cluster_required_and_ssh_only(self):
        assert plan_snapshot_prune(cluster="")["error_code"] == "usage_error"
        rt = MagicMock()
        rt.transport_type = "local"
        out = _PruneEnv(_store(), report(), rt).call(plan_snapshot_prune, cluster="c")
        assert out["error_code"] == "usage_error"

    def test_no_include_unbound_parameter(self):
        import inspect

        assert (
            "include_unbound" not in inspect.signature(plan_snapshot_prune).parameters
        )


class TestPruneSnapshotsTokenGuard:
    def _token(self, env):
        return env.call(plan_snapshot_prune, cluster="c")["plan_token"]

    def test_matching_token_prunes(self):
        env = _PruneEnv(_store(snap(SHA)), report())
        out = env.call(prune_snapshots, cluster="c", plan_token=self._token(env))
        assert out["success"] is True
        assert out["removed"] == [{"repo_id": "proj-0123456789ab", "sha": SHA}]
        env.store.prune_repo.assert_called_once()

    def test_mismatch_refuses_with_zero_prune_calls(self):
        env = _PruneEnv(_store(snap(SHA)), report())
        token = self._token(env)
        env.store.read.return_value = inv(repo([snap(SHA, marker_age=11 * 86400)]))
        out = env.call(prune_snapshots, cluster="c", plan_token=token)
        assert out["error_code"] == "plan_token_mismatch"
        assert out["current_plan_token"] != token
        env.store.prune_repo.assert_not_called()

    def test_wrong_token_and_empty_token(self):
        env = _PruneEnv(_store(snap(SHA)), report())
        for bad in ("deadbeef", ""):
            out = env.call(prune_snapshots, cluster="c", plan_token=bad)
            assert out["success"] is False
        env.store.prune_repo.assert_not_called()

    def test_token_is_bound_to_older_than(self):
        env = _PruneEnv(_store(snap(SHA)), report())
        token = env.call(plan_snapshot_prune, cluster="c", older_than="2h")[
            "plan_token"
        ]
        out = env.call(prune_snapshots, cluster="c", plan_token=token)
        assert out["error_code"] == "plan_token_mismatch"
        env.store.prune_repo.assert_not_called()

    def test_scheduler_unavailable_deletes_nothing(self):
        env = _PruneEnv(_store(snap(SHA)), report(error="squeue failed"))
        token = self._token(env)
        out = env.call(prune_snapshots, cluster="c", plan_token=token)
        assert out["error_code"] == "unavailable"
        assert "squeue failed" in out["detail"]
        env.store.prune_repo.assert_not_called()

    def test_failed_sha_is_an_error_with_details(self):
        failed = PruneRepoResult((), (), ((SHA, "tree"),), 0, ())
        env = _PruneEnv(_store(snap(SHA), result=failed), report())
        out = env.call(prune_snapshots, cluster="c", plan_token=self._token(env))
        assert out["success"] is False and out["error_code"] == "snapshot_failed"
        assert out["failed"] == [
            {"repo_id": "proj-0123456789ab", "sha": SHA, "reason": "tree"}
        ]

    def test_changed_is_reported_and_not_an_error(self):
        changed = PruneRepoResult((), (SHA,), (), 0, ())
        env = _PruneEnv(_store(snap(SHA), result=changed), report())
        out = env.call(prune_snapshots, cluster="c", plan_token=self._token(env))
        assert out["success"] is True and out["removed"] == []
        assert out["changed"] == [{"repo_id": "proj-0123456789ab", "sha": SHA}]

    def test_no_include_unbound_parameter(self):
        import inspect

        assert "include_unbound" not in inspect.signature(prune_snapshots).parameters


class TestSnapshotLease:
    PATH = "/r/snap/repo-0123456789ab/trees/" + "a" * 40

    def _run(self, rt=None, service=None, seen=None, **kw):
        rt = rt or _ssh_rt()
        service = service or MagicMock()
        lease = SimpleNamespace(lease_id="f" * 32, job_id=123, cluster="clusterA")
        service.return_value.lease_jobs.return_value = SimpleNamespace(
            path=self.PATH,
            repo_id="repo-0123456789ab",
            sha="a" * 40,
            leases=(lease,),
            lease_paths=("/r/snap/repo-0123456789ab/leases/" + "f" * 32 + ".json",),
            notes=("job 130 is a task of array 123",),
        )
        with (
            patch("srunx.mcp.tools.snapshots.mcp_transport", _fake_transport(rt, seen)),
            patch("srunx.mcp.tools.snapshots.SnapshotService", service),
            patch("srunx.mcp.tools.snapshots.ConfigManager") as cm,
        ):
            cm.return_value.get_profile.return_value = MagicMock()
            result = snapshot_lease(cluster="c", **kw)
        return result, service

    def test_by_path_returns_leases_with_string_job_ids(self):
        seen: list = []
        result, service = self._run(
            seen=seen, job_ids=["123_4"], snapshot_path=self.PATH
        )
        assert result["success"] is True, result
        assert result["path"] == self.PATH and result["sha"] == "a" * 40
        assert result["leases"] == [
            {
                "lease_id": "f" * 32,
                "job_id": "123",
                "cluster": "clusterA",
                "path": "/r/snap/repo-0123456789ab/leases/" + "f" * 32 + ".json",
            }
        ]
        target, ids = service.return_value.lease_jobs.call_args.args
        assert target.root == "/r/snap" and target.repo_id == "repo-0123456789ab"
        assert ids == ["123_4"]
        assert seen == [("c", {"project": None})]
        assert result["warnings"] == ["job 130 is a task of array 123"]
        assert service.call_args.kwargs["slurm_execute"] is not None

    def test_by_project_resolves_the_revision_there_never_cwd(self, repo_dir):
        with (
            patch.object(Path, "cwd", side_effect=AssertionError("cwd used")),
            patch(
                "srunx.mcp.tools.snapshots.resolve_snapshot_id",
                return_value=("repo-0123456789ab", "a" * 40),
            ) as rs,
        ):
            result, service = self._run(job_ids=["5"], project=str(repo_dir), rev="v1")
        assert result["success"] is True, result
        assert rs.call_args.kwargs == {"start": repo_dir.resolve(), "rev": "v1"}
        target = service.return_value.lease_jobs.call_args.args[0]
        assert target.root is None and target.sha == "a" * 40

    @pytest.mark.parametrize(
        "kw",
        [
            {"job_ids": [], "snapshot_path": PATH},
            {"job_ids": None, "snapshot_path": PATH},
            {"job_ids": ["1"]},
            {"job_ids": ["1"], "snapshot_path": PATH, "project": "."},
            {"job_ids": ["1"], "snapshot_path": PATH, "rev": "HEAD"},
            {"job_ids": ["1"], "snapshot_path": "relative/trees/x"},
            {"job_ids": ["1"], "project": "/definitely/not/here"},
            {"job_ids": ["1"], "project": "."},
            {"job_ids": ["1"], "project": "relative/repo"},
        ],
    )
    def test_bad_arguments_are_usage_errors_without_a_transport(self, kw):
        seen: list = []
        result, service = self._run(seen=seen, **kw)
        assert result["error_code"] == "usage_error", result
        assert seen == []
        service.return_value.lease_jobs.assert_not_called()

    def test_cluster_required(self):
        result = snapshot_lease(cluster="", job_ids=["1"], snapshot_path=self.PATH)
        assert result["error_code"] == "usage_error"

    def test_local_cluster_is_usage_error(self):
        rt = MagicMock()
        rt.transport_type = "local"
        result, service = self._run(rt=rt, job_ids=["1"], snapshot_path=self.PATH)
        assert result["error_code"] == "usage_error"
        service.return_value.lease_jobs.assert_not_called()

    def test_missing_snapshot_or_job_is_not_found(self):
        from srunx.snapshot.errors import SnapshotNotFoundError

        service = MagicMock()
        service.return_value.lease_jobs.side_effect = SnapshotNotFoundError(
            "job(s) 9 not found on this cluster"
        )
        rt = _ssh_rt()
        with (
            patch("srunx.mcp.tools.snapshots.mcp_transport", _fake_transport(rt)),
            patch("srunx.mcp.tools.snapshots.SnapshotService", service),
            patch("srunx.mcp.tools.snapshots.ConfigManager") as cm,
        ):
            cm.return_value.get_profile.return_value = MagicMock()
            result = snapshot_lease(cluster="c", job_ids=["9"], snapshot_path=self.PATH)
        assert result["error_code"] == "not_found"
        assert "job(s) 9" in result["error"]

    def test_scheduler_outage_is_unavailable(self):
        from srunx.snapshot.errors import SnapshotSchedulerUnavailableError

        service = MagicMock()
        service.return_value.lease_jobs.side_effect = SnapshotSchedulerUnavailableError(
            "the scheduler could not confirm the jobs", detail="sacct timed out"
        )
        rt = _ssh_rt()
        with (
            patch("srunx.mcp.tools.snapshots.mcp_transport", _fake_transport(rt)),
            patch("srunx.mcp.tools.snapshots.SnapshotService", service),
            patch("srunx.mcp.tools.snapshots.ConfigManager") as cm,
        ):
            cm.return_value.get_profile.return_value = MagicMock()
            result = snapshot_lease(cluster="c", job_ids=["9"], snapshot_path=self.PATH)
        assert result["error_code"] == "unavailable"
        assert result["detail"] == "sacct timed out"


@pytest.mark.parametrize("project", [".", "repo", "./x/.."])
def test_snapshot_create_rejects_a_relative_project(project, monkeypatch, tmp_path):
    # A relative path would resolve against the server's cwd.
    (tmp_path / "repo").mkdir()
    monkeypatch.chdir(tmp_path)
    with patch("srunx.mcp.tools.snapshots.plan_snapshot") as ps:
        result = snapshot_create(cluster="c", project=project)
    assert result["error_code"] == "usage_error"
    assert "absolute" in result["error"]
    ps.assert_not_called()
