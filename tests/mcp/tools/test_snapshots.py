"""Tests for srunx.mcp.tools.snapshots (snapshot_create, snapshot_list)."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from srunx.mcp.tools.snapshots import snapshot_create, snapshot_list
from srunx.snapshot.errors import SnapshotRemoteError, SnapshotValidationError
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
