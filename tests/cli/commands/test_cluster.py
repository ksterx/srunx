"""Tests for ``srunx cluster`` commands (src/srunx/cli/commands/cluster.py)."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from srunx.cli.main import app
from srunx.common.config import clear_settings_cache
from srunx.sync.rsync import RsyncResult
from tests.conftest import append_user_config

runner = CliRunner()


@pytest.fixture
def project(tmp_path: Path, monkeypatch) -> Path:
    append_user_config('[clusters.gpu]\ntransport = "ssh"\nhost = "gpu-login"\n')
    root = tmp_path / "proj"
    (root / ".srunx").mkdir(parents=True)
    (root / ".git").mkdir()
    (root / ".srunx" / "config.toml").write_text(
        'name = "proj"\n[clusters.gpu]\nremote_dir = "/r/proj"\n'
    )
    clear_settings_cache()
    monkeypatch.chdir(root)
    return root


@pytest.fixture
def fake_rsync(monkeypatch) -> MagicMock:
    client = MagicMock()
    client.push.return_value = RsyncResult(
        0, "", "", gitignored=[".env", "build/", ".venv/"]
    )
    client.pull.return_value = RsyncResult(0, "", "")
    monkeypatch.setattr(
        "srunx.sync.mount_helpers.build_rsync_client", lambda _profile: client
    )
    monkeypatch.setattr(
        "srunx.sync.mount_helpers.snapshot_local", lambda *a, **k: ["x"]
    )
    monkeypatch.setattr("srunx.sync.mount_helpers.record_upload", MagicMock())
    return client


class TestSyncGitignore:
    def test_push_uses_the_mounts_setting_and_reports_skipped_paths(
        self, project, fake_rsync
    ):
        r = runner.invoke(app, ["cluster", "sync", "gpu", "--yes"])
        assert r.exit_code == 0, r.output
        assert fake_rsync.push.call_args.kwargs["gitignore"] is True
        assert "Skipped 3 git-ignored path(s) (.env, build/, .venv/)" in r.output
        assert "gitignore = false" in r.output

    def test_dry_run_reports_skipped_paths_too(self, project, fake_rsync):
        r = runner.invoke(app, ["cluster", "sync", "gpu", "--dry-run"])
        assert r.exit_code == 0, r.output
        assert fake_rsync.push.call_args.kwargs["dry_run"] is True
        assert "Skipped 3 git-ignored path(s)" in r.output

    def test_opt_out_passes_false(self, project, fake_rsync):
        append_user_config("[sync]\ngitignore = false\n")
        fake_rsync.push.return_value = RsyncResult(0, "", "")
        r = runner.invoke(app, ["cluster", "sync", "gpu", "--yes"])
        assert r.exit_code == 0, r.output
        assert fake_rsync.push.call_args.kwargs["gitignore"] is False
        assert "git-ignored" not in r.output

    def test_pull_protects_local_ignored_paths(self, project, fake_rsync):
        """A pull mirror must not delete local .env / data that never left."""
        r = runner.invoke(app, ["cluster", "sync", "gpu", "--pull", "--delete"])
        assert r.exit_code == 0, r.output
        assert fake_rsync.pull.call_args.kwargs["gitignore"] is True
        assert "git-ignored" not in r.output

    def test_summary_says_older_copies_stay(self, project, fake_rsync):
        r = runner.invoke(app, ["cluster", "sync", "gpu", "--yes"])
        assert "by hand" in r.output

    def test_root_ignored_mount_is_reported(self, project, fake_rsync, monkeypatch):
        fake_rsync.push.return_value = RsyncResult(0, "", "")
        monkeypatch.setattr("srunx.sync.gitignore.root_is_ignored", lambda root: True)
        r = runner.invoke(app, ["cluster", "sync", "gpu", "--yes"])
        assert r.exit_code == 0, r.output
        assert "root is itself git-ignored" in " ".join(r.output.split())

    def test_root_check_skipped_when_opted_out(self, project, fake_rsync, monkeypatch):
        append_user_config("[sync]\ngitignore = false\n")
        fake_rsync.push.return_value = RsyncResult(0, "", "")
        called = MagicMock(return_value=True)
        monkeypatch.setattr("srunx.sync.gitignore.root_is_ignored", called)
        r = runner.invoke(app, ["cluster", "sync", "gpu", "--yes"])
        assert r.exit_code == 0, r.output
        called.assert_not_called()

    def test_git_failure_fails_the_sync(self, project, fake_rsync):
        from srunx.sync.gitignore import GitIgnoreError

        fake_rsync.push.side_effect = GitIgnoreError("Could not list git-ignored")
        r = runner.invoke(app, ["cluster", "sync", "gpu", "--yes"])
        assert r.exit_code == 1
        assert "Could not list git-ignored" in r.output
