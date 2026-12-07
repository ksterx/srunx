"""Tests for srunx.sync.mount_helpers: the git-ignore filter on mount pushes (#266).

The inventory that becomes the upload record and the push itself must use the
same filter, and the record's exclude fingerprint must not change just because
a new ignored file appeared.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

from srunx.ssh.core.config import MountConfig, ServerProfile
from srunx.sync import manifest as M
from srunx.sync.gitignore import GITIGNORE_FILTER_MARKER
from srunx.sync.mount_helpers import record_upload, snapshot_local, sync_mount_by_name
from srunx.sync.rsync import RsyncResult
from tests.sync.conftest import tree


def _profile(mount: MountConfig) -> ServerProfile:
    return ServerProfile(hostname="h", username="u", key_filename="", mounts=(mount,))


class TestSyncMountByNameGitignore:
    def test_push_gets_the_mounts_setting(self, tmp_path: Path):
        for setting in (True, False):
            mount = MountConfig(
                name="m", local=str(tmp_path), remote="/r/m", gitignore=setting
            )
            client = MagicMock()
            client.push.return_value = RsyncResult(0, "", "")
            with patch(
                "srunx.sync.mount_helpers.build_rsync_client", return_value=client
            ):
                sync_mount_by_name(_profile(mount), "m", record_manifest=False)
            assert client.push.call_args.kwargs["gitignore"] is setting

    def test_inventory_gets_the_mounts_setting(self, tmp_path: Path):
        mount = MountConfig(name="m", local=str(tmp_path), remote="/r/m")
        client = MagicMock()
        client.list_local_files.return_value = ["a.py"]
        assert snapshot_local(client, mount) == ["a.py"]
        assert client.list_local_files.call_args.kwargs["gitignore"] is True


class TestManifestFingerprintGitignore:
    def _client_with_remote(self, local_rsync) -> dict[str, str]:
        store: dict[str, str] = {}
        local_rsync.read_remote_file = lambda p, **kw: store.get(p)
        local_rsync.write_remote_file = lambda p, c, **kw: store.__setitem__(p, c)
        return store

    def test_fingerprint_records_a_stable_marker(
        self, tmp_path, make_repo, local_rsync
    ):
        repo = make_repo(tmp_path / "r", [".env", "code.py"], ".env\n*.log\n")
        mount = MountConfig(name="m", local=str(repo), remote="/r/m")
        self._client_with_remote(local_rsync)

        before = snapshot_local(local_rsync, mount)
        assert before is not None and ".env" not in before
        record_upload(local_rsync, mount, before=before)

        recorded = M.read(local_rsync, mount)
        assert recorded is not None
        expected = M.exclude_fingerprint(
            [*local_rsync.exclude_patterns, GITIGNORE_FILTER_MARKER]
        )
        assert recorded.exclude_fingerprint == expected
        assert recorded.paths == frozenset(before)

        # A newly ignored file is not a filter change: stale detection keeps
        # its answer instead of resetting to "unknown".
        (repo / "run.log").write_text("x\n")
        (repo / "code.py").unlink()
        current = M.local_inventory(local_rsync, str(repo), gitignore=True)
        report = M.find_stale(
            recorded, current, local_rsync.effective_excludes(gitignore=True)
        )
        assert report.known is True
        assert report.paths == ["code.py"]

    def test_turning_the_filter_on_counts_as_a_filter_change(
        self, tmp_path, make_repo, local_rsync
    ):
        repo = make_repo(tmp_path / "r", [".env", "code.py"], ".env\n")
        off = MountConfig(name="m", local=str(repo), remote="/r/m", gitignore=False)
        self._client_with_remote(local_rsync)
        record_upload(local_rsync, off, before=snapshot_local(local_rsync, off))
        recorded = M.read(local_rsync, off)

        report = M.find_stale(
            recorded,
            M.local_inventory(local_rsync, str(repo), gitignore=True),
            local_rsync.effective_excludes(gitignore=True),
        )
        # ``.env`` vanished from the inventory because of the filter, not
        # because it is stale; the report must not name it.
        assert report.known is False

    def test_record_matches_what_the_push_sent(self, tmp_path, make_repo, local_rsync):
        repo = make_repo(
            tmp_path / "r",
            [".env", "code.py", "venv/bin/python", "keep.log"],
            ".env\nvenv/\n*.log\n",
            tracked=["keep.log"],
        )
        mount = MountConfig(name="m", local=str(repo), remote=str(tmp_path / "dst"))
        before = snapshot_local(local_rsync, mount)
        result = local_rsync.push(mount.local, mount.remote + "/", gitignore=True)
        assert result.success
        sent = {p for p in tree(tmp_path / "dst") if not p.endswith("/")}
        assert set(before or []) == sent
