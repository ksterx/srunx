"""Tests for :mod:`srunx.sync.service`.

Covers the service layer that ties dirty-tree detection, locking, and
the underlying rsync helper into a single ``ensure_mount_synced`` call
that the CLI consumes. We mock both ``sync_mount_by_name`` (rsync) and
``is_dirty_git_worktree`` (git) so the tests stay deterministic and
don't fight the repo-wide autouse ``subprocess.run`` patch in
``tests/conftest.py``. The git inspector itself is exercised by
``ensure_mount_synced``'s integration tests via the ``warn_dirty`` /
``require_clean`` paths.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest

from srunx.common.config import SyncDefaults
from srunx.ssh.core.config import MountConfig, ServerProfile
from srunx.sync.service import SyncAbortedError, ensure_mount_synced


@pytest.fixture(autouse=True)
def isolated_config_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "xdg"))


def _profile(tmp_path: Path, mount_local: Path) -> ServerProfile:
    key = tmp_path / "id_rsa"
    key.write_text("dummy")
    return ServerProfile(
        hostname="h",
        username="u",
        key_filename=str(key),
        mounts=(MountConfig(name="ml", local=str(mount_local), remote="/r/ml"),),
    )


class TestEnsureMountSynced:
    """Pre-#137-part-4 behaviours: dirty-tree handling, lock + rsync wiring.

    These tests deliberately set ``owner_check=False`` because the
    owner-marker subsystem has its own test class
    (:class:`TestOwnerMarkerIntegration`) below — keeping the two
    concerns separate makes the dirty-tree / rsync assertions easier
    to read.
    """

    def test_happy_path_invokes_rsync(self, tmp_path: Path) -> None:
        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)
        config = SyncDefaults(owner_check=False)

        with (
            patch("srunx.sync.service.sync_mount_by_name") as fake_rsync,
            patch(
                "srunx.sync.service.is_dirty_git_worktree",
                return_value=(False, ""),
            ),
        ):
            outcome = ensure_mount_synced(
                profile_name="alice",
                assume_yes=True,
                profile=profile,
                mount=profile.mounts[0],
                config=config,
            )

        # Auto-sync calls rsync with delete=False (Codex blocker #4):
        # mount-resident outputs/checkpoints must survive a sync.
        # ``verbose=False`` is the default surfaced by the CLI when the
        # user did not pass ``--verbose`` (#137 part 3).
        fake_rsync.assert_called_once_with(
            profile, "ml", delete=False, verbose=False, record_manifest=False
        )
        assert outcome.performed is True
        assert outcome.warnings == ()

    def test_dirty_warn_does_not_block(self, tmp_path: Path) -> None:
        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)
        config = SyncDefaults(warn_dirty=True, require_clean=False, owner_check=False)

        with (
            patch("srunx.sync.service.sync_mount_by_name"),
            patch(
                "srunx.sync.service.is_dirty_git_worktree",
                return_value=(True, "?? untracked.txt"),
            ),
        ):
            outcome = ensure_mount_synced(
                profile_name="alice",
                assume_yes=True,
                profile=profile,
                mount=profile.mounts[0],
                config=config,
            )

        # Sync should still happen, but the warning surfaces back to
        # the caller so the CLI can echo it.
        assert outcome.performed is True
        assert any("uncommitted changes" in w for w in outcome.warnings)

    def test_dirty_with_require_clean_aborts(self, tmp_path: Path) -> None:
        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)
        config = SyncDefaults(warn_dirty=False, require_clean=True, owner_check=False)

        with (
            patch("srunx.sync.service.sync_mount_by_name") as fake_rsync,
            patch(
                "srunx.sync.service.is_dirty_git_worktree",
                return_value=(True, "?? untracked.txt"),
            ),
        ):
            with pytest.raises(SyncAbortedError, match="uncommitted changes"):
                ensure_mount_synced(
                    profile_name="alice",
                    assume_yes=True,
                    profile=profile,
                    mount=profile.mounts[0],
                    config=config,
                )

        # rsync must NOT have been invoked when require_clean fires.
        fake_rsync.assert_not_called()

    def test_clean_repo_no_warning(self, tmp_path: Path) -> None:
        """A clean tree produces no warning even when ``warn_dirty=True``."""
        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)
        config = SyncDefaults(warn_dirty=True, owner_check=False)

        with (
            patch("srunx.sync.service.sync_mount_by_name"),
            patch(
                "srunx.sync.service.is_dirty_git_worktree",
                return_value=(False, ""),
            ),
        ):
            outcome = ensure_mount_synced(
                profile_name="alice",
                assume_yes=True,
                profile=profile,
                mount=profile.mounts[0],
                config=config,
            )

        assert outcome.warnings == ()

    def test_rsync_failure_propagates(self, tmp_path: Path) -> None:
        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)

        def _boom(
            _profile: ServerProfile,
            _name: str,
            *,
            delete: bool = False,
            verbose: bool = False,
            record_manifest: bool = True,
        ) -> str:
            raise RuntimeError("rsync exited 23: permission denied")

        with (
            patch("srunx.sync.service.sync_mount_by_name", side_effect=_boom),
            patch(
                "srunx.sync.service.is_dirty_git_worktree",
                return_value=(False, ""),
            ),
        ):
            with pytest.raises(RuntimeError, match="permission denied"):
                ensure_mount_synced(
                    profile_name="alice",
                    assume_yes=True,
                    profile=profile,
                    mount=profile.mounts[0],
                    config=SyncDefaults(owner_check=False),
                )


class TestMountSyncSessionOnLocked:
    """``on_locked`` runs once the lock is held, before rsync; its release
    runs before the lock is released, on success and on rsync failure."""

    @staticmethod
    def _lock_free() -> bool:
        from srunx.sync.lock import SyncLockTimeoutError, acquire_sync_lock

        try:
            with acquire_sync_lock("p", "ml", timeout=0.05):
                return True
        except SyncLockTimeoutError:
            return False

    @pytest.mark.parametrize("rsync_fails", [False, True])
    def test_claim_spans_the_lock(self, tmp_path: Path, rsync_fails: bool) -> None:
        from srunx.sync.service import mount_sync_session

        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)
        events: list[tuple[str, bool]] = []

        def on_locked():
            events.append(("claimed", self._lock_free()))

            def release() -> None:
                events.append(("released", self._lock_free()))

            return release

        def rsync(*_a: object, **_kw: object) -> None:
            events.append(("rsync", self._lock_free()))
            if rsync_fails:
                raise RuntimeError("rsync exited 23")

        with (
            patch("srunx.sync.service.sync_mount_by_name", side_effect=rsync),
            patch("srunx.sync.service.build_rsync_client"),
            patch("srunx.sync.service.snapshot_local"),
            patch("srunx.sync.service.record_upload"),
        ):
            session = mount_sync_session(
                profile_name="p",
                profile=profile,
                mount=profile.mounts[0],
                config=SyncDefaults(owner_check=False, warn_dirty=False),
                sync_required=True,
                assume_yes=True,
                on_locked=on_locked,
            )
            if rsync_fails:
                with pytest.raises(RuntimeError), session:
                    pass
            else:
                with session:
                    events.append(("body", self._lock_free()))

        expected = [("claimed", False), ("rsync", False)]
        if not rsync_fails:
            expected.append(("body", False))
        assert events == [*expected, ("released", False)]
        assert self._lock_free()


class TestGitignoreNotice:
    """REQ-8 (#266): auto-sync names skipped git-ignored paths once per target."""

    def _sync(self, profile: ServerProfile, mount: MountConfig, name: str = "p"):
        from srunx.sync.service import mount_sync_session

        with (
            patch("srunx.sync.service.sync_mount_by_name"),
            patch("srunx.sync.service.build_rsync_client"),
            patch("srunx.sync.service.snapshot_local"),
            patch("srunx.sync.service.record_upload"),
            mount_sync_session(
                profile_name=name,
                profile=profile,
                mount=mount,
                config=SyncDefaults(owner_check=False, warn_dirty=False),
                sync_required=True,
                assume_yes=True,
            ) as outcome,
        ):
            return outcome

    def test_shown_once_per_target(self, tmp_path: Path) -> None:
        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)
        mount = profile.mounts[0]

        with patch(
            "srunx.sync.gitignore.ignored_paths", return_value=[".env", "venv/"]
        ) as ignored:
            first = self._sync(profile, mount)
            second = self._sync(profile, mount)
            other_cluster = self._sync(profile, mount, name="q")

        (notice,) = first.warnings
        assert "Skipped 2 git-ignored path(s) (.env, venv/)" in notice
        assert "'ml'" in notice
        assert second.warnings == ()
        assert len(other_cluster.warnings) == 1
        # git is not asked again once the target has had its notice.
        assert ignored.call_count == 2

    def test_nothing_skipped_leaves_the_notice_for_later(self, tmp_path: Path) -> None:
        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)
        mount = profile.mounts[0]

        with patch("srunx.sync.gitignore.ignored_paths", return_value=[]):
            assert self._sync(profile, mount).warnings == ()
        with patch("srunx.sync.gitignore.ignored_paths", return_value=[".env"]):
            assert len(self._sync(profile, mount).warnings) == 1

    def test_opted_out_mount_never_asks_git(self, tmp_path: Path) -> None:
        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)
        mount = profile.mounts[0].model_copy(update={"gitignore": False})

        with patch("srunx.sync.gitignore.ignored_paths") as ignored:
            assert self._sync(profile, mount).warnings == ()
        ignored.assert_not_called()

    def test_a_notice_failure_does_not_fail_the_sync(self, tmp_path: Path) -> None:
        from srunx.sync.gitignore import GitIgnoreError

        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)

        with patch(
            "srunx.sync.gitignore.ignored_paths", side_effect=GitIgnoreError("boom")
        ):
            outcome = self._sync(profile, profile.mounts[0])
        assert outcome.performed is True
        assert outcome.warnings == ()

    def test_root_ignored_mount_is_explained_once(self, tmp_path: Path) -> None:
        mount_local = tmp_path / "ml"
        mount_local.mkdir()
        profile = _profile(tmp_path, mount_local)
        mount = profile.mounts[0]

        with (
            patch("srunx.sync.gitignore.ignored_paths", return_value=[]),
            patch("srunx.sync.gitignore.root_is_ignored", return_value=True),
        ):
            first = self._sync(profile, mount)
            second = self._sync(profile, mount)
        (notice,) = first.warnings
        assert "root is itself git-ignored" in notice
        assert second.warnings == ()
