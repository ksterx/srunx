"""Tests for srunx.mcp.tools.sync.

Both tools take an explicit ``cluster`` (an SSH cluster name — there is no
local-to-local sync and no implicit default cluster), an explicit ``project``
root (whose ``.srunx/config.toml`` defines the mounts) plus ``mount``, which is
the *only* way to name what is synced: the former free-form ``local_path`` /
``remote_path`` pair was removed so an agent cannot push an arbitrary source to
an arbitrary destination.

Properties covered: deletion is opt-in and capped, itemize is always requested
so the response can report exactly what moved, the per-mount sync lock is held
across a transfer — and ``inspect_mount`` reports cluster-only files while
holding no lock and changing nothing.
"""

import inspect
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from srunx.mcp.tools.sync import (
    DEFAULT_MAX_DELETE,
    _parse_itemized,
    inspect_mount,
    sync_files,
)

PROJECT = ""


@pytest.fixture(autouse=True)
def _project(tmp_path: Path) -> None:
    """A real project root (``use_project`` requires one) whose target is
    already approved, so the transfer tests exercise rsync wiring rather than
    the first-sync approval gate (covered in :class:`TestSyncApproval`)."""
    from srunx.common.config import clear_settings_cache
    from srunx.sync import approval

    global PROJECT
    root = tmp_path / "proj"
    (root / ".srunx").mkdir(parents=True)
    (root / ".srunx" / "config.toml").write_text('name = "proj"\n')
    clear_settings_cache()
    PROJECT = str(root)
    approval.approve("prod", "/remote/ml")


def _profile_with_mount(
    name: str = "ml",
    local: str = "/local/ml",
    remote: str = "/remote/ml",
    exclude_patterns: list[str] | None = None,
    gitignore: bool = True,
) -> MagicMock:
    """Build a profile mock exposing a single named mount."""
    mount = MagicMock()
    mount.name = name
    mount.local = local
    mount.remote = remote
    mount.exclude_patterns = exclude_patterns if exclude_patterns is not None else []
    mount.gitignore = gitignore

    profile = MagicMock()
    profile.mounts = [mount]
    return profile


def _rsync_returning(
    stdout: str = "",
    returncode: int = 0,
    stderr: str = "",
    exclude_patterns: list[str] | None = None,
    gitignored: list[str] | None = None,
) -> MagicMock:
    rsync = MagicMock()
    rsync.push.return_value = MagicMock(
        success=returncode == 0,
        returncode=returncode,
        stdout=stdout,
        stderr=stderr,
        gitignored=gitignored if gitignored is not None else [],
    )
    rsync.exclude_patterns = (
        exclude_patterns if exclude_patterns is not None else [".git/"]
    )
    return rsync


class TestParseItemized:
    """rsync ``-i`` output → (deleted paths, deletion count, transfer count).

    The flag block's width differs between rsync builds, so both widths are
    covered with output captured from real binaries. The count is returned
    separately from the path list so the list can be bounded while the count
    stays exact.
    """

    def test_max_paths_bounds_the_list_but_not_the_count(self):
        """An uncapped preview must not materialise every deletable path.

        ``sync_files`` reports a number and, above its reporting limit, no
        list at all — so retaining every path would allocate strings purely
        to throw them away.
        """
        stdout = "".join(f"*deleting f{i}.pt\n" for i in range(500))
        deleted, deleted_count, _ = _parse_itemized(stdout, max_paths=10)
        assert deleted_count == 500  # exact
        assert len(deleted) == 10  # bounded
        assert deleted[0] == "f0.pt"

    def test_max_paths_zero_collects_nothing(self):
        """What the mirror preflight uses: a count, with no path retained."""
        stdout = "".join(f"*deleting f{i}.pt\n" for i in range(1000))
        deleted, deleted_count, _ = _parse_itemized(stdout, max_paths=0)
        assert deleted_count == 1000
        assert deleted == []

    def test_removed_directory_counts_its_own_entry(self):
        """Verbatim openrsync output for deleting a dir holding two files.

        Two *files* produce four deletion lines, because each removed
        directory gets its own. That is rsync's unit and the unit
        ``--max-delete`` caps, which is why the response says
        ``entries_deleted`` rather than a file count.
        """
        stdout = (
            "*deleting old/sub/f2.txt\n"
            "*deleting old/sub/\n"
            "*deleting old/f1.txt\n"
            "*deleting old/\n"
        )
        deleted, deleted_count, transferred = _parse_itemized(stdout)
        assert deleted_count == 4
        assert len(deleted) == 4
        assert transferred == 0

    def test_whitespace_only_transfer_name_is_counted(self):
        """A file named only of spaces still moved data.

        ``split(None, 1)`` yields just the flag token here, so requiring a
        non-blank filename would drop the transfer from the count and break
        the exact-count contract.
        """
        deleted, _, transferred = _parse_itemized(">f+++++++    \n")
        assert deleted == []
        assert transferred == 1

    def test_gnu_rsync_11_char_flags(self):
        """GNU rsync 3.x: ``YXcstpoguax`` — 11 characters."""
        stdout = (
            "sending incremental file list\n"
            "*deleting   old/checkpoint.pt\n"
            "*deleting   old/\n"
            ">f+++++++++ data/new.csv\n"
            ">f.st...... train.py\n"
            "\n"
        )
        deleted, deleted_count, transferred = _parse_itemized(stdout)
        assert deleted == ["old/checkpoint.pt", "old/"]
        assert transferred == 2

    def test_openrsync_9_char_flags(self):
        """openrsync / rsync 2.6.9 (stock on macOS): ``YXcstpogz`` — 9 chars.

        Verbatim output from ``rsync -az -n -i --delete``. A fixed 11-offset
        parser matches none of these and reports zero transfers.
        """
        stdout = (
            "*deleting gone3.txt\n"
            "*deleting gone2.txt\n"
            "*deleting gone1.txt\n"
            ">f+++++++ a.txt\n"
        )
        deleted, deleted_count, transferred = _parse_itemized(stdout)
        assert deleted == ["gone3.txt", "gone2.txt", "gone1.txt"]
        assert transferred == 1

    def test_directory_entries_are_not_counted_as_files(self):
        """``cd+++++++++`` creates a directory — no file data moves."""
        deleted, deleted_count, transferred = _parse_itemized(
            "cd+++++++++ data/\n>f+++++++++ data/a.csv\n"
        )
        assert deleted == []
        assert transferred == 1

    def test_attribute_only_changes_are_not_transfers(self):
        """``.f...p.....`` fixed up permissions; contents already matched."""
        deleted, deleted_count, transferred = _parse_itemized(
            ".f...p..... train.py\n.d..t...... data/\n>f+++++++++ new.csv\n"
        )
        assert deleted == []
        assert transferred == 1

    def test_chatter_is_ignored(self):
        """Stats/summary lines must not be miscounted as transfers."""
        stdout = (
            "sending incremental file list\n"
            "\n"
            "sent 1,234 bytes  received 56 bytes  2,580.00 bytes/sec\n"
            "total size is 7,890  speedup is 6.11\n"
            "Deletions stopped due to --max-delete limit (2 skipped)\n"
        )
        assert _parse_itemized(stdout) == ([], 0, 0)

    def test_created_directory_chatter_is_not_a_transfer(self):
        """GNU rsync prints this when it builds the destination (--mkpath).

        ``created`` starts with ``c``, a real update type, so a parser that
        only checks the first character counts one phantom file on every
        first sync. The item-type check is what rejects it.
        """
        stdout = "created directory /remote/ml\n>f+++++++++ a.txt\n"
        deleted, deleted_count, transferred = _parse_itemized(stdout)
        assert deleted == []
        assert transferred == 1

    def test_only_transferred_regular_files_are_counted(self):
        """Symlinks, hard links and local creations move no file data.

        rsync marks them ``cL`` / ``hf`` / ``c*`` — ``c`` being a *local*
        creation and ``h`` a link — and omits them from its own "regular
        files transferred" statistic. Counting them would overstate
        ``files_transferred``: here only ``plain.txt`` was transferred.
        """
        stdout = (
            "cL+++++++++ link -> target\n"
            "hf+++++++++ hardlink\n"
            "cD+++++++++ dev\n"
            ">f+++++++++ plain.txt\n"
        )
        assert _parse_itemized(stdout) == ([], 0, 1)

    def test_sent_direction_is_counted(self):
        """``<f`` (sent) counts the same as ``>f`` (received)."""
        assert _parse_itemized("<f+++++++++ a.txt\n>f+++++++++ b.txt\n") == ([], 0, 2)

    def test_paths_with_spaces(self):
        deleted, deleted_count, transferred = _parse_itemized(
            ">f+++++++ my data/file one.csv\n*deleting old dir/file two.pt\n"
        )
        assert deleted == ["old dir/file two.pt"]
        assert transferred == 1

    def test_trailing_whitespace_in_name_is_preserved(self):
        """Stripping the line would corrupt a name that ends in a space."""
        deleted, deleted_count, _ = _parse_itemized("*deleting trailing space .pt \n")
        assert deleted == ["trailing space .pt "]

    def test_whitespace_only_name_is_still_counted(self):
        """Verbatim openrsync output for a destination file named ``'   '``.

        The deletion must be *counted* even if the name is only spaces: a
        missed deletion under-counts the preflight and lets a mirror through
        the cap that should have refused it.
        """
        deleted, deleted_count, _ = _parse_itemized(
            "*deleting trailing space .pt\n*deleting    \n>f+++++++ keep.txt\n"
        )
        assert len(deleted) == 2
        assert deleted[0] == "trailing space .pt"
        assert deleted[1].strip() == ""  # name preserved as whitespace

    def test_crlf_line_endings(self):
        deleted, deleted_count, transferred = _parse_itemized(
            "*deleting a.pt\r\n>f+++++++ b.txt\r\n"
        )
        assert deleted == ["a.pt"]
        assert transferred == 1

    def test_empty_output(self):
        assert _parse_itemized("") == ([], 0, 0)


class TestSyncFilesGuards:
    """Argument / profile / mount validation before any rsync runs."""

    def test_local_cluster_rejected(self):
        result = sync_files(cluster="local", project=PROJECT, mount="ml")
        assert result["success"] is False
        assert "not a configured SSH cluster" in result["error"]

    def test_empty_cluster_rejected(self):
        result = sync_files(cluster="   ", project=PROJECT, mount="ml")
        assert result["success"] is False
        assert "cluster name is required" in result["error"]

    def test_project_required(self):
        result = sync_files(cluster="prod", project="", mount="ml")
        assert result["success"] is False
        assert "project is required" in result["error"]

    def test_unknown_project_rejected(self, tmp_path):
        result = sync_files(
            cluster="prod", project=str(tmp_path / "nowhere"), mount="ml"
        )
        assert result["success"] is False
        assert "config.toml" in result["error"]

    def test_cluster_and_project_are_required_params(self):
        params = inspect.signature(sync_files).parameters
        assert params["cluster"].default is inspect.Parameter.empty
        assert params["project"].default is inspect.Parameter.empty

    def test_only_registered_mounts_can_be_named(self):
        """No free-form source/destination: ``mount`` is required and the
        former ``local_path`` / ``remote_path`` pair is gone, so an agent
        cannot push an arbitrary tree to an arbitrary remote path."""
        params = inspect.signature(sync_files).parameters
        assert "local_path" not in params
        assert "remote_path" not in params
        assert params["mount"].default is inspect.Parameter.empty

    @patch("srunx.ssh.core.config.ConfigManager")
    def test_negative_max_delete_rejected(self, mock_cm_cls):
        mock_cm_cls.return_value = MagicMock()
        result = sync_files(cluster="prod", project=PROJECT, mount="ml", max_delete=-1)
        assert result["success"] is False
        assert "max_delete" in result["error"]

    @patch("srunx.ssh.core.config.ConfigManager")
    def test_zero_max_delete_rejected_with_guidance(self, mock_cm_cls):
        """0 is ambiguous: rsync 2.6.x reads --max-delete=0 as *unlimited*.

        Rather than guess, point the caller at ``delete=False``.
        """
        mock_cm_cls.return_value = MagicMock()
        result = sync_files(cluster="prod", project=PROJECT, mount="ml", max_delete=0)
        assert result["success"] is False
        assert "max_delete must be >= 1" in result["error"]
        assert "delete=False" in result["error"]

    @patch("srunx.ssh.core.config.ConfigManager")
    def test_unknown_profile(self, mock_cm_cls):
        cm = MagicMock()
        cm.get_profile.return_value = None
        mock_cm_cls.return_value = cm

        result = sync_files(cluster="missing", project=PROJECT, mount="ml")
        assert result["success"] is False
        assert "missing" in result["error"]

    @patch("srunx.ssh.core.config.ConfigManager")
    def test_unknown_mount_name_lists_available(self, mock_cm_cls):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount(name="data")
        mock_cm_cls.return_value = cm

        result = sync_files(cluster="prod", project=PROJECT, mount="nope")
        assert result["success"] is False
        assert "nope" in result["error"]
        assert "data" in result["error"]  # available mounts surfaced

    def test_catches_exception(self):
        with patch(
            "srunx.ssh.core.config.ConfigManager",
            side_effect=RuntimeError("config broken"),
        ):
            result = sync_files(cluster="prod", project=PROJECT, mount="ml")
            assert result["success"] is False
            assert "config broken" in result["error"]


@patch("srunx.sync.mount_helpers.build_rsync_client")
@patch("srunx.ssh.core.config.ConfigManager")
class TestSyncFilesTransfer:
    """The rsync invocation and the reported result.

    The per-mount lock is exercised for real (pytest's autouse XDG isolation
    puts the lock file under a temp config dir), so these also prove the
    lock is acquirable and released rather than mocked away.
    """

    def test_delete_is_off_by_default(self, mock_cm_cls, mock_build):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount(exclude_patterns=["*.log"])
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning(">f+++++++++ train.py\n")
        mock_build.return_value = rsync

        result = sync_files(cluster="prod", project=PROJECT, mount="ml")

        assert result["success"] is True
        assert result["delete"] is False
        assert result["files_transferred"] == 1
        assert result["entries_deleted"] == 0
        assert result["deleted_paths"] == []

        rsync.push.assert_called_once_with(
            "/local/ml",
            "/remote/ml",
            delete=False,
            dry_run=False,
            itemize=True,
            # No cap is passed when nothing can be deleted anyway.
            max_delete=None,
            exclude_patterns=["*.log"],
            gitignore=True,
        )

    def test_delete_opt_in_preflights_then_pushes(self, mock_cm_cls, mock_build):
        """A mirror counts deletions in a dry run before touching the remote."""
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning("*deleting   stale.pt\n>f+++++++++ train.py\n")
        mock_build.return_value = rsync

        result = sync_files(cluster="prod", project=PROJECT, mount="ml", delete=True)

        assert result["success"] is True
        assert result["delete"] is True
        assert result["entries_deleted"] == 1
        assert result["deleted_paths"] == ["stale.pt"]
        assert result["files_transferred"] == 1

        assert rsync.push.call_count == 2
        preflight = rsync.push.call_args_list[0].kwargs
        assert preflight["delete"] is True
        assert preflight["dry_run"] is True  # counts only, changes nothing
        assert preflight["itemize"] is True
        # The preflight is capped as well, so it cannot enumerate (and buffer)
        # unbounded deletions before we get the chance to refuse them.
        assert preflight["max_delete"] == DEFAULT_MAX_DELETE

        real = rsync.push.call_args_list[1].kwargs
        assert real["delete"] is True
        assert real["dry_run"] is False
        assert real["max_delete"] == DEFAULT_MAX_DELETE  # backstop behind preflight

    def test_explicit_max_delete_forwarded(self, mock_cm_cls, mock_build):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        mock_build.return_value = _rsync_returning()

        sync_files(
            cluster="prod", project=PROJECT, mount="ml", delete=True, max_delete=3
        )

        assert mock_build.return_value.push.call_args.kwargs["max_delete"] == 3

    def test_dry_run_still_itemizes_and_reports(self, mock_cm_cls, mock_build):
        """A preview is only useful if it enumerates the deletions."""
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning("*deleting   a.pt\n*deleting   b.pt\n")
        mock_build.return_value = rsync

        result = sync_files(
            cluster="prod", project=PROJECT, mount="ml", dry_run=True, delete=True
        )

        assert result["success"] is True
        assert result["dry_run"] is True
        assert result["entries_deleted"] == 2
        assert result["deleted_paths"] == ["a.pt", "b.pt"]
        # One pass only: a preview needs no preflight, since it is one.
        rsync.push.assert_called_once()
        kwargs = rsync.push.call_args.kwargs
        assert kwargs["dry_run"] is True
        assert kwargs["itemize"] is True
        # Capping a preview would replace the requested list with an error.
        assert kwargs["max_delete"] is None

    def test_deleted_paths_are_not_truncated(self, mock_cm_cls, mock_build):
        """Every deletion is reported — a clipped list can't be reviewed."""
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        stdout = "".join(f"*deleting   ckpt/{i:04d}.pt\n" for i in range(80))
        mock_build.return_value = _rsync_returning(stdout)

        result = sync_files(cluster="prod", project=PROJECT, mount="ml", delete=True)

        assert result["entries_deleted"] == 80
        assert len(result["deleted_paths"]) == 80
        assert result["deleted_paths"][-1] == "ckpt/0079.pt"

    def test_preflight_refuses_before_touching_remote(self, mock_cm_cls, mock_build):
        """Over the cap → refuse, and never run the destructive push.

        This is why the preflight exists: rsync's own ``--max-delete`` deletes
        up to the cap and transfers before exiting 25, so a refusal based on it
        alone could not honestly claim the remote is untouched.
        """
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        stdout = "".join(f"*deleting ckpt/{i}.pt\n" for i in range(9))
        rsync = _rsync_returning(stdout)
        mock_build.return_value = rsync

        result = sync_files(
            cluster="prod", project=PROJECT, mount="ml", delete=True, max_delete=5
        )

        assert result["success"] is False
        assert "9 entries" in result["error"]
        assert "max_delete cap of 5" in result["error"]
        assert "Nothing was changed" in result["error"]
        assert "dry_run=True" in result["error"]
        # Exactly one call — the preflight. The real mirror never ran.
        rsync.push.assert_called_once()
        assert rsync.push.call_args.kwargs["dry_run"] is True

    def test_preflight_exit_25_refuses_without_enumerating(
        self, mock_cm_cls, mock_build
    ):
        """rsync stops counting at the cap and exits 25 — that IS the refusal.

        This is the path that keeps memory bounded: the preflight never has to
        buffer every deletable path just to decide it is too many.
        """
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning(returncode=25, stderr="del limit")
        mock_build.return_value = rsync

        result = sync_files(
            cluster="prod", project=PROJECT, mount="ml", delete=True, max_delete=5
        )

        assert result["success"] is False
        assert "more than 5 entries" in result["error"]
        assert "Nothing was changed" in result["error"]
        # Only the preflight ran; the destructive push never started.
        rsync.push.assert_called_once()
        assert rsync.push.call_args.kwargs["dry_run"] is True

    def test_preflight_failure_is_reported(self, mock_cm_cls, mock_build):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning(returncode=23, stderr="permission denied")
        mock_build.return_value = rsync

        result = sync_files(cluster="prod", project=PROJECT, mount="ml", delete=True)

        assert result["success"] is False
        assert "preflight failed" in result["error"]
        assert "permission denied" in result["error"]
        assert "Nothing was changed" in result["error"]
        rsync.push.assert_called_once()

    def test_cap_hit_after_preflight_does_not_claim_no_change(
        self, mock_cm_cls, mock_build
    ):
        """Remote changed between preflight and push → say so honestly.

        rsync exit 25 on the real push means deletions and transfers may
        already have happened, so this must NOT report "nothing changed".
        """
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = MagicMock()
        rsync.push.side_effect = [
            # Preflight: within the cap, so the mirror proceeds.
            MagicMock(success=True, returncode=0, stdout="*deleting a.pt\n", stderr=""),
            # Real push: the cap trips anyway.
            MagicMock(success=False, returncode=25, stdout="", stderr="del limit"),
        ]
        mock_build.return_value = rsync

        result = sync_files(
            cluster="prod", project=PROJECT, mount="ml", delete=True, max_delete=5
        )

        assert result["success"] is False
        assert "Nothing was changed" not in result["error"]
        assert "may already have been deleted" in result["error"]
        assert rsync.push.call_count == 2

    def test_huge_deletion_list_is_omitted_not_clipped(self, mock_cm_cls, mock_build):
        """Past the reporting limit: exact count, explicit omission, no clip."""
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        stdout = "".join(f"*deleting ckpt/{i}.pt\n" for i in range(1500))
        mock_build.return_value = _rsync_returning(stdout)

        result = sync_files(
            cluster="prod", project=PROJECT, mount="ml", dry_run=True, delete=True
        )

        assert result["success"] is True
        assert result["entries_deleted"] == 1500
        assert result["deleted_paths"] == []
        assert result["deleted_paths_omitted"] is True

    def test_generic_rsync_failure_surfaces_stderr(self, mock_cm_cls, mock_build):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        mock_build.return_value = _rsync_returning(
            returncode=23, stderr="permission denied"
        )

        result = sync_files(cluster="prod", project=PROJECT, mount="ml")
        assert result["success"] is False
        assert "exit 23" in result["error"]
        assert "permission denied" in result["error"]

    def test_lock_timeout_is_reported(self, mock_cm_cls, mock_build):
        """A mount already being synced elsewhere fails cleanly, no rsync."""
        from srunx.sync.lock import SyncLockTimeoutError

        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning()
        mock_build.return_value = rsync

        from pathlib import Path

        with patch(
            "srunx.sync.lock.acquire_sync_lock",
            side_effect=SyncLockTimeoutError(Path("/tmp/ml.lock"), 120.0),
        ):
            result = sync_files(cluster="prod", project=PROJECT, mount="ml")

        assert result["success"] is False
        assert "sync lock" in result["error"]
        rsync.push.assert_not_called()


@patch("srunx.sync.mount_helpers.build_rsync_client")
@patch("srunx.ssh.core.config.ConfigManager")
class TestInspectMount:
    """The read-only counterpart to ``sync_files``.

    It exists because an additive sync leaves cluster-only files in place, and
    ``sync_files`` cannot report them: with ``delete=False`` rsync is never asked
    about deletions, so its result says nothing about what is stale. Asking via
    ``delete=True`` is a preview and harmless, but the ``delete`` argument has to
    be documented as destructive — so an agent reading that avoids it, and the
    safe inspection with it. Hence a separate tool.
    """

    def test_is_read_only(self, mock_cm_cls, mock_build):
        """A dry run with --delete: reports deletions, performs none."""
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount(exclude_patterns=["*.log"])
        mock_cm_cls.return_value = cm
        mock_build.return_value = _rsync_returning("*deleting stale.py\n")

        result = inspect_mount(cluster="prod", project=PROJECT, mount="ml")

        assert result["success"] is True
        kwargs = mock_build.return_value.push.call_args.kwargs
        assert kwargs["dry_run"] is True
        assert kwargs["delete"] is True  # asks about deletions...
        assert kwargs["itemize"] is True
        # ...and passes no cap: a cap bounds a real mirror's damage, and capping
        # an inspection would replace the requested list with an error.
        assert "max_delete" not in kwargs or kwargs["max_delete"] is None
        assert kwargs["exclude_patterns"] == ["*.log"]

    def test_reports_cluster_only_paths(self, mock_cm_cls, mock_build):
        """The answer to "what did I delete locally that is still up there?"."""
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        mock_build.return_value = _rsync_returning(
            "*deleting old_train.py\n*deleting ckpt/500.pt\n>f+++++++ train.py\n"
        )

        result = inspect_mount(cluster="prod", project=PROJECT, mount="ml")

        assert result["mirror_delete_candidates"] == 2
        assert result["mirror_delete_candidate_paths"] == [
            "old_train.py",
            "ckpt/500.pt",
        ]
        assert result["mirror_delete_candidate_paths_omitted"] is False
        assert result["files_would_transfer"] == 1

    def test_reports_effective_excludes(self, mock_cm_cls, mock_build):
        """Excluded paths are invisible here *and* safe from a mirror.

        Without the list, an absent candidate is ambiguous: in sync, or merely
        excluded?
        """
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning()
        rsync.effective_excludes.return_value = [".git/", "*.pyc", "data/"]
        mock_build.return_value = rsync

        result = inspect_mount(cluster="prod", project=PROJECT, mount="ml")
        assert result["effective_exclude_patterns"] == [".git/", "*.pyc", "data/"]

    def test_effective_excludes_include_the_mount_patterns(
        self, mock_cm_cls, mock_build
    ):
        """The merged view, not the client attribute.

        Per-call patterns are applied for the invocation without being stored,
        so ``rsync.exclude_patterns`` omits exactly the mount-level patterns the
        user configured — the ones most likely to explain a missing candidate.
        Reporting those would make an excluded path read as "in sync".
        """
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount(
            exclude_patterns=["data/raw/", "*.h5"]
        )
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning()
        mock_build.return_value = rsync

        inspect_mount(cluster="prod", project=PROJECT, mount="ml")

        rsync.effective_excludes.assert_called_once_with(
            ["data/raw/", "*.h5"], gitignore=True
        )

    def test_takes_no_lock(self, mock_cm_cls, mock_build):
        """Reading should not queue behind a running sync, or time out on one."""
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        mock_build.return_value = _rsync_returning()

        with patch("srunx.sync.lock.acquire_sync_lock") as mock_lock:
            result = inspect_mount(cluster="prod", project=PROJECT, mount="ml")

        assert result["success"] is True
        mock_lock.assert_not_called()

    def test_large_candidate_list_is_omitted_not_shortened(
        self, mock_cm_cls, mock_build
    ):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        stdout = "".join(f"*deleting f{i}.pt\n" for i in range(50))
        mock_build.return_value = _rsync_returning(stdout)

        result = inspect_mount(
            cluster="prod", project=PROJECT, mount="ml", max_paths=10
        )

        assert result["mirror_delete_candidates"] == 50  # exact
        assert result["mirror_delete_candidate_paths"] == []
        assert result["mirror_delete_candidate_paths_omitted"] is True

    def test_negative_max_paths_rejected(self, mock_cm_cls, mock_build):
        mock_cm_cls.return_value = MagicMock()
        result = inspect_mount(
            cluster="prod", project=PROJECT, mount="ml", max_paths=-1
        )
        assert result["success"] is False
        assert "max_paths" in result["error"]

    def test_missing_destination_explains_itself(self, mock_cm_cls, mock_build):
        """rsync cannot diff against a destination that does not exist yet."""
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        mock_build.return_value = _rsync_returning(
            returncode=23, stderr="No such file or directory"
        )

        result = inspect_mount(cluster="prod", project=PROJECT, mount="ml")

        assert result["success"] is False
        assert "nothing to inspect" in result["error"]
        assert "delete=False" in result["error"]

    def test_rejects_local_cluster(self, mock_cm_cls, mock_build):
        mock_cm_cls.return_value.get_profile.return_value = None
        result = inspect_mount(cluster="local", project=PROJECT, mount="ml")
        assert result["success"] is False
        assert "not a configured SSH cluster" in result["error"]

    def test_unknown_mount_lists_available(self, mock_cm_cls, mock_build):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount(name="data")
        mock_cm_cls.return_value = cm

        result = inspect_mount(cluster="prod", project=PROJECT, mount="nope")
        assert result["success"] is False
        assert "nope" in result["error"]
        assert "data" in result["error"]


@patch("srunx.sync.mount_helpers.build_rsync_client")
@patch("srunx.ssh.core.config.ConfigManager")
class TestInspectMountStaleUploads:
    """The narrowed answer: what srunx uploaded that is now gone locally.

    The full candidate list mixes job output with stale code, and no exclude
    list has to be complete for the narrowed set to be right — an artifact was
    never uploaded, so it cannot be in the record.
    """

    def _profile(self, mock_cm_cls):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm

    def test_reports_only_what_was_uploaded_and_is_gone(self, mock_cm_cls, mock_build):
        self._profile(mock_cm_cls)
        rsync = _rsync_returning(
            "*deleting dist/5189188/submission.zip\n*deleting tools/probe.py\n"
        )
        mock_build.return_value = rsync

        from srunx.sync import manifest as M

        recorded = M.SyncManifest(
            paths=frozenset({"train.py", "tools/probe.py"}),
            exclude_fingerprint=M.exclude_fingerprint(["x"]),
        )
        with (
            patch.object(M, "read", return_value=recorded),
            patch.object(M, "local_inventory", return_value=["train.py"]),
        ):
            rsync.effective_excludes.return_value = ["x"]
            result = inspect_mount(cluster="prod", project=PROJECT, mount="ml")

        # The raw candidates still show everything...
        assert result["mirror_delete_candidates"] == 2
        # ...while the narrowed set excludes the job artifact.
        assert result["stale_uploads_known"] is True
        assert result["stale_upload_paths"] == ["tools/probe.py"]
        assert result["stale_upload_paths_omitted"] is False

    def test_unknown_is_not_reported_as_clean(self, mock_cm_cls, mock_build):
        """No record yet must not read as "nothing is stale"."""
        self._profile(mock_cm_cls)
        rsync = _rsync_returning("*deleting something.py\n")
        mock_build.return_value = rsync

        from srunx.sync import manifest as M

        with (
            patch.object(M, "read", return_value=None),
            patch.object(M, "local_inventory", return_value=[]),
        ):
            result = inspect_mount(cluster="prod", project=PROJECT, mount="ml")

        assert result["stale_uploads_known"] is False
        assert result["stale_uploads"] == 0
        assert "no manifest" in result["stale_uploads_unknown_reason"]

    def test_unreadable_record_degrades_instead_of_failing(
        self, mock_cm_cls, mock_build
    ):
        """The inspection still reports what it can; only the narrowed set is
        unavailable."""
        self._profile(mock_cm_cls)
        mock_build.return_value = _rsync_returning("*deleting a.py\n")

        from srunx.sync import manifest as M

        with patch.object(
            M, "read", side_effect=M.ManifestUnavailable("corrupt record")
        ):
            result = inspect_mount(cluster="prod", project=PROJECT, mount="ml")

        assert result["success"] is True  # not a hard failure
        assert result["mirror_delete_candidates"] == 1
        assert result["stale_uploads_known"] is False
        assert "corrupt record" in result["stale_uploads_unknown_reason"]

    def test_large_stale_list_is_omitted_with_a_flag(self, mock_cm_cls, mock_build):
        """Matches the mirror-candidate contract. A silently shortened list
        would be presented as the complete set."""
        self._profile(mock_cm_cls)
        many = [f"tools/f{i}.py" for i in range(20)]
        # All 20 are still on the cluster, so all 20 survive the intersection.
        rsync = _rsync_returning("".join(f"*deleting {p}\n" for p in many))
        mock_build.return_value = rsync

        from srunx.sync import manifest as M

        recorded = M.SyncManifest(
            paths=frozenset(many), exclude_fingerprint=M.exclude_fingerprint(["x"])
        )
        with (
            patch.object(M, "read", return_value=recorded),
            patch.object(M, "local_inventory", return_value=[]),
        ):
            rsync.effective_excludes.return_value = ["x"]
            result = inspect_mount(
                cluster="prod", project=PROJECT, mount="ml", max_paths=5
            )

        assert result["stale_uploads"] == 20  # exact
        assert result["stale_upload_paths"] == []
        assert result["stale_upload_paths_omitted"] is True

    def test_records_inside_the_sync_lock(self, mock_cm_cls, mock_build):
        """Recording after the lock releases lets an overlapping sync finish its
        push and then have its record overwritten by this one's older paths."""
        self._profile(mock_cm_cls)
        mock_build.return_value = _rsync_returning()

        order: list[str] = []

        import contextlib

        @contextlib.contextmanager
        def fake_lock(*a, **kw):
            order.append("lock")
            yield
            order.append("unlock")

        with (
            patch("srunx.sync.lock.acquire_sync_lock", fake_lock),
            patch(
                "srunx.sync.mount_helpers.record_upload",
                side_effect=lambda *a, **kw: order.append("record"),
            ),
        ):
            sync_files(cluster="prod", project=PROJECT, mount="ml")

        assert order == ["lock", "record", "unlock"]

    def test_mirror_flag_is_passed_through(self, mock_cm_cls, mock_build):
        """Additive accumulates, mirror replaces — passing the wrong one either
        erases the files that just became stale or reports deleted ones."""
        self._profile(mock_cm_cls)
        mock_build.return_value = _rsync_returning()

        with patch("srunx.sync.mount_helpers.record_upload") as rec:
            sync_files(cluster="prod", project=PROJECT, mount="ml")
            assert rec.call_args.kwargs["mirrored"] is False

        with patch("srunx.sync.mount_helpers.record_upload") as rec:
            sync_files(cluster="prod", project=PROJECT, mount="ml", delete=True)
            assert rec.call_args.kwargs["mirrored"] is True

    def test_stale_is_intersected_with_what_is_still_on_the_cluster(
        self, mock_cm_cls, mock_build
    ):
        """The record says what was uploaded, not what survived.

        A manual cleanup — or a mirror whose recording failed — leaves entries
        naming files that are gone. Reporting those contradicts the documented
        promise that this is a subset of the deletion candidates, and sends the
        caller looking for something that is not there.
        """
        self._profile(mock_cm_cls)
        # Only probe.py is still on the cluster; gone.py was removed by hand.
        rsync = _rsync_returning("*deleting tools/probe.py\n")
        mock_build.return_value = rsync

        from srunx.sync import manifest as M

        recorded = M.SyncManifest(
            paths=frozenset({"tools/probe.py", "tools/gone.py"}),
            exclude_fingerprint=M.exclude_fingerprint(["x"]),
        )
        with (
            patch.object(M, "read", return_value=recorded),
            patch.object(M, "local_inventory", return_value=[]),
        ):
            rsync.effective_excludes.return_value = ["x"]
            result = inspect_mount(cluster="prod", project=PROJECT, mount="ml")

        assert result["stale_upload_paths"] == ["tools/probe.py"]
        assert result["stale_uploads"] == 1


def _pull_rsync(stdout: str = "", returncode: int = 0, stderr: str = "") -> MagicMock:
    rsync = _rsync_returning(stdout, returncode, stderr)
    rsync.pull.return_value = rsync.push.return_value
    return rsync


@patch("srunx.sync.mount_helpers.build_rsync_client")
@patch("srunx.ssh.core.config.ConfigManager")
class TestSyncPull:
    """direction="pull": remote -> local (REQ-G3)."""

    def _setup(self, mock_cm_cls, mock_build, rsync=None):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount(exclude_patterns=["*.log"])
        mock_cm_cls.return_value = cm
        rsync = rsync or _pull_rsync(">f+++++++++ out/result.pt\n")
        mock_build.return_value = rsync
        return rsync

    def test_pull_calls_rsync_pull_not_push(self, mock_cm_cls, mock_build):
        rsync = self._setup(mock_cm_cls, mock_build)
        result = sync_files(
            cluster="prod", project=PROJECT, mount="ml", direction="pull"
        )
        assert result["success"] is True
        assert result["direction"] == "pull"
        assert result["files_transferred"] == 1
        rsync.push.assert_not_called()
        rsync.pull.assert_called_once_with(
            "/remote/ml/",
            "/local/ml",
            delete=False,
            dry_run=False,
            itemize=True,
            max_delete=None,
            exclude_patterns=["*.log"],
            gitignore=True,
        )

    def test_pull_never_needs_approval_or_writes_manifest(
        self, mock_cm_cls, mock_build
    ):
        from srunx.sync import approval

        # An unapproved remote: a push would be refused, a pull is not.
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount(remote="/remote/unseen")
        mock_cm_cls.return_value = cm
        mock_build.return_value = _pull_rsync()
        with (
            patch("srunx.sync.approval.ensure_approved") as ensure,
            patch("srunx.sync.mount_helpers.record_upload") as record,
            patch("srunx.sync.mount_helpers.snapshot_local") as snap,
        ):
            result = sync_files(
                cluster="prod", project=PROJECT, mount="ml", direction="pull"
            )
        assert result["success"] is True
        ensure.assert_not_called()
        record.assert_not_called()
        snap.assert_not_called()
        assert not approval.is_approved("prod", "/remote/unseen")

    def test_push_still_records_manifest(self, mock_cm_cls, mock_build):
        self._setup(mock_cm_cls, mock_build, _rsync_returning(">f+++++++++ a.py\n"))
        with (
            patch("srunx.sync.mount_helpers.record_upload") as record,
            patch("srunx.sync.mount_helpers.snapshot_local"),
        ):
            sync_files(cluster="prod", project=PROJECT, mount="ml")
        record.assert_called_once()

    def test_pull_dry_run(self, mock_cm_cls, mock_build):
        rsync = self._setup(mock_cm_cls, mock_build)
        result = sync_files(
            cluster="prod",
            project=PROJECT,
            mount="ml",
            direction="pull",
            dry_run=True,
        )
        assert result["dry_run"] is True
        assert rsync.pull.call_args.kwargs["dry_run"] is True

    def test_pull_delete_preflights_then_pulls(self, mock_cm_cls, mock_build):
        rsync = self._setup(
            mock_cm_cls,
            mock_build,
            _pull_rsync("*deleting   local-only.py\n>f+++++++++ out/r.pt\n"),
        )
        result = sync_files(
            cluster="prod",
            project=PROJECT,
            mount="ml",
            direction="pull",
            delete=True,
        )
        assert result["success"] is True
        assert result["entries_deleted"] == 1
        assert rsync.pull.call_count == 2
        pre = rsync.pull.call_args_list[0].kwargs
        assert (pre["delete"], pre["dry_run"], pre["itemize"]) == (True, True, True)
        assert pre["max_delete"] == DEFAULT_MAX_DELETE
        real = rsync.pull.call_args_list[1].kwargs
        assert real["dry_run"] is False and real["max_delete"] == DEFAULT_MAX_DELETE

    def test_pull_delete_refused_above_max_delete_leaves_local_untouched(
        self, mock_cm_cls, mock_build
    ):
        stdout = "".join(f"*deleting   f{i}.py\n" for i in range(5))
        rsync = self._setup(mock_cm_cls, mock_build, _pull_rsync(stdout))
        result = sync_files(
            cluster="prod",
            project=PROJECT,
            mount="ml",
            direction="pull",
            delete=True,
            max_delete=2,
        )
        assert result["success"] is False
        assert "Refused to mirror" in result["error"]
        # Only the dry-run preflight ran; nothing was pulled for real.
        assert rsync.pull.call_count == 1
        assert rsync.pull.call_args.kwargs["dry_run"] is True

    def test_pull_delete_refused_on_rsync_cap_exit(self, mock_cm_cls, mock_build):
        rsync = self._setup(mock_cm_cls, mock_build, _pull_rsync(returncode=25))
        result = sync_files(
            cluster="prod",
            project=PROJECT,
            mount="ml",
            direction="pull",
            delete=True,
            max_delete=2,
        )
        assert result["success"] is False
        assert "Refused to mirror" in result["error"]
        assert rsync.pull.call_count == 1

    def test_unknown_direction_is_rejected(self, mock_cm_cls, mock_build):
        rsync = self._setup(mock_cm_cls, mock_build)
        result = sync_files(
            cluster="prod", project=PROJECT, mount="ml", direction="sideways"
        )
        assert result["success"] is False
        assert "direction" in result["error"]
        rsync.pull.assert_not_called()
        rsync.push.assert_not_called()


@patch("srunx.sync.mount_helpers.build_rsync_client")
@patch("srunx.ssh.core.config.ConfigManager")
class TestSyncExtraExcludes:
    """exclude: extra per-call patterns on top of the mount's (REQ-G3)."""

    def _setup(self, mock_cm_cls, mock_build, rsync):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount(exclude_patterns=["*.log"])
        mock_cm_cls.return_value = cm
        mock_build.return_value = rsync
        return rsync

    def test_push_forwards_mount_plus_extra(self, mock_cm_cls, mock_build):
        rsync = self._setup(mock_cm_cls, mock_build, _rsync_returning())
        result = sync_files(
            cluster="prod",
            project=PROJECT,
            mount="ml",
            exclude=["data/", "*.log", "ckpt/"],
        )
        assert result["success"] is True
        assert rsync.push.call_args.kwargs["exclude_patterns"] == [
            "*.log",
            "data/",
            "ckpt/",
        ]

    def test_pull_forwards_mount_plus_extra(self, mock_cm_cls, mock_build):
        rsync = self._setup(mock_cm_cls, mock_build, _pull_rsync())
        sync_files(
            cluster="prod",
            project=PROJECT,
            mount="ml",
            direction="pull",
            exclude=["tmp/"],
        )
        assert rsync.pull.call_args.kwargs["exclude_patterns"] == ["*.log", "tmp/"]

    def test_preflight_uses_the_same_excludes(self, mock_cm_cls, mock_build):
        rsync = self._setup(mock_cm_cls, mock_build, _rsync_returning())
        sync_files(
            cluster="prod",
            project=PROJECT,
            mount="ml",
            delete=True,
            exclude=["keep/"],
        )
        # preflight and the real mirror: the loop below must not be vacuous
        assert rsync.push.call_count == 2
        for call in rsync.push.call_args_list:
            assert call.kwargs["exclude_patterns"] == ["*.log", "keep/"]

    @pytest.mark.parametrize("bad", ["", "   ", "a\nb"])
    def test_blank_or_multiline_pattern_rejected(self, mock_cm_cls, mock_build, bad):
        rsync = self._setup(mock_cm_cls, mock_build, _rsync_returning())
        result = sync_files(cluster="prod", project=PROJECT, mount="ml", exclude=[bad])
        assert result["success"] is False
        assert "exclude" in result["error"]
        rsync.push.assert_not_called()


@patch("srunx.sync.mount_helpers.build_rsync_client")
@patch("srunx.ssh.core.config.ConfigManager")
class TestSyncApproval:
    """The first real sync into a (cluster, remote) target needs approval."""

    def _setup(self, mock_cm_cls, mock_build, remote="/remote/new"):
        mock_cm_cls.return_value.get_profile.return_value = _profile_with_mount(
            remote=remote
        )
        rsync = _rsync_returning(">f+++++++++ a.py\n")
        mock_build.return_value = rsync
        return rsync

    def test_unapproved_target_refused_without_push(self, mock_cm_cls, mock_build):
        rsync = self._setup(mock_cm_cls, mock_build)
        with patch("sys.stdin.isatty", return_value=False):
            result = sync_files(cluster="prod", project=PROJECT, mount="ml")
        assert result["success"] is False
        assert "needs approval" in result["error"]
        rsync.push.assert_not_called()

    def test_approve_new_target_records_and_syncs(self, mock_cm_cls, mock_build):
        from srunx.sync import approval

        rsync = self._setup(mock_cm_cls, mock_build)
        result = sync_files(
            cluster="prod", project=PROJECT, mount="ml", approve_new_target=True
        )
        assert result["success"] is True
        rsync.push.assert_called_once()
        assert approval.is_approved("prod", "/remote/new")

    def test_dry_run_needs_no_approval(self, mock_cm_cls, mock_build):
        from srunx.sync import approval

        rsync = self._setup(mock_cm_cls, mock_build)
        result = sync_files(cluster="prod", project=PROJECT, mount="ml", dry_run=True)
        assert result["success"] is True
        rsync.push.assert_called_once()
        assert not approval.is_approved("prod", "/remote/new")


class TestRealProjectMounts:
    """Mounts come from the project config, resolved without mocks."""

    def test_project_remote_dir_is_the_primary_mount(self, tmp_path, monkeypatch):
        import os

        from srunx.common.config import clear_settings_cache

        (Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml").write_text(
            '[clusters.prod]\ntransport = "ssh"\nhostname = "h"\nusername = "u"\n'
        )
        (Path(PROJECT) / ".srunx" / "config.toml").write_text(
            'name = "proj"\n\n[clusters.prod]\nremote_dir = "/remote/proj"\n'
        )
        clear_settings_cache()
        rsync = _rsync_returning()
        with patch("srunx.sync.mount_helpers.build_rsync_client", return_value=rsync):
            result = inspect_mount(cluster="prod", project=PROJECT, mount="proj")
        assert result["success"] is True, result
        assert result["remote"] == "/remote/proj"
        assert result["local"] == str(Path(PROJECT).resolve())

        missing = inspect_mount(cluster="prod", project=PROJECT, mount="nope")
        assert missing["success"] is False
        assert "proj" in missing["error"]


class TestSyncHeldMount:
    """``sync_files`` on a mount a background ``run_workflow`` holds fails at once.

    The holder is a real ``run_workflow`` (real transport, scopes and sync
    session; SSH / SLURM I/O faked) so the claim's lifetime is the one the
    tool really produces.
    """

    @pytest.fixture
    def holder(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        import contextlib
        import functools
        import threading
        from types import SimpleNamespace

        import anyio
        import yaml

        from srunx.domain import JobStatus
        from srunx.mcp.tools.workflows import run_workflow
        from srunx.observability.storage.connection import init_db
        from tests.mcp.tools.test_workflows import _write_project, _write_user_config

        init_db()
        _write_user_config("[sync]\nowner_check = false\n")
        root = _write_project(tmp_path, name="cookbook2")
        script = root / "step.sbatch"
        script.write_text("#!/bin/bash\necho hi\n")
        wf = tmp_path / "shell.yaml"
        wf.write_text(
            yaml.dump(
                {"name": "shell_wf", "jobs": [{"name": "a", "path": str(script)}]}
            )
        )

        state = SimpleNamespace(
            in_rsync=threading.Event(),
            release_rsync=threading.Event(),
            rsync_error=None,
            in_job=threading.Event(),
            release_job=threading.Event(),
        )
        state.release_job.set()  # jobs finish at once unless a test blocks them

        def fake_rsync(profile: object, name: str, **_kw: object) -> None:
            state.in_rsync.set()
            assert state.release_rsync.wait(10), "rsync never released"
            if state.rsync_error is not None:
                raise state.rsync_error

        for target in ("build_rsync_client", "snapshot_local", "record_upload"):
            monkeypatch.setattr(f"srunx.sync.service.{target}", MagicMock())
        monkeypatch.setattr("srunx.sync.service.sync_mount_by_name", fake_rsync)

        def fake_job_run(job, **_kw):
            state.in_job.set()
            assert state.release_job.wait(10), "job never released"
            job.job_id = 3
            job.status = JobStatus.COMPLETED
            return job

        executor = MagicMock(name="executor")
        executor.run.side_effect = fake_job_run
        stack = contextlib.ExitStack()
        stack.enter_context(
            patch("srunx.slurm.clients.ssh.SlurmSSHClient.__init__", return_value=None)
        )
        stack.enter_context(
            patch(
                "srunx.slurm.clients.ssh.SlurmSSHClient.connection_spec",
                new=MagicMock(),
            )
        )
        stack.enter_context(
            patch(
                "srunx.slurm.clients.ssh.SlurmSSHClient.disconnect", new=lambda s: None
            )
        )
        pool_cls = stack.enter_context(
            patch("srunx.slurm.ssh_executor.SlurmSSHExecutorPool")
        )
        pool_cls.return_value.lease.side_effect = lambda: contextlib.nullcontext(
            executor
        )

        def start(**kw: object) -> dict:
            return anyio.run(
                functools.partial(
                    run_workflow, str(wf), cluster="pyxis", project=str(root), **kw
                )
            )

        state.start = start
        state.root = str(root)
        with stack:
            yield state
            state.release_rsync.set()
            state.release_job.set()

    @staticmethod
    def _sync(holder) -> dict:
        rsync = _rsync_returning()
        with patch("srunx.sync.mount_helpers.build_rsync_client", return_value=rsync):
            return sync_files(
                cluster="pyxis", project=holder.root, mount="cookbook2", dry_run=True
            )

    @staticmethod
    def _done(run_id: int) -> None:
        from srunx.runtime.workflow.background import REGISTRY

        run = REGISTRY.get("workflow", run_id)
        assert run is not None and run.done.wait(10)

    def test_busy_while_holder_is_still_syncing(self, holder) -> None:
        import threading

        results: list[dict] = []
        thread = threading.Thread(
            target=lambda: results.append(
                holder.start(sync=True, approve_new_target=True)
            )
        )
        thread.start()
        try:
            assert holder.in_rsync.wait(10)
            result = self._sync(holder)  # the holder is blocked inside rsync
        finally:
            holder.release_rsync.set()
            thread.join(10)
        assert result["success"] is False
        assert result["error_code"] == "mount_busy"
        assert result["held_by"] == {
            "tool": "run_workflow",
            "kind": None,
            "run_id": None,
        }
        assert results and results[0]["success"] is True, results
        self._done(results[0]["run_id"])

    def test_busy_while_run_is_executing(self, holder) -> None:
        holder.release_job.clear()
        started = holder.start(sync=False, wait_seconds=0)
        assert started["success"] is True, started
        try:
            assert holder.in_job.wait(10)
            result = self._sync(holder)
        finally:
            holder.release_job.set()
        self._done(started["run_id"])
        assert result["error_code"] == "mount_busy"
        assert result["held_by"] == {
            "tool": "run_workflow",
            "kind": "workflow",
            "run_id": started["run_id"],
        }
        assert started["held_mounts"] == ["cookbook2"]

    def test_free_after_run_ends(self, holder) -> None:
        started = holder.start(sync=False, wait_seconds=10)
        assert started["finished"] is True, started
        result = self._sync(holder)
        assert result["success"] is True, result

    @pytest.mark.parametrize("where", ["rsync", "after_lock"])
    def test_free_after_holder_preflight_failure(self, holder, where: str) -> None:
        if where == "rsync":
            holder.rsync_error = RuntimeError("rsync exited 23")
            holder.release_rsync.set()
            failed = holder.start(sync=True, approve_new_target=True)
        else:
            failed = holder.start(sync=False, from_job="no_such_job")
        assert failed["success"] is False, failed
        result = self._sync(holder)
        assert result["success"] is True, result


@patch("srunx.sync.mount_helpers.build_rsync_client")
@patch("srunx.ssh.core.config.ConfigManager")
class TestSyncGitignore:
    """REQ-1/REQ-8 (#266): pushes skip git-ignored paths and say how many."""

    def test_push_passes_the_mount_setting_and_reports_skipped(
        self, mock_cm_cls, mock_build
    ):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        skipped = [f"ignored{i}.log" for i in range(12)] + [".env"]
        rsync = _rsync_returning(gitignored=skipped)
        mock_build.return_value = rsync

        result = sync_files(cluster="prod", project=PROJECT, mount="ml")

        assert result["success"] is True
        assert rsync.push.call_args.kwargs["gitignore"] is True
        assert result["gitignored_skipped"] == 13
        assert result["gitignored_sample"] == skipped[:10]

    def test_opt_out_is_forwarded(self, mock_cm_cls, mock_build):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount(gitignore=False)
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning()
        mock_build.return_value = rsync

        result = sync_files(cluster="prod", project=PROJECT, mount="ml")

        assert rsync.push.call_args.kwargs["gitignore"] is False
        assert result["gitignored_skipped"] == 0
        assert result["gitignored_sample"] == []

    def test_mirror_preflight_uses_the_same_filter(self, mock_cm_cls, mock_build):
        """Otherwise the preflight counts ignored remote files as deletions."""
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning()
        mock_build.return_value = rsync

        sync_files(cluster="prod", project=PROJECT, mount="ml", delete=True)

        assert [c.kwargs["gitignore"] for c in rsync.push.call_args_list] == [
            True,
            True,
        ]

    def test_pull_forwards_gitignore_without_report_fields(
        self, mock_cm_cls, mock_build
    ):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = _pull_rsync()
        mock_build.return_value = rsync

        result = sync_files(
            cluster="prod", project=PROJECT, mount="ml", direction="pull"
        )

        assert result["success"] is True
        # Forwarded so a pull mirror protects local ignored paths.
        assert rsync.pull.call_args.kwargs["gitignore"] is True
        assert "gitignored_skipped" not in result

    def test_git_failure_is_a_sync_failure(self, mock_cm_cls, mock_build):
        from srunx.sync.gitignore import GitIgnoreError

        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning()
        rsync.push.side_effect = GitIgnoreError("Could not list git-ignored files")
        mock_build.return_value = rsync

        result = sync_files(cluster="prod", project=PROJECT, mount="ml")

        assert result["success"] is False
        assert result["error_code"] == "sync_failed"
        assert "git-ignored" in result["error"]

    def test_inspect_uses_the_filter_for_push_and_stale_report(
        self, mock_cm_cls, mock_build
    ):
        cm = MagicMock()
        cm.get_profile.return_value = _profile_with_mount()
        mock_cm_cls.return_value = cm
        rsync = _rsync_returning()
        rsync.read_remote_file.return_value = None  # no upload record yet
        mock_build.return_value = rsync

        inspect_mount(cluster="prod", project=PROJECT, mount="ml")

        assert rsync.push.call_args.kwargs["gitignore"] is True
        assert rsync.list_local_files.call_args.kwargs["gitignore"] is True
        for call in rsync.effective_excludes.call_args_list:
            assert call.kwargs["gitignore"] is True
