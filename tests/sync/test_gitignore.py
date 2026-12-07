"""Tests for srunx.sync.gitignore: which paths git ignores, as rsync excludes.

These use real ``git`` repositories and a real local ``rsync``: the point of
the feature is git's and rsync's actual matching semantics, which a mock would
only restate.
"""

from __future__ import annotations

import subprocess
import unicodedata
from pathlib import Path

import pytest

from srunx.sync import gitignore
from srunx.sync.gitignore import GitIgnoreError, ignored_paths, rsync_excludes
from tests.sync.conftest import tree


class TestIgnoredPaths:
    def test_not_a_work_tree_returns_none(self, tmp_path, git_config):
        (tmp_path / ".env").write_text("SECRET=1\n")
        assert ignored_paths(tmp_path) is None

    def test_git_missing_returns_none(self, tmp_path, make_repo, monkeypatch):
        repo = make_repo(tmp_path / "r", [".env"], ".env\n")
        empty = tmp_path / "empty-bin"
        empty.mkdir()
        monkeypatch.setenv("PATH", str(empty))
        assert ignored_paths(repo) is None

    def test_reports_ignored_untracked_paths(self, tmp_path, make_repo):
        repo = make_repo(
            tmp_path / "r",
            [".env", "a.log", "build/x.o", "build/y.o", "src/main.py", "keep.log"],
            ".env\n*.log\nbuild/\n",
            tracked=["keep.log", ".gitignore"],
        )
        paths = ignored_paths(repo)
        assert paths is not None
        # An ignored directory comes back collapsed, with a trailing slash.
        assert sorted(paths) == [".env", "a.log", "build/"]

    def test_tracked_file_matching_a_rule_is_not_reported(self, tmp_path, make_repo):
        repo = make_repo(
            tmp_path / "r",
            ["out/tracked.txt", "out/untracked.txt"],
            "out/\n",
            tracked=["out/tracked.txt"],
        )
        # git does not collapse a directory that holds a tracked file.
        assert ignored_paths(repo) == ["out/untracked.txt"]

    def test_info_exclude_applies(self, tmp_path, make_repo):
        repo = make_repo(tmp_path / "r", ["notes.txt", "code.py"])
        (repo / ".git" / "info").mkdir(exist_ok=True)
        (repo / ".git" / "info" / "exclude").write_text("notes.txt\n")
        assert ignored_paths(repo) == ["notes.txt"]

    def test_core_excludes_file_applies(self, tmp_path, make_repo, git_config):
        excludes = tmp_path / "global-ignore"
        excludes.write_text("*.secret\n")
        with git_config.open("a") as f:
            f.write(f"[core]\n\texcludesFile = {excludes}\n")
        repo = make_repo(tmp_path / "r", ["api.secret", "code.py"])
        assert ignored_paths(repo) == ["api.secret"]

    def test_paths_are_relative_to_a_subdirectory_mount(self, tmp_path, make_repo):
        repo = make_repo(
            tmp_path / "r",
            ["sub/.env", "sub/code.py", "top.log"],
            ".env\n*.log\n",
        )
        assert ignored_paths(repo / "sub") == [".env"]

    def test_mount_root_that_is_itself_ignored_reports_nothing(
        self, tmp_path, make_repo
    ):
        """git calls the whole root ignored (``./``); the root is never excluded."""
        repo = make_repo(tmp_path / "r", ["data/a.bin", "data/b.bin"], "data/\n")
        assert ignored_paths(repo / "data") == []

    def test_git_failure_inside_a_work_tree_raises(self, tmp_path, make_repo):
        repo = make_repo(tmp_path / "r", ["a.txt"], tracked=["a.txt"])
        (repo / ".git" / "index").write_bytes(b"not an index")
        with pytest.raises(GitIgnoreError, match="git"):
            ignored_paths(repo)

    def test_ambient_git_dir_does_not_redirect_the_query(
        self, tmp_path, make_repo, monkeypatch
    ):
        """A ``$GIT_DIR`` inherited from a hook must not pick another repo."""
        other = make_repo(tmp_path / "other", ["x.txt"], "x.txt\n")
        repo = make_repo(tmp_path / "r", [".env"], ".env\n")
        monkeypatch.setenv("GIT_DIR", str(other / ".git"))
        assert ignored_paths(repo) == [".env"]


class TestRsyncExcludes:
    def test_anchored(self):
        assert rsync_excludes([".env", "build/", "a/b.log"]) == [
            "/.env",
            "/build/",
            "/a/b.log",
        ]

    def test_wildcards_are_escaped(self):
        assert rsync_excludes(["we*ird.log", "q?.txt", "br[a].txt"]) == [
            "/we\\*ird.log",
            "/q\\?.txt",
            "/br\\[a].txt",
        ]

    def test_backslash_escaped_only_with_wildcards(self):
        # No wildcard: rsync matches the pattern as a plain string.
        assert rsync_excludes(["back\\slash"]) == ["/back\\slash"]
        # With one, ``\`` is an escape character and must itself be escaped.
        assert rsync_excludes(["back\\slash*"]) == ["/back\\\\slash\\*"]

    @pytest.mark.parametrize("name", ["bad\nname.log", "bad\rname.log"])
    def test_line_break_fails_closed_naming_the_path(self, name):
        with pytest.raises(GitIgnoreError) as info:
            rsync_excludes(["fine.log", name])
        assert repr(name) in str(info.value)


class TestRealRsyncPush:
    """G1: a real push into a local destination honours git's ignore rules."""

    def test_ignored_untracked_paths_are_not_sent(
        self, tmp_path, make_repo, local_rsync
    ):
        repo = make_repo(
            tmp_path / "r",
            [
                ".env",
                "secrets/key.pem",
                "wt/.claude/worktrees/x.py",
                "src/main.py",
                "keep.log",
                "debug.log",
                "we*ird.log",
            ],
            ".env\nsecrets/\nwt/\n*.log\n",
            tracked=["keep.log", ".gitignore"],
        )
        dst = tmp_path / "dst"
        result = local_rsync.push(repo, str(dst) + "/", gitignore=True)
        assert result.success, result.stderr

        sent = tree(dst)
        assert "src/main.py" in sent
        assert ".gitignore" in sent
        # Tracked even though ``*.log`` matches it.
        assert "keep.log" in sent
        for skipped in (".env", "secrets/", "wt/", "debug.log", "we*ird.log"):
            assert skipped not in sent
        assert sorted(result.gitignored) == sorted(
            [".env", "debug.log", "secrets/", "we*ird.log", "wt/"]
        )

    def test_info_exclude_is_honoured_by_the_push(
        self, tmp_path, make_repo, local_rsync
    ):
        repo = make_repo(tmp_path / "r", ["local-notes.md", "code.py"])
        (repo / ".git" / "info").mkdir(exist_ok=True)
        (repo / ".git" / "info" / "exclude").write_text("local-notes.md\n")
        dst = tmp_path / "dst"
        assert local_rsync.push(repo, str(dst) + "/", gitignore=True).success
        assert "code.py" in tree(dst)
        assert "local-notes.md" not in tree(dst)

    def test_anchoring_keeps_same_named_files_elsewhere(
        self, tmp_path, make_repo, local_rsync
    ):
        """``/.env`` must not also drop a tracked ``config/.env``."""
        repo = make_repo(
            tmp_path / "r",
            [".env", "config/.env"],
            ".env\n",
            tracked=["config/.env"],
        )
        dst = tmp_path / "dst"
        assert local_rsync.push(repo, str(dst) + "/", gitignore=True).success
        assert "config/.env" in tree(dst)
        assert ".env" not in tree(dst)

    def test_off_sends_everything(self, tmp_path, make_repo, local_rsync):
        repo = make_repo(tmp_path / "r", [".env", "code.py"], ".env\n")
        dst = tmp_path / "dst"
        result = local_rsync.push(repo, str(dst) + "/")
        assert result.success
        assert {".env", "code.py"} <= tree(dst)
        assert result.gitignored == []

    def test_non_repo_mount_is_unchanged(self, tmp_path, git_config, local_rsync):
        src = tmp_path / "plain"
        src.mkdir()
        (src / ".env").write_text("x\n")
        dst = tmp_path / "dst"
        assert local_rsync.push(src, str(dst) + "/", gitignore=True).success
        assert ".env" in tree(dst)


class TestNotice:
    def test_claimed_once_per_target(self):
        assert gitignore.claim_notice("gpu", "/r/proj") is True
        assert gitignore.claim_notice("gpu", "/r/proj") is False
        # Another remote, or the same path on another cluster, is a new target.
        assert gitignore.claim_notice("gpu", "/r/other") is True
        assert gitignore.claim_notice("cpu", "/r/proj") is True

    def test_summary_names_count_sample_and_opt_out(self):
        text = gitignore.summarize(["a", "b", "c", "d", "e", "f", "g"])
        assert text.startswith("Skipped 7 git-ignored path(s)")
        assert "a, b, c, d, e, …" in text
        assert ", f" not in text
        assert "gitignore = false" in text

    def test_summary_does_not_print_control_characters(self):
        text = gitignore.summarize(["evil\x1bc.log"])
        assert "\x1b" not in text


def test_git_is_queried_with_a_c_locale(tmp_path, make_repo, monkeypatch):
    """The "not a repository" check reads git's message, which is localised."""
    seen: list[dict[str, str]] = []
    real_run = subprocess.run

    def spy(cmd, *args, **kwargs):
        if cmd and cmd[0] == "git":
            seen.append(kwargs.get("env") or {})
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr(gitignore.subprocess, "run", spy)
    ignored_paths(Path(tmp_path))
    assert seen and all(env.get("LC_ALL") == "C" for env in seen)


class TestUnicodeNormalisation:
    """macOS git (core.precomposeunicode) reports NFC; the disk may hold NFD."""

    def test_both_forms_are_excluded(self):
        nfc = unicodedata.normalize("NFC", "café.env")
        nfd = unicodedata.normalize("NFD", "café.env")
        assert rsync_excludes([nfc]) == ["/" + nfc, "/" + nfd]
        assert rsync_excludes(["plain.env"]) == ["/plain.env"]

    def test_nfd_named_ignored_file_is_not_pushed(
        self, tmp_path, make_repo, local_rsync
    ):
        nfd_file = unicodedata.normalize("NFD", "café.env")
        nfd_dir = unicodedata.normalize("NFD", "données")
        repo = make_repo(
            tmp_path / "r",
            [nfd_file, f"{nfd_dir}/raw.bin", "code.py"],
            # Linux git compares bytes, so an NFC ``données/`` pattern would not
            # match the NFD name on disk; ``donn*es/`` matches both forms.
            "*.env\ndonn*es/\n",
        )
        dst = tmp_path / "dst"
        result = local_rsync.push(repo, str(dst) + "/", gitignore=True)
        assert result.success, result.stderr
        sent = {unicodedata.normalize("NFC", p) for p in tree(dst)}
        assert "code.py" in sent
        assert unicodedata.normalize("NFC", "café.env") not in sent
        assert not any(
            p.startswith(unicodedata.normalize("NFC", "données")) for p in sent
        )

        listed = local_rsync.list_local_files(repo, gitignore=True)
        assert not any("env" in p or "raw.bin" in p for p in listed)


class TestCheckIgnored:
    def test_reports_ignored_inputs_including_absent_paths(self, tmp_path, make_repo):
        repo = make_repo(
            tmp_path / "r",
            ["code.py", "tracked.log"],
            "outputs/\n.env\n*.log\n",
            tracked=["tracked.log"],
        )
        (repo / "tracked.log").unlink()  # tracked, deleted locally: not ignored
        got = gitignore.check_ignored(
            repo,
            ["outputs/", "outputs/a.bin", "sub/.env", "junk/", "old.py", "tracked.log"],
        )
        assert got == {"outputs/", "outputs/a.bin", "sub/.env"}

    def test_nfd_input_matches_an_nfc_rule(self, tmp_path, make_repo):
        repo = make_repo(
            tmp_path / "r", ["code.py"], unicodedata.normalize("NFC", "café.env") + "\n"
        )
        nfd = unicodedata.normalize("NFD", "café.env")
        assert gitignore.check_ignored(repo, [nfd]) == {nfd}

    def test_not_a_work_tree_ignores_nothing(self, tmp_path, git_config):
        assert gitignore.check_ignored(tmp_path, [".env"]) == set()

    def test_git_failure_raises(self, tmp_path, make_repo):
        repo = make_repo(tmp_path / "r", ["a.txt"], tracked=["a.txt"])
        (repo / ".git" / "index").write_bytes(b"not an index")
        with pytest.raises(GitIgnoreError):
            gitignore.check_ignored(repo, ["a.txt"])


class TestPushSkips:
    def test_file_and_files_under_an_ignored_dir(self, tmp_path, make_repo):
        repo = make_repo(
            tmp_path / "r", ["run.sh", "ok.sh", "build/sub/x.sh"], "run.sh\nbuild/\n"
        )
        assert gitignore.push_skips(repo, repo / "run.sh") is True
        assert gitignore.push_skips(repo, repo / "build" / "sub" / "x.sh") is True
        assert gitignore.push_skips(repo, repo / "ok.sh") is False

    def test_root_ignored_mount_is_pushed_unfiltered(self, tmp_path, make_repo):
        """``data/`` ignored in the parent repo: a push of ``data`` sends all."""
        repo = make_repo(tmp_path / "r", ["data/run.sh"], "data/\n")
        assert gitignore.push_skips(repo / "data", repo / "data" / "run.sh") is False

    def test_compares_in_nfc(self, tmp_path, make_repo):
        nfc = unicodedata.normalize("NFC", "café.sh")
        repo = make_repo(tmp_path / "r", [nfc], nfc + "\n")
        nfd = unicodedata.normalize("NFD", "café.sh")
        assert gitignore.push_skips(repo, repo / nfd) is True

    def test_not_a_work_tree(self, tmp_path, git_config):
        (tmp_path / "run.sh").write_text("x")
        assert gitignore.push_skips(tmp_path, tmp_path / "run.sh") is False


class TestRootIgnored:
    def test_detects_an_ignored_mount_root(self, tmp_path, make_repo):
        repo = make_repo(tmp_path / "r", ["data/a.bin", "sub/b.py"], "data/\n")
        assert gitignore.root_is_ignored(repo / "data") is True
        assert gitignore.root_is_ignored(repo / "sub") is False
        assert gitignore.root_is_ignored(repo) is False

    def test_not_a_work_tree(self, tmp_path, git_config):
        assert gitignore.root_is_ignored(tmp_path) is False

    def test_summary_explains_the_unfiltered_root(self):
        text = gitignore.root_ignored_notice()
        assert "git-ignored" in text
        assert "exclude" in text


class TestProtectRules:
    def test_files_dirs_and_parents(self):
        rules = gitignore.protect_rules(["outputs/", "junk/sub/.env"])
        assert "P /outputs/" in rules
        assert "P /outputs/**" in rules
        assert "P /junk/sub/.env" in rules
        # Parents are protected so the directory holding a protected file is
        # not deleted out from under it.
        assert "P /junk/" in rules
        assert "P /junk/sub/" in rules

    def test_subtree_rule_escapes_backslashes(self):
        rules = gitignore.protect_rules(["we\\ird/"])
        assert "P /we\\ird/" in rules
        # ``**`` makes it a wildcard pattern, so the backslash must be escaped.
        assert "P /we\\\\ird/**" in rules

    def test_line_break_fails_closed(self):
        with pytest.raises(GitIgnoreError):
            gitignore.protect_rules(["bad\nname"])


def test_summary_mentions_copies_left_on_the_cluster():
    text = gitignore.summarize([".env"])
    assert "by hand" in text
