"""Shared fixtures for the sync tests: real git repositories and local rsync."""

from __future__ import annotations

import os
import subprocess
from collections.abc import Callable
from pathlib import Path

import pytest

# tests/conftest.py replaces ``subprocess.run`` for every test; the fixtures
# below run real git and rsync, so grab the real one at import time.
REAL_RUN = subprocess.run


@pytest.fixture
def real_subprocess(monkeypatch) -> None:
    monkeypatch.setattr(subprocess, "run", REAL_RUN)


@pytest.fixture
def git_config(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch, real_subprocess
) -> Path:
    """Isolate git from the developer's config and stop background maintenance.

    The developer's own ``core.excludesFile`` would otherwise change what git
    reports as ignored. Maintenance is off for the reason given in
    ``tests/integration/conftest.py`` (#262). Returns the global config file so
    a test can add settings (``core.excludesFile``) to it.
    """
    config = tmp_path_factory.mktemp("gitconfig") / "config"
    config.write_text("[maintenance]\n\tauto = false\n[receive]\n\tautogc = false\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(config))
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", os.devnull)
    return config


@pytest.fixture
def make_repo(git_config: Path) -> Callable[..., Path]:
    """Create a git work tree with files, a ``.gitignore`` and tracked paths.

    No commit is made: ``git add`` is enough for a file to count as tracked,
    and skipping commits keeps git from starting any maintenance.
    """

    def _make(
        root: Path,
        files: list[str],
        gitignore: str = "",
        tracked: list[str] | None = None,
    ) -> Path:
        root.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "init", "-q", str(root)], check=True)
        if gitignore:
            (root / ".gitignore").write_text(gitignore)
        for name in files:
            path = root / name
            if name.endswith("/"):
                path.mkdir(parents=True, exist_ok=True)
                continue
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"content of {name}\n")
        if tracked:
            subprocess.run(
                ["git", "-C", str(root), "add", "-f", "--", *tracked], check=True
            )
        return root

    return _make


@pytest.fixture
def local_rsync(monkeypatch, git_config):
    """A real :class:`RsyncClient` whose "remote" is a local path.

    ``_format_remote`` returns the path unchanged, so rsync copies between two
    local directories and the test exercises rsync's real filter semantics.
    """
    from srunx.sync.rsync import RsyncClient

    client = RsyncClient(hostname="unused", username="")
    monkeypatch.setattr(client, "_format_remote", lambda path: path)
    monkeypatch.setattr(
        client,
        "_ensure_remote_dir",
        lambda path: Path(path).mkdir(parents=True, exist_ok=True),
    )
    return client


def tree(root: Path) -> set[str]:
    """Every file and directory under *root*, relative, dirs with a slash."""
    out: set[str] = set()
    for path in root.rglob("*"):
        rel = path.relative_to(root).as_posix()
        out.add(rel + "/" if path.is_dir() and not path.is_symlink() else rel)
    return out
