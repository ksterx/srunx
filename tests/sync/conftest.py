"""Shared fixtures for the sync tests: local rsync (real git lives in tests/conftest.py)."""

from __future__ import annotations

from pathlib import Path

import pytest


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
