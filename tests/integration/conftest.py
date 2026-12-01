"""Shared setup for the integration tests."""

from __future__ import annotations

import os
from collections.abc import Iterator

import pytest


@pytest.fixture(scope="session", autouse=True)
def _no_background_git_maintenance(
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[None]:
    """Stop git from starting maintenance in the background.

    After ``git commit`` and after a push is received, git runs
    ``git maintenance run --auto --detach``, which takes
    ``objects/maintenance.lock`` in that repository while the test goes on.
    The snapshot tests copy freshly pushed repositories with
    ``shutil.copytree``; a lock file that disappears mid-copy fails the copy
    (seen on macOS CI). The setting goes in a global config file because git
    drops ``GIT_CONFIG_COUNT`` / ``GIT_CONFIG_PARAMETERS`` before running
    ``receive-pack`` for a push, while ``GIT_CONFIG_GLOBAL`` is passed on.
    It also isolates the tests from the developer's own git config, so the
    tests use it instead of ``/dev/null``.
    """
    config = tmp_path_factory.mktemp("gitconfig") / "config"
    config.write_text("[maintenance]\n\tauto = false\n[receive]\n\tautogc = false\n")
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("GIT_CONFIG_GLOBAL", str(config))
        mp.setenv("GIT_CONFIG_SYSTEM", os.devnull)
        yield
