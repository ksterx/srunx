"""Tests for srunx.runtime.submission_plan: git-ignored in-place scripts (#266).

Older planner tests live in ``tests/cli/test_submission_plan.py``.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from srunx.domain import ShellJob
from srunx.runtime.submission_plan import (
    GitIgnoredScriptError,
    collect_touched_mounts,
    collect_touched_mounts_across_cells,
)
from srunx.ssh.core.config import MountConfig, ServerProfile


class _Workflow:
    def __init__(self, *jobs: ShellJob) -> None:
        self.jobs = jobs


@pytest.fixture
def repo(tmp_path: Path, make_repo: Callable[..., Path]) -> Path:
    root = make_repo(tmp_path / "proj", ["ok.sh"], "local_*.sh\n")
    (root / "local_run.sh").write_text("#!/bin/bash\necho hi\n")
    (root / "local_tpl.sh").write_text("#!/bin/bash\necho {{ greeting }}\n")
    return root


def _profile(repo: Path, **mount_kw: object) -> ServerProfile:
    return ServerProfile(
        hostname="h",
        username="u",
        key_filename="",
        mounts=(MountConfig(name="ml", local=str(repo), remote="/r", **mount_kw),),
    )


class TestCollectTouchedMountsGitignore:
    def test_ignored_in_place_script_is_rejected(self, repo: Path) -> None:
        wf = _Workflow(ShellJob(name="a", script_path=str(repo / "local_run.sh")))
        with pytest.raises(GitIgnoredScriptError, match="local_run.sh"):
            collect_touched_mounts(wf, _profile(repo))

    def test_rendered_copy_is_uploaded_so_it_is_allowed(self, repo: Path) -> None:
        """Jinja changed the bytes: the rendered copy goes up as a temp file."""
        wf = _Workflow(
            ShellJob(
                name="a",
                script_path=str(repo / "local_tpl.sh"),
                script_vars={"greeting": "hello"},
            )
        )
        assert [m.name for m in collect_touched_mounts(wf, _profile(repo))] == ["ml"]

    def test_not_ignored_and_opted_out(self, repo: Path) -> None:
        ok = _Workflow(ShellJob(name="a", script_path=str(repo / "ok.sh")))
        (repo / "ok.sh").write_text("#!/bin/bash\n")
        assert collect_touched_mounts(ok, _profile(repo))
        ignored = _Workflow(ShellJob(name="a", script_path=str(repo / "local_run.sh")))
        assert collect_touched_mounts(ignored, _profile(repo, gitignore=False))
        assert collect_touched_mounts(ignored, _profile(repo, sync=False))

    def test_is_a_workflow_validation_error(self) -> None:
        from srunx.common.exceptions import WorkflowValidationError

        assert issubclass(GitIgnoredScriptError, WorkflowValidationError)

    def test_script_in_a_root_ignored_mount_is_allowed(
        self, tmp_path: Path, make_repo: Callable[..., Path]
    ) -> None:
        """An extra ``data/`` mount ignored by the parent repo is synced
        unfiltered, so its script is uploaded and must not be refused."""
        repo = make_repo(tmp_path / "proj", ["data/run.sh"], "data/\n")
        data = repo / "data"
        wf = _Workflow(ShellJob(name="a", script_path=str(data / "run.sh")))
        assert [m.name for m in collect_touched_mounts(wf, _profile(data))] == ["ml"]

    def test_script_under_an_ignored_directory_is_rejected(
        self, tmp_path: Path, make_repo: Callable[..., Path]
    ) -> None:
        repo = make_repo(tmp_path / "proj", ["scratch/run.sh"], "scratch/\n")
        wf = _Workflow(ShellJob(name="a", script_path=str(repo / "scratch/run.sh")))
        with pytest.raises(GitIgnoredScriptError, match="run.sh"):
            collect_touched_mounts(wf, _profile(repo))

    def test_not_rejected_when_the_run_does_not_sync(self, repo: Path) -> None:
        wf = _Workflow(ShellJob(name="a", script_path=str(repo / "local_run.sh")))
        got = collect_touched_mounts(wf, _profile(repo), reject_ignored=False)
        assert [m.name for m in got] == ["ml"]

    def test_sweep_cells_follow_the_sync_flag(self, repo: Path, tmp_path: Path) -> None:
        yaml_path = tmp_path / "wf.yaml"
        yaml_path.write_text(
            "name: wf\n"
            "args:\n  seed: 1\n"
            "jobs:\n"
            f"  - name: a\n    path: {repo / 'local_run.sh'}\n"
        )
        cells = [{"seed": 1}, {"seed": 2}]
        with pytest.raises(GitIgnoredScriptError):
            collect_touched_mounts_across_cells(yaml_path, None, cells, _profile(repo))
        got = collect_touched_mounts_across_cells(
            yaml_path, None, cells, _profile(repo), reject_ignored=False
        )
        assert [m.name for m in got] == ["ml"]
