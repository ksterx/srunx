"""``srunx sbatch`` and MCP ``submit_job`` hand the scheduler the same thing.

Both are built on ``srunx.runtime.sbatch``; this proves the two front ends
translate equivalent inputs into the same ``sbatch`` token list and job model.
Only the edges are faked (the local ``Slurm`` client and the SSH adapter), as
in ``test_sbatch_golden.py``.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from srunx.cli.main import app
from srunx.mcp.tools.jobs import submit_job
from srunx.runtime.rendering import SubmissionRenderContext
from tests.conftest import append_user_config

SSH = "gold"

Captured = list[tuple[dict[str, Any], dict[str, Any]]]


@pytest.fixture(autouse=True)
def _env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    add_clusters: Callable[..., None],
) -> None:
    monkeypatch.setenv("COLUMNS", "1000")
    monkeypatch.chdir(tmp_path)
    add_clusters(SSH)
    append_user_config('[sync]\nowner_check = false\n\n[defaults]\nwork_dir = "/w"')


@pytest.fixture
def captured(monkeypatch: pytest.MonkeyPatch) -> Captured:
    """(job model, kwargs) of every submission, for the local and SSH edges."""
    calls: Captured = []

    class FakeSlurm:
        def __init__(self, callbacks: Any = None, **_kw: Any) -> None: ...

        def submit(self, job: Any, **kwargs: Any) -> Any:
            job.job_id = "777"
            calls.append((job.model_dump(mode="json"), kwargs))
            return job

    monkeypatch.setattr("srunx.slurm.local.Slurm", FakeSlurm)

    from srunx.ssh.core.config import ConfigManager, ServerProfile
    from srunx.transport.registry import TransportHandle

    profile = ServerProfile(hostname="h", username="u", key_filename="/dev/null")
    job_ops = MagicMock(name="JobOperations")

    def _submit(job: Any, **kwargs: Any) -> Any:
        job.job_id = "99"
        calls.append((job.model_dump(mode="json"), kwargs))
        return job

    job_ops.submit.side_effect = _submit
    handle = TransportHandle(
        scheduler_key=f"ssh:{SSH}",
        profile_name=SSH,
        transport_type="ssh",
        job_ops=job_ops,
        queue_client=job_ops,
        executor_factory=None,
        submission_context=SubmissionRenderContext(
            mount_name=None, mounts=(), default_work_dir=None
        ),
    )
    monkeypatch.setattr(
        "srunx.transport.registry._build_ssh_handle",
        lambda *_a, **_k: (handle, MagicMock(name="pool")),
    )
    monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: profile)
    return calls


def _script(tmp_path: Path, body: str = "echo hi\n") -> Path:
    path = tmp_path / "run.sh"
    path.write_text("#!/bin/bash\n" + body)
    return path


def _via_cli(captured: Captured, *args: str) -> tuple[dict[str, Any], dict[str, Any]]:
    result = CliRunner().invoke(app, ["sbatch", *args])
    assert result.exit_code == 0, result.output
    (call,) = captured
    captured.clear()
    return call


def _via_mcp(
    captured: Captured, **kwargs: Any
) -> tuple[dict[str, Any], dict[str, Any]]:
    result = submit_job(**kwargs)
    assert result["success"] is True, result
    (call,) = captured
    captured.clear()
    return call


@pytest.mark.parametrize("cluster", ["local", SSH])
class TestSubmitParity:
    def test_wrap(self, captured: Captured, cluster: str) -> None:
        cli = _via_cli(
            captured,
            "--cluster",
            cluster,
            "--wrap",
            "echo a && echo b",
            "-J",
            "t",
            "-p",
            "gpu",
            "--gres=gpu:2",
            "--qos=high",
            "--env",
            "A=1",
        )
        mcp = _via_mcp(
            captured,
            cluster=cluster,
            command="echo a && echo b",
            name="t",
            partition="gpu",
            gres="gpu:2",
            sbatch_args=["--qos=high"],
            env_vars={"A": "1"},
        )
        assert mcp == cli
        job, kwargs = mcp
        assert job["command"] == ["bash", "-c", "echo a && echo b"]
        assert kwargs["extra_sbatch_args"] == ["--gres=gpu:2", "--qos=high"]

    def test_script(self, captured: Captured, tmp_path: Path, cluster: str) -> None:
        script = _script(tmp_path, "#SBATCH --job-name=mine\necho\n")
        cli = _via_cli(
            captured,
            "--cluster",
            cluster,
            "--nodes",
            "2",
            "--array=1-3",
            "--script-arg",
            "--lr",
            "--script-arg",
            "0.1",
            # Last: tokens after the script belong to the script.
            str(script),
        )
        mcp = _via_mcp(
            captured,
            cluster=cluster,
            script_path=str(script),
            nodes=2,
            sbatch_args=["--array=1-3"],
            script_args=["--lr", "0.1"],
        )
        assert mcp == cli
        job, kwargs = mcp
        assert job["script_args"] == ["--lr", "0.1"]
        assert kwargs["extra_sbatch_args"][-2:] == ["--nodes=2", "--array=1-3"]

    def test_defaults_sbatch(
        self, captured: Captured, tmp_path: Path, cluster: str
    ) -> None:
        append_user_config(
            '[defaults.sbatch]\nexclude = "n1"\nrequeue = true\n'
            f'\n[clusters.{cluster}.defaults.sbatch]\ncomment = "c"\n'
        )
        cli = _via_cli(captured, "--cluster", cluster, "--wrap", "x")
        mcp = _via_mcp(captured, cluster=cluster, command="x")
        assert mcp == cli
        assert "--exclude=n1" in mcp[1]["extra_sbatch_args"]

    def test_defaults_sbatch_suppressed_by_the_caller(
        self, captured: Captured, tmp_path: Path, cluster: str
    ) -> None:
        append_user_config('[defaults.sbatch]\nexclude = "n1"\n')
        cli = _via_cli(captured, "--cluster", cluster, "--wrap", "x", "--exclude=n2")
        mcp = _via_mcp(
            captured, cluster=cluster, command="x", sbatch_args=["--exclude=n2"]
        )
        assert mcp == cli
        assert mcp[1]["extra_sbatch_args"] == ["--exclude=n2"]
