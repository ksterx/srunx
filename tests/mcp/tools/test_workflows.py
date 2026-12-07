"""Tests for srunx.mcp.tools.workflows.

Covers all five workflow tools (``create_workflow`` / ``validate_workflow``
/ ``run_workflow`` / ``list_workflows`` / ``get_workflow``) plus the
sweep + mount-routing integration paths through ``run_workflow``.
"""

from __future__ import annotations

import contextlib
import functools
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import anyio
import pytest
import yaml

from srunx.mcp.tools.workflows import (
    create_workflow,
    get_workflow,
    list_workflows,
    validate_workflow,
)
from srunx.mcp.tools.workflows import run_workflow as run_workflow_tool
from srunx.runtime.workflow.control import RunKind


@pytest.fixture
def isolated_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    from srunx.observability.storage.connection import init_db

    db_path = init_db()
    yield db_path


def _write_workflow(tmp_path: Path) -> Path:
    data = {
        "name": "mcp_wf",
        "args": {"lr": 0.01, "seed": 1},
        "jobs": [
            {
                "name": "train",
                "command": ["echo", "train"],
                "environment": {"conda": "env"},
            }
        ],
    }
    path = tmp_path / "wf.yaml"
    path.write_text(yaml.dump(data))
    return path


class _FakeSweepRun:
    id = 77
    status = "completed"
    cell_count = 3
    cells_completed = 3
    cells_failed = 0
    cells_cancelled = 0


def run_workflow(*args: Any, wait_seconds: float = 30, **kwargs: Any) -> Any:
    """Call the async tool from sync tests; by default wait for the run to end."""
    return anyio.run(
        functools.partial(run_workflow_tool, *args, wait_seconds=wait_seconds, **kwargs)
    )


def _mock_sweep(orchestrator: MagicMock) -> MagicMock:
    """Configure a mocked ``SweepOrchestrator`` instance for ``run_workflow``."""
    orchestrator.materialize.return_value = 77
    orchestrator.arun_from_materialized = AsyncMock(return_value=_FakeSweepRun())
    return orchestrator


class TestValidateWorkflow:
    """Test validate_workflow tool."""

    def test_valid_workflow(self, tmp_path):
        workflow = {
            "name": "test_pipeline",
            "jobs": [
                {"name": "preprocess", "command": ["python", "preprocess.py"]},
                {
                    "name": "train",
                    "command": ["python", "train.py"],
                    "depends_on": ["preprocess"],
                },
            ],
        }
        yaml_file = tmp_path / "workflow.yaml"
        with open(yaml_file, "w") as f:
            yaml.dump(workflow, f)

        result = validate_workflow(str(yaml_file))
        assert result["success"] is True
        assert result["valid"] is True
        assert result["name"] == "test_pipeline"
        assert result["job_count"] == 2

    def test_nonexistent_file(self):
        result = validate_workflow("/nonexistent/path/workflow.yaml")
        assert result["success"] is False

    def test_invalid_yaml_structure(self, tmp_path):
        yaml_file = tmp_path / "bad.yaml"
        yaml_file.write_text("not: a: valid: workflow\n")

        result = validate_workflow(str(yaml_file))
        assert result["success"] is False

    def test_circular_dependency(self, tmp_path):
        workflow = {
            "name": "circular",
            "jobs": [
                {
                    "name": "a",
                    "command": ["echo", "a"],
                    "depends_on": ["b"],
                },
                {
                    "name": "b",
                    "command": ["echo", "b"],
                    "depends_on": ["a"],
                },
            ],
        }
        yaml_file = tmp_path / "circular.yaml"
        with open(yaml_file, "w") as f:
            yaml.dump(workflow, f)

        result = validate_workflow(str(yaml_file))
        assert result["success"] is False


class TestCreateWorkflow:
    """Test create_workflow tool."""

    def test_create_basic_workflow(self, tmp_path):
        output = str(tmp_path / "out.yaml")
        result = create_workflow(
            name="my_flow",
            jobs=[
                {"name": "step1", "command": ["echo", "hello"]},
                {
                    "name": "step2",
                    "command": ["echo", "world"],
                    "depends_on": ["step1"],
                },
            ],
            output_path=output,
        )
        assert result["success"] is True
        assert result["name"] == "my_flow"
        assert result["job_count"] == 2

        with open(output) as f:
            data = yaml.safe_load(f)
        assert data["name"] == "my_flow"
        assert len(data["jobs"]) == 2

    def test_python_arg_rejected(self, tmp_path):
        output = str(tmp_path / "out.yaml")
        result = create_workflow(
            name="my_flow",
            jobs=[{"name": "step1", "command": ["echo", "hello"]}],
            output_path=output,
            args={"bad_var": "python: import os; os.system('rm -rf /')"},
        )
        assert result["success"] is False
        assert "python:" in result["error"].lower()

    def test_python_arg_rejected_case_insensitive(self, tmp_path):
        output = str(tmp_path / "out.yaml")
        result = create_workflow(
            name="my_flow",
            jobs=[{"name": "step1", "command": ["echo", "hello"]}],
            output_path=output,
            args={"bad_var": "Python: some expression"},
        )
        assert result["success"] is False
        assert "python:" in result["error"].lower()

    def test_missing_name_in_job(self, tmp_path):
        output = str(tmp_path / "out.yaml")
        result = create_workflow(
            name="my_flow",
            jobs=[{"command": ["echo", "hello"]}],
            output_path=output,
            args={"some_var": "value"},
        )
        assert result["success"] is False
        assert "name" in result["error"].lower()

    def test_missing_command_in_job(self, tmp_path):
        output = str(tmp_path / "out.yaml")
        result = create_workflow(
            name="my_flow",
            jobs=[{"name": "step1"}],
            output_path=output,
            args={"some_var": "value"},
        )
        assert result["success"] is False
        assert (
            "command" in result["error"].lower()
            or "script_path" in result["error"].lower()
        )

    def test_with_args_and_default_project(self, tmp_path):
        output = str(tmp_path / "out.yaml")
        result = create_workflow(
            name="templated_flow",
            jobs=[
                {"name": "step1", "command": ["echo", "{{ base_dir }}"]},
            ],
            output_path=output,
            args={"base_dir": "/data/exp"},
            default_project="myproject",
        )
        assert result["success"] is True

        with open(output) as f:
            data = yaml.safe_load(f)
        assert data["args"]["base_dir"] == "/data/exp"
        assert data["default_project"] == "myproject"


class TestListWorkflows:
    """Test list_workflows tool."""

    def test_finds_workflows(self, tmp_path):
        workflow = {"name": "my_flow", "jobs": [{"name": "step1", "command": ["echo"]}]}
        wf_file = tmp_path / "flow.yaml"
        with open(wf_file, "w") as f:
            yaml.dump(workflow, f)

        other_file = tmp_path / "config.yaml"
        with open(other_file, "w") as f:
            yaml.dump({"key": "value"}, f)

        result = list_workflows(directory=str(tmp_path))
        assert result["success"] is True
        assert result["count"] == 1
        assert result["workflows"][0]["name"] == "my_flow"

    def test_skips_hidden_dirs(self, tmp_path):
        hidden = tmp_path / ".hidden"
        hidden.mkdir()
        wf_file = hidden / "flow.yaml"
        with open(wf_file, "w") as f:
            yaml.dump(
                {"name": "hidden", "jobs": [{"name": "a", "command": ["echo"]}]}, f
            )

        result = list_workflows(directory=str(tmp_path))
        assert result["success"] is True
        assert result["count"] == 0

    def test_empty_directory(self, tmp_path):
        result = list_workflows(directory=str(tmp_path))
        assert result["success"] is True
        assert result["count"] == 0

    def test_nonexistent_directory(self):
        result = list_workflows(directory="/nonexistent/dir/abc123")
        assert result["success"] is True
        assert result["count"] == 0


class TestRunWorkflowArgsOverride:
    """Test run_workflow args=... merge behaviour."""

    def test_args_override_reaches_runner(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.from_yaml"
        ) as from_yaml:
            mock_runner = MagicMock()
            mock_runner.run.return_value = {}
            mock_runner.workflow.name = "mcp_wf"
            from_yaml.return_value = mock_runner

            result = run_workflow(str(yaml_path), args={"lr": 0.5}, cluster="local")

        assert result["success"] is True
        call = from_yaml.call_args
        assert call.kwargs["args_override"] == {"lr": 0.5}

    def test_submission_context_none_reaches_runner(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        """MCP non-sweep path must forward ``submission_context=None``.

        Phase 1 MCP runs always pin the canonical render context to
        ``None`` (local SLURM, no mount translation). The kwarg is passed
        explicitly so tests can pin the contract between MCP and the
        canonical render entry.
        """
        yaml_path = _write_workflow(tmp_path)
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.from_yaml"
        ) as from_yaml:
            mock_runner = MagicMock()
            mock_runner.run.return_value = {}
            mock_runner.workflow.name = "mcp_wf"
            from_yaml.return_value = mock_runner

            result = run_workflow(str(yaml_path), cluster="local")

        assert result["success"] is True
        call = from_yaml.call_args
        assert "submission_context" in call.kwargs
        assert call.kwargs["submission_context"] is None

    def test_python_prefix_rejected_in_args(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        result = run_workflow(
            str(yaml_path), args={"cmd": "python: os.system('x')"}, cluster="local"
        )
        assert result["success"] is False
        assert "python:" in result["error"]


class TestRunWorkflowSweep:
    """Test run_workflow sweep dispatch."""

    def test_sweep_dispatch_returns_sweep_run_id(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)

        with patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls:
            mock_orch = MagicMock()
            _mock_sweep(mock_orch)
            orch_cls.return_value = mock_orch

            result = run_workflow(
                str(yaml_path),
                sweep={
                    "matrix": {"lr": [0.1, 0.01, 0.001]},
                    "max_parallel": 4,
                },
                cluster="local",
            )

        assert result["success"] is True, result
        assert result["sweep_run_id"] == 77
        assert result["cell_count"] == 3
        kwargs = orch_cls.call_args.kwargs
        assert kwargs["submission_source"] == "mcp"
        # Phase 1: MCP sweep cells always run with no mount translation.
        assert "submission_context" in kwargs
        assert kwargs["submission_context"] is None

    def test_sweep_dry_run_never_submits(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        """A sweep with dry_run=True previews cells; it must not run them."""
        yaml_path = _write_workflow(tmp_path)
        data = yaml.safe_load(yaml_path.read_text())
        data["args"]["dataset"] = "cifar10"  # untouched by matrix and override
        yaml_path.write_text(yaml.dump(data))

        with patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls:
            result = run_workflow(
                str(yaml_path),
                sweep={"matrix": {"lr": [0.1, 0.01]}, "max_parallel": 2},
                args={"seed": 7},
                dry_run=True,
                cluster="local",
            )

        assert result["success"] is True, result
        assert result["dry_run"] is True
        assert result["cell_count"] == 2
        # YAML args are the base, the ``args`` override wins, the matrix wins last.
        assert result["cells"] == [
            {"lr": 0.1, "seed": 7, "dataset": "cifar10"},
            {"lr": 0.01, "seed": 7, "dataset": "cifar10"},
        ]
        orch_cls.return_value.run.assert_not_called()

    def test_python_prefix_rejected_in_sweep_matrix(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        result = run_workflow(
            str(yaml_path),
            sweep={
                "matrix": {"cmd": ["python: os.system('x')"]},
                "max_parallel": 2,
            },
            cluster="local",
        )
        assert result["success"] is False
        assert "python:" in result["error"]


class TestRunWorkflowDryRunIsInert:
    """``dry_run=True`` previews only: no rows, no pool, no run, no scheduler."""

    @staticmethod
    def _row_counts() -> tuple[int, int]:
        from srunx.observability.storage.connection import open_connection

        conn = open_connection()
        try:
            runs = conn.execute("SELECT COUNT(*) FROM workflow_runs").fetchone()[0]
            sweeps = conn.execute("SELECT COUNT(*) FROM sweep_runs").fetchone()[0]
        finally:
            conn.close()
        return runs, sweeps

    def test_plain_local_dry_run_creates_nothing(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        with (
            patch("srunx.runtime.workflow.runner.WorkflowRunner.run") as run,
            patch("srunx.slurm.ssh_executor.SlurmSSHExecutorPool") as pool_cls,
            patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls,
        ):
            result = run_workflow(str(yaml_path), dry_run=True, cluster="local")

        assert result["success"] is True, result
        assert result["dry_run"] is True
        run.assert_not_called()
        pool_cls.assert_not_called()
        orch_cls.assert_not_called()
        assert self._row_counts() == (0, 0)

    def test_plain_ssh_dry_run_builds_no_pool(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        _write_user_config()
        root = _write_project(tmp_path)
        yaml_path = _write_workflow(tmp_path)

        with (
            patch("srunx.slurm.clients.ssh.SlurmSSHClient.__init__", return_value=None),
            patch(
                "srunx.slurm.clients.ssh.SlurmSSHClient.connection_spec",
                new=MagicMock(),
            ),
            patch("srunx.slurm.ssh_executor.SlurmSSHExecutorPool") as pool_cls,
            patch("srunx.runtime.workflow.runner.WorkflowRunner.run") as run,
        ):
            result = run_workflow(
                str(yaml_path),
                dry_run=True,
                cluster="pyxis",
                project=str(root),
                mount="cookbook2",
            )

        assert result["success"] is True, result
        assert result["dry_run"] is True
        pool_cls.assert_not_called()
        run.assert_not_called()
        assert self._row_counts() == (0, 0)

    def test_plain_ssh_dry_run_still_runs_script_root_guard(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        _write_user_config()
        root = _write_project(tmp_path)
        escape = tmp_path / "escape.sh"
        escape.write_text("#!/bin/bash\necho hi\n")
        wf = {
            "name": "shell_wf",
            "jobs": [{"name": "bad", "template": "shell", "script_path": str(escape)}],
        }
        yaml_path = tmp_path / "shell_wf.yaml"
        yaml_path.write_text(yaml.dump(wf))

        with (
            patch("srunx.slurm.clients.ssh.SlurmSSHClient.__init__", return_value=None),
            patch("srunx.slurm.ssh_executor.SlurmSSHExecutorPool") as pool_cls,
        ):
            result = run_workflow(
                str(yaml_path),
                dry_run=True,
                cluster="pyxis",
                project=str(root),
                mount="cookbook2",
            )

        assert result["success"] is False
        pool_cls.assert_not_called()

    def test_sweep_dry_run_creates_nothing(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        with patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls:
            result = run_workflow(
                str(yaml_path),
                sweep={"matrix": {"lr": [0.1, 0.01]}, "max_parallel": 2},
                dry_run=True,
                cluster="local",
            )

        assert result["success"] is True, result
        orch_cls.assert_not_called()
        assert self._row_counts() == (0, 0)

    @pytest.mark.parametrize("sweep", [False, True])
    def test_dry_run_starts_no_background_run_and_takes_no_run_lock(
        self, tmp_path: Path, isolated_db: Path, sweep: bool
    ) -> None:

        yaml_path = _write_workflow(tmp_path)
        extra: dict[str, Any] = {}
        if sweep:
            extra["sweep"] = {"matrix": {"lr": [0.1, 0.01]}, "max_parallel": 2}
        threads_before = set(threading.enumerate())
        with (
            patch(
                "srunx.runtime.workflow.background.BackgroundRunRegistry.start"
            ) as start,
            patch("srunx.runtime.workflow.run_lock.run_creation_lock") as creation,
            patch("srunx.runtime.workflow.run_lock.acquire_run_lock") as acquire,
        ):
            result = run_workflow(
                str(yaml_path), dry_run=True, cluster="local", **extra
            )

        assert result["success"] is True, result
        assert result["dry_run"] is True
        assert "run_id" not in result and "sweep_run_id" not in result
        start.assert_not_called()
        creation.assert_not_called()
        acquire.assert_not_called()
        new_threads = set(threading.enumerate()) - threads_before
        assert not [t for t in new_threads if t.name.startswith("srunx-")]
        assert _run_lock_files() == []
        assert self._row_counts() == (0, 0)


class TestRunWorkflowBackwardCompat:
    def test_positional_only_call_still_works(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.from_yaml"
        ) as from_yaml:
            mock_runner = MagicMock()
            mock_runner.run.return_value = {}
            mock_runner.workflow.name = "mcp_wf"
            from_yaml.return_value = mock_runner

            result = run_workflow(str(yaml_path), cluster="local")
        assert result["success"] is True


class TestRunWorkflowExplicitCluster:
    def test_missing_cluster_returns_error(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        """MCP never falls back to ``default_cluster``."""
        yaml_path = _write_workflow(tmp_path)
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.from_yaml"
        ) as from_yaml:
            result = run_workflow(str(yaml_path))
        assert result["success"] is False
        assert "cluster" in result["error"].lower()
        from_yaml.assert_not_called()

    def test_cluster_defaults_activated(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        """The chosen cluster's defaults are active while the workflow loads."""
        from srunx.common.config import get_config

        _write_user_config(
            extra='[clusters.local.defaults.resources]\npartition = "gpu"\n'
        )
        yaml_path = _write_workflow(tmp_path)
        seen: list[str | None] = []

        def fake_from_yaml(*args, **kwargs):
            seen.append(get_config().resources.partition)
            runner = MagicMock()
            runner.run.return_value = {}
            runner.workflow.name = "mcp_wf"
            return runner

        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.from_yaml",
            side_effect=fake_from_yaml,
        ):
            result = run_workflow(str(yaml_path), cluster="local")
        assert result["success"] is True, result
        assert seen == ["gpu"]


def _write_user_config(extra: str = "") -> None:
    import os

    from srunx.common.config import clear_settings_cache

    path = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
    path.write_text(
        'default_cluster = "local"\n\n'
        "[clusters.local]\n"
        'transport = "local"\n\n'
        "[clusters.pyxis]\n"
        'transport = "ssh"\n'
        'hostname = "pyxis.example.com"\n'
        'username = "u"\n\n' + extra
    )
    clear_settings_cache()


def _write_project(tmp_path: Path, name: str = "cookbook2") -> Path:
    from srunx.common.config import clear_settings_cache

    root = tmp_path / name
    (root / ".srunx").mkdir(parents=True, exist_ok=True)
    (root / ".srunx" / "config.toml").write_text(
        f'name = "{name}"\n\n[clusters.pyxis]\nremote_dir = "/home/remote/{name}"\n'
    )
    clear_settings_cache()
    return root


class TestRunWorkflowClusterRouting:
    """``cluster='<ssh cluster>'`` threads MCP runs through the SSH adapter.

    ``mount`` picks the path-translation root among the *project's* mounts
    on that cluster; it requires an SSH cluster.
    """

    def test_mount_with_local_cluster_returns_error(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        result = run_workflow(str(yaml_path), cluster="local", mount="cookbook2")
        assert result["success"] is False
        assert "mount requires an SSH cluster" in result["error"]

    def test_unknown_cluster_returns_error(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        result = run_workflow(str(yaml_path), cluster="pyxis", mount="cookbook2")
        assert result["success"] is False
        assert "pyxis" in result["error"]

    def test_mount_name_not_in_project_returns_error(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        _write_user_config()
        root = _write_project(tmp_path, name="other")
        yaml_path = _write_workflow(tmp_path)
        with patch("srunx.slurm.clients.ssh.SlurmSSHClient.__init__") as init:
            result = run_workflow(
                str(yaml_path), cluster="pyxis", project=str(root), mount="cookbook2"
            )
        assert result["success"] is False
        assert "cookbook2" in result["error"]
        init.assert_not_called()

    def test_routes_sweep_through_pool(self, tmp_path: Path, isolated_db: Path) -> None:
        _write_user_config()
        root = _write_project(tmp_path)
        yaml_path = _write_workflow(tmp_path)

        with (
            patch(
                "srunx.slurm.clients.ssh.SlurmSSHClient.__init__", return_value=None
            ) as adapter_init,
            patch(
                "srunx.slurm.clients.ssh.SlurmSSHClient.connection_spec",
                new=MagicMock(),
            ),
            patch("srunx.slurm.ssh_executor.SlurmSSHExecutorPool") as pool_cls,
            patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls,
        ):
            mock_pool = MagicMock()
            pool_cls.return_value = mock_pool
            mock_orch = MagicMock()
            _mock_sweep(mock_orch)
            orch_cls.return_value = mock_orch

            result = run_workflow(
                str(yaml_path),
                sweep={"matrix": {"lr": [0.1, 0.01]}, "max_parallel": 2},
                cluster="pyxis",
                project=str(root),
                mount="cookbook2",
            )

        assert result["success"] is True, result
        assert result["sweep_run_id"] == 77
        adapter_init.assert_called_once()
        assert adapter_init.call_args.kwargs["profile_name"] == "pyxis"
        pool_cls.assert_called_once()
        orch_kwargs = orch_cls.call_args.kwargs
        assert orch_kwargs["executor_factory"] is mock_pool.lease
        ctx = orch_kwargs["submission_context"]
        assert ctx is not None
        assert ctx.mount_name == "cookbook2"
        assert ctx.default_work_dir == "/home/remote/cookbook2"
        mock_pool.close.assert_called_once()

    def test_routes_non_sweep_through_pool(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        _write_user_config()
        root = _write_project(tmp_path)
        yaml_path = _write_workflow(tmp_path)

        with (
            patch("srunx.slurm.clients.ssh.SlurmSSHClient.__init__", return_value=None),
            patch(
                "srunx.slurm.clients.ssh.SlurmSSHClient.connection_spec",
                new=MagicMock(),
            ),
            patch("srunx.slurm.ssh_executor.SlurmSSHExecutorPool") as pool_cls,
            patch(
                "srunx.runtime.workflow.runner.WorkflowRunner.from_yaml"
            ) as from_yaml,
        ):
            mock_pool = MagicMock()
            pool_cls.return_value = mock_pool
            mock_runner = MagicMock()
            mock_runner.workflow.name = "mcp_wf"
            mock_runner.run.return_value = {}
            from_yaml.return_value = mock_runner

            result = run_workflow(
                str(yaml_path), cluster="pyxis", project=str(root), mount="cookbook2"
            )

        assert result["success"] is True, result
        pool_cls.assert_called_once()
        run_call_kwargs = from_yaml.call_args_list[-1].kwargs
        assert run_call_kwargs["executor_factory"] is mock_pool.lease
        assert run_call_kwargs["submission_context"].mount_name == "cookbook2"
        mock_pool.close.assert_called_once()

    def test_rejects_shell_job_escaping_mount_root(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        """ShellJob ``script_path`` outside mount local root → error."""
        _write_user_config()
        root = _write_project(tmp_path)
        escape = tmp_path / "escape.sh"
        escape.write_text("#!/bin/bash\necho hi\n")
        wf = {
            "name": "shell_wf",
            "jobs": [
                {
                    "name": "bad",
                    "template": "shell",
                    "script_path": str(escape),
                }
            ],
        }
        yaml_path = tmp_path / "shell_wf.yaml"
        yaml_path.write_text(yaml.dump(wf))

        with patch(
            "srunx.slurm.clients.ssh.SlurmSSHClient.__init__", return_value=None
        ):
            result = run_workflow(
                str(yaml_path), cluster="pyxis", project=str(root), mount="cookbook2"
            )

        assert result["success"] is False
        assert "outside allowed directories" in result["error"]


class TestPythonPrefixInSweep:
    """``python:`` values are refused on every path before anything is evaluated."""

    BAD = "python: 1 + 1"

    @pytest.fixture(autouse=True)
    def _nothing_evaluated(self, monkeypatch: pytest.MonkeyPatch):
        def boom(*a, **k):
            raise AssertionError("loader / evaluator must not run")

        monkeypatch.setattr(
            "srunx.runtime.workflow.runner.WorkflowRunner.from_yaml", boom
        )
        monkeypatch.setattr("srunx.runtime.workflow.safe_eval._safe_eval", boom)

    @staticmethod
    def _write(tmp_path: Path, **extra) -> Path:
        data = {
            "name": "w",
            "args": {"lr": 1},
            "jobs": [{"name": "t", "command": ["echo", "{{ lr }}"]}],
            **extra,
        }
        path = tmp_path / "w.yaml"
        path.write_text(yaml.dump(data))
        return path

    @staticmethod
    def _calls(path: Path, **kw):
        return {
            "validate": lambda: validate_workflow(str(path), **kw),
            "run": lambda: run_workflow(str(path), cluster="local", **kw),
            "dry_run": lambda: run_workflow(
                str(path), cluster="local", dry_run=True, **kw
            ),
        }

    @pytest.mark.parametrize("mode", ["validate", "run", "dry_run"])
    def test_yaml_matrix_rejected(self, tmp_path, isolated_db, mode):
        path = self._write(
            tmp_path, sweep={"matrix": {"lr": [1, self.BAD]}, "max_parallel": 1}
        )
        result = self._calls(path)[mode]()
        assert result["success"] is False
        assert "python:" in result["error"]
        assert result["error_code"] == "usage_error"

    @pytest.mark.parametrize("mode", ["validate", "run", "dry_run"])
    def test_tool_matrix_rejected(self, tmp_path, isolated_db, mode):
        path = self._write(tmp_path)
        result = self._calls(path, sweep={"matrix": {"lr": [self.BAD]}})[mode]()
        assert result["success"] is False
        assert "python:" in result["error"]

    @pytest.mark.parametrize("mode", ["validate", "run", "dry_run"])
    def test_expanded_cell_arg_rejected(self, tmp_path, isolated_db, mode, monkeypatch):
        """Defence in depth: whatever the merge produced is checked too."""
        from srunx.runtime.workflow.prep import PreparedWorkflow

        path = self._write(tmp_path)
        prepared = PreparedWorkflow(
            yaml_file=path,
            workflow_data={},
            args_override={},
            sweep_spec=None,
            cell_args=[{"lr": 1}, {"lr": self.BAD}],
        )
        monkeypatch.setattr(
            "srunx.mcp.tools.workflows.prepare_workflow", lambda *a, **k: prepared
        )
        result = self._calls(path)[mode]()
        assert result["success"] is False
        assert "python:" in result["error"]


def _write_sweep_workflow(tmp_path: Path, **extra) -> Path:
    data = {
        "name": "mcp_sweep",
        "args": {"lr": 0.01, "seed": 1},
        "sweep": {"matrix": {"lr": [0.1, 0.2]}, "max_parallel": 3},
        "jobs": [{"name": "train", "command": ["echo", "{{ lr }}"]}],
        **extra,
    }
    path = tmp_path / "sweep.yaml"
    path.write_text(yaml.dump(data))
    return path


class TestRunWorkflowParity:
    """MCP ``run_workflow`` loads, syncs and locks like ``srunx flow run``."""

    # -- local: preparation parity -----------------------------------------

    def test_yaml_sweep_alone_is_merged(self, tmp_path: Path, isolated_db: Path):
        yaml_path = _write_sweep_workflow(tmp_path)
        with patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls:
            _mock_sweep(orch_cls.return_value)
            result = run_workflow(str(yaml_path), cluster="local")
        assert result["success"] is True, result
        assert result["sweep_run_id"] == 77
        spec = orch_cls.call_args.kwargs["sweep_spec"]
        assert spec.matrix == {"lr": [0.1, 0.2]}
        assert spec.max_parallel == 3
        assert orch_cls.call_args.kwargs["submission_source"] == "mcp"

    def test_tool_sweep_merges_over_yaml(self, tmp_path: Path, isolated_db: Path):
        yaml_path = _write_sweep_workflow(tmp_path)
        with patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls:
            _mock_sweep(orch_cls.return_value)
            result = run_workflow(
                str(yaml_path),
                sweep={"matrix": {"lr": [9], "seed": [1, 2]}, "fail_fast": True},
                cluster="local",
            )
        assert result["success"] is True, result
        spec = orch_cls.call_args.kwargs["sweep_spec"]
        assert spec.matrix == {"lr": [9], "seed": [1, 2]}
        assert spec.fail_fast is True
        assert spec.max_parallel == 3  # the YAML value stays

    def test_tool_sweep_defaults_max_parallel(self, tmp_path: Path, isolated_db: Path):
        yaml_path = _write_workflow(tmp_path)
        with patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls:
            _mock_sweep(orch_cls.return_value)
            run_workflow(
                str(yaml_path), sweep={"matrix": {"lr": [1, 2]}}, cluster="local"
            )
        assert orch_cls.call_args.kwargs["sweep_spec"].max_parallel == 4

    def test_dry_run_previews_the_yaml_sweep(self, tmp_path: Path, isolated_db: Path):
        yaml_path = _write_sweep_workflow(tmp_path)
        result = run_workflow(str(yaml_path), dry_run=True, cluster="local")
        assert result["success"] is True, result
        assert result["cell_count"] == 2

    def test_single_job_reaches_loader_and_run(self, tmp_path: Path, isolated_db: Path):
        yaml_path = _write_workflow(tmp_path)
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.from_yaml"
        ) as from_yaml:
            runner = MagicMock()
            runner.run.return_value = {}
            runner.workflow.name = "mcp_wf"
            from_yaml.return_value = runner
            run_workflow(str(yaml_path), single_job="train", cluster="local")
        assert from_yaml.call_args.kwargs["single_job"] == "train"
        assert runner.run.call_args.kwargs["single_job"] == "train"

    def test_plain_run_is_recorded_as_mcp(self, tmp_path: Path, isolated_db: Path):
        yaml_path = _write_workflow(tmp_path)
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.from_yaml"
        ) as from_yaml:
            runner = MagicMock()
            runner.run.return_value = {}
            runner.workflow.name = "mcp_wf"
            from_yaml.return_value = runner
            run_workflow(str(yaml_path), cluster="local")
        assert runner.run.call_args.kwargs["triggered_by"] == "mcp"

    def test_plain_run_row_has_triggered_by_mcp(
        self, tmp_path: Path, isolated_db: Path
    ):
        from srunx.domain import JobStatus
        from srunx.observability.storage.connection import open_connection

        yaml_path = _write_workflow(tmp_path)

        def fake_run(job, **_kw):
            job.job_id = 5
            job.status = JobStatus.COMPLETED
            return job

        with patch("srunx.runtime.workflow.runner.Slurm") as slurm_cls:
            slurm_cls.return_value.run.side_effect = fake_run
            result = run_workflow(str(yaml_path), cluster="local")
        assert result["success"] is True, result
        conn = open_connection()
        try:
            rows = conn.execute("SELECT triggered_by FROM workflow_runs").fetchall()
        finally:
            conn.close()
        assert [r[0] for r in rows] == ["mcp"]

    # -- ssh: sync, lock, in place -----------------------------------------

    @pytest.fixture
    def ssh(self, tmp_path: Path, isolated_db: Path, monkeypatch: pytest.MonkeyPatch):
        """An SSH cluster ``pyxis`` with one mount and a recording sync session."""
        from types import SimpleNamespace

        from srunx.domain import JobStatus
        from srunx.runtime.rendering import SubmissionRenderContext
        from srunx.ssh.core.config import ConfigManager, MountConfig, ServerProfile
        from srunx.transport.registry import TransportHandle

        _write_user_config()
        mount_local = tmp_path / "proj"
        mount_local.mkdir()
        key = tmp_path / "id"
        key.write_text("k")
        profile = ServerProfile(
            hostname="h",
            username="u",
            key_filename=str(key),
            mounts=(
                MountConfig(name="ml", local=str(mount_local), remote="/r/ml"),
                MountConfig(name="other", local=str(tmp_path / "o"), remote="/r/o"),
            ),
        )
        monkeypatch.setattr(ConfigManager, "get_profile", lambda self, n: profile)

        executor = MagicMock(name="executor")

        def fake_run(job, **kwargs):
            executor.contexts.append(kwargs.get("submission_context"))
            job.job_id = 42
            job.status = JobStatus.COMPLETED
            return job

        executor.contexts = []
        executor.run.side_effect = fake_run
        executor.get_job_output_detailed.return_value = {
            "found_files": [],
            "output": "",
            "error": "",
            "primary_log": None,
            "slurm_log_dir": None,
            "searched_dirs": [],
        }

        class _CM:
            def __enter__(self):
                return executor

            def __exit__(self, *exc):
                return None

        pool = MagicMock(name="pool")
        handle = TransportHandle(
            scheduler_key="ssh:pyxis",
            profile_name="pyxis",
            transport_type="ssh",
            job_ops=MagicMock(),
            queue_client=MagicMock(),
            executor_factory=lambda: _CM(),
            submission_context=SubmissionRenderContext(
                mount_name=None, mounts=tuple(profile.mounts), default_work_dir=None
            ),
            cluster_name="pyxis",
        )
        built: list[dict] = []

        def fake_build(profile_name, **kwargs):
            built.append(kwargs)
            return handle, pool

        monkeypatch.setattr("srunx.transport.registry._build_ssh_handle", fake_build)

        sessions: list[dict] = []
        state: dict = {"fail": None}

        @contextlib.contextmanager
        def fake_session(**kwargs):
            if state["fail"] is not None:
                raise state["fail"]
            sessions.append(kwargs)
            yield SimpleNamespace(performed=kwargs["sync_required"])

        monkeypatch.setattr("srunx.sync.service.mount_sync_session", fake_session)

        script = mount_local / "step.sbatch"
        script.write_text("#!/bin/bash\necho hi\n")
        script2 = mount_local / "step2.sbatch"
        script2.write_text("#!/bin/bash\necho hi\n")
        wf = tmp_path / "shell.yaml"
        wf.write_text(
            yaml.dump(
                {
                    "name": "shell_wf",
                    "jobs": [
                        {"name": "a", "path": str(script)},
                        {"name": "b", "path": str(script2), "depends_on": ["a"]},
                    ],
                }
            )
        )
        return SimpleNamespace(
            yaml=wf,
            executor=executor,
            pool=pool,
            sessions=sessions,
            state=state,
            built=built,
            profile=profile,
            tmp=tmp_path,
        )

    @staticmethod
    def _call(ssh, **kw):
        return run_workflow(str(ssh.yaml), cluster="pyxis", **kw)

    def test_unapproved_target_needs_approval_and_syncs_nothing(self, ssh):
        result = self._call(ssh)
        assert result["success"] is False
        assert result["error_code"] == "needs_approval"
        assert result["target"] == {
            "cluster": "pyxis",
            "local": ssh.profile.mounts[0].local,
            "remote": "/r/ml",
        }
        assert ssh.sessions == []
        ssh.executor.run.assert_not_called()

    def test_approve_new_target_syncs_once_per_mount_and_runs(self, ssh):
        result = self._call(ssh, approve_new_target=True)
        assert result["success"] is True, result
        assert len(ssh.sessions) == 1  # two ShellJobs, one mount, one sync
        assert ssh.sessions[0]["mount"].name == "ml"
        assert ssh.sessions[0]["sync_required"] is True
        assert ssh.sessions[0]["assume_yes"] is True
        assert ssh.executor.run.call_count == 2

    def test_approved_target_needs_no_flag(self, ssh):
        from srunx.sync import approval

        approval.approve("pyxis", "/r/ml")
        result = self._call(ssh)
        assert result["success"] is True, result
        assert ssh.sessions[0]["assume_yes"] is False

    def test_no_sync_still_holds_the_lock_and_needs_no_approval(self, ssh):
        result = self._call(ssh, sync=False)
        assert result["success"] is True, result
        assert len(ssh.sessions) == 1
        assert ssh.sessions[0]["sync_required"] is False

    def test_gitignored_script_is_refused_only_when_syncing(self, ssh, monkeypatch):
        """#266: a synced run would never upload the script; ``sync=False``
        uses the remote copy as is."""
        monkeypatch.setattr("srunx.sync.gitignore.push_skips", lambda *a: True)
        refused = self._call(ssh, approve_new_target=True)
        assert refused["success"] is False
        assert refused["error_code"] == "usage_error"
        assert "git-ignored" in refused["error"]
        assert ssh.sessions == []

        result = self._call(ssh, sync=False)
        assert result["success"] is True, result
        assert ssh.sessions[0]["sync_required"] is False

    def test_jobs_run_in_place_under_the_locks(self, ssh):
        result = self._call(ssh, sync=False)
        assert result["success"] is True, result
        contexts = ssh.executor.contexts
        assert contexts and all(c.allow_in_place for c in contexts)
        assert all(c.locked_mount_names == ("ml",) for c in contexts)

    def test_lock_timeout_is_structured(self, ssh):
        from srunx.sync.lock import SyncLockTimeoutError

        ssh.state["fail"] = SyncLockTimeoutError(Path("/x/lock"), 1.0)
        result = self._call(ssh, sync=False)
        assert result["success"] is False
        assert result["error_code"] == "lock_timeout"
        assert result["lock_path"] == "/x/lock"
        ssh.executor.run.assert_not_called()

    def test_body_failure_is_not_reported_as_sync_failure(self, ssh):
        ssh.executor.run.side_effect = RuntimeError("SLURM rejected the job")
        result = self._call(ssh, sync=False)
        assert result["success"] is False
        assert "SLURM rejected" in result["error"]
        assert result.get("error_code") != "sync_failed"

    def test_sweep_locks_the_union_of_cell_mounts(self, ssh):
        other = Path(ssh.profile.mounts[1].local)
        other.mkdir()
        (other / "run.sh").write_text("#!/bin/bash\n")
        ml = Path(ssh.profile.mounts[0].local)
        (ml / "run.sh").write_text("#!/bin/bash\n")
        wf = ssh.tmp / "sweep_shell.yaml"
        wf.write_text(
            yaml.dump(
                {
                    "name": "sw",
                    "args": {"d": str(ml)},
                    "jobs": [{"name": "s", "path": "{{ d }}/run.sh"}],
                    "sweep": {
                        "matrix": {"d": [str(ml), str(other)]},
                        "max_parallel": 2,
                    },
                }
            )
        )
        with patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls:
            _mock_sweep(orch_cls.return_value)
            result = run_workflow(
                str(wf), cluster="pyxis", sync=False, approve_new_target=True
            )
        assert result["success"] is True, result
        assert [s["mount"].name for s in ssh.sessions] == ["ml", "other"]
        ctx = orch_cls.call_args.kwargs["submission_context"]
        assert ctx.allow_in_place is True
        assert ctx.locked_mount_names == ("ml", "other")
        assert ssh.built[0]["pool_size"] == 2

    def test_sweep_pool_covers_independent_jobs_of_a_cell(self, ssh):
        wf = ssh.tmp / "sweep_two_jobs.yaml"
        wf.write_text(
            yaml.dump(
                {
                    "name": "sw",
                    "args": {"lr": 0.1},
                    "jobs": [
                        {"name": "a", "command": ["echo", "a"]},
                        {"name": "b", "command": ["echo", "b"]},
                    ],
                    "sweep": {"matrix": {"lr": [0.1, 0.01]}, "max_parallel": 1},
                }
            )
        )
        with patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls:
            _mock_sweep(orch_cls.return_value)
            result = run_workflow(
                str(wf), cluster="pyxis", sync=False, approve_new_target=True
            )
        assert result["success"] is True, result
        assert ssh.built[0]["pool_size"] == 2

    def test_mount_held_by_another_run_is_busy_before_any_lock(self, ssh):
        from srunx.runtime.workflow.background import REGISTRY, MountOwner

        release = REGISTRY.claim_mount(
            "pyxis",
            "ml",
            owner=MountOwner(tool="run_workflow", kind="workflow", run_id=4),
        )
        try:
            result = self._call(ssh, sync=False)
        finally:
            release()
        assert result["success"] is False
        assert result["error_code"] == "mount_busy"
        assert result["held_by"] == {
            "tool": "run_workflow",
            "kind": "workflow",
            "run_id": 4,
        }
        assert ssh.sessions == []
        ssh.executor.run.assert_not_called()
        assert _rows("SELECT id FROM workflow_runs") == []

    def test_dry_run_takes_no_lock_and_opens_no_transport(self, ssh):
        result = self._call(ssh, dry_run=True)
        assert result["success"] is True, result
        assert ssh.sessions == []
        assert ssh.built == []


class TestRunWorkflowNotification:
    """``endpoint`` + ``preset`` are resolved before any submission."""

    @staticmethod
    def _endpoint(name: str = "primary", disabled: bool = False) -> int:
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.endpoints import (
            EndpointRepository,
        )

        with initialized_connection() as conn:
            repo = EndpointRepository(conn)
            eid = repo.create("slack_webhook", name, {"webhook_url": "https://x"})
            if disabled:
                repo.disable(eid)
        return eid

    @staticmethod
    def _rows(sql: str) -> list[tuple]:
        from srunx.observability.storage.connection import open_connection

        conn = open_connection()
        try:
            return [tuple(r) for r in conn.execute(sql).fetchall()]
        finally:
            conn.close()

    @staticmethod
    def _fake_slurm(slurm_cls: MagicMock) -> None:
        from srunx.domain import JobStatus

        def fake_run(job, **_kw):
            job.job_id = 5
            job.status = JobStatus.COMPLETED
            return job

        slurm_cls.return_value.run.side_effect = fake_run

    @pytest.mark.parametrize(
        ("kwargs", "code"),
        [
            ({"endpoint": "missing"}, "endpoint_not_found"),
            ({"endpoint": "off"}, "endpoint_disabled"),
            ({"endpoint": "primary", "preset": "bogus"}, "invalid_preset"),
            ({"endpoint": "primary", "preset": "digest"}, "unsupported_preset"),
        ],
    )
    def test_bad_endpoint_errors_before_any_submission(
        self, tmp_path: Path, isolated_db: Path, kwargs, code
    ):
        self._endpoint("primary")
        self._endpoint("off", disabled=True)
        yaml_path = _write_workflow(tmp_path)
        with (
            patch("srunx.runtime.workflow.runner.Slurm") as slurm_cls,
            patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls,
        ):
            result = run_workflow(str(yaml_path), cluster="local", **kwargs)
            sweep_result = run_workflow(
                str(yaml_path),
                cluster="local",
                sweep={"matrix": {"lr": [1, 2]}},
                **kwargs,
            )
        assert result["success"] is False
        assert result["error_code"] == code
        assert sweep_result["error_code"] == code
        slurm_cls.return_value.run.assert_not_called()
        orch_cls.assert_not_called()
        assert self._rows("SELECT id FROM workflow_runs") == []

    def test_plain_run_opens_a_workflow_run_watch_and_subscription(
        self, tmp_path: Path, isolated_db: Path
    ):
        eid = self._endpoint()
        yaml_path = _write_workflow(tmp_path)
        with patch("srunx.runtime.workflow.runner.Slurm") as slurm_cls:
            self._fake_slurm(slurm_cls)
            result = run_workflow(
                str(yaml_path),
                cluster="local",
                endpoint="primary",
                preset="running_and_terminal",
            )
        assert result["success"] is True, result
        runs = self._rows("SELECT id, triggered_by FROM workflow_runs")
        assert len(runs) == 1
        run_id, trig = runs[0]
        assert trig == "mcp"
        watches = self._rows("SELECT id, kind, target_ref FROM watches")
        assert [(w[1], w[2]) for w in watches] == [
            ("workflow_run", f"workflow_run:{run_id}")
        ]
        subs = self._rows("SELECT watch_id, endpoint_id, preset FROM subscriptions")
        assert subs == [(watches[0][0], eid, "running_and_terminal")]

    def test_omitted_preset_uses_the_configured_default(
        self, tmp_path: Path, isolated_db: Path
    ):
        from tests.conftest import append_user_config

        self._endpoint()
        append_user_config('[notifications]\ndefault_preset = "all"\n')
        yaml_path = _write_workflow(tmp_path)
        with patch("srunx.runtime.workflow.runner.Slurm") as slurm_cls:
            self._fake_slurm(slurm_cls)
            result = run_workflow(str(yaml_path), cluster="local", endpoint="primary")
        assert result["success"] is True, result
        subs = self._rows("SELECT preset FROM subscriptions")
        assert subs == [("all",)]

    def test_plain_run_without_endpoint_opens_no_watch(
        self, tmp_path: Path, isolated_db: Path
    ):
        yaml_path = _write_workflow(tmp_path)
        with patch("srunx.runtime.workflow.runner.Slurm") as slurm_cls:
            self._fake_slurm(slurm_cls)
            run_workflow(str(yaml_path), cluster="local")
        assert self._rows("SELECT id FROM watches") == []

    def test_sweep_passes_endpoint_to_the_orchestrator_only(
        self, tmp_path: Path, isolated_db: Path
    ):
        eid = self._endpoint()
        yaml_path = _write_workflow(tmp_path)
        with patch("srunx.runtime.sweep.orchestrator.SweepOrchestrator") as orch_cls:
            _mock_sweep(orch_cls.return_value)
            result = run_workflow(
                str(yaml_path),
                cluster="local",
                sweep={"matrix": {"lr": [1, 2]}},
                endpoint="primary",
                preset="all",
            )
        assert result["success"] is True, result
        assert orch_cls.call_args.kwargs["endpoint_id"] == eid
        assert orch_cls.call_args.kwargs["preset"] == "all"
        assert self._rows("SELECT id FROM watches") == []  # no per-run watch here

    def test_default_endpoint_name_is_never_read(
        self, tmp_path: Path, isolated_db: Path, monkeypatch: pytest.MonkeyPatch
    ):
        self._endpoint("primary")
        _write_user_config(extra='[notifications]\ndefault_endpoint_name = "primary"\n')
        yaml_path = _write_workflow(tmp_path)
        with patch("srunx.runtime.workflow.runner.Slurm") as slurm_cls:
            self._fake_slurm(slurm_cls)
            run_workflow(str(yaml_path), cluster="local")
        assert self._rows("SELECT id FROM watches") == []


class TestValidateWorkflowCells:
    @staticmethod
    def _sweep_yaml(tmp_path: Path) -> Path:
        # Only the third cell (dep=ghost) is broken.
        data = {
            "name": "cells",
            "args": {"dep": "t"},
            "jobs": [
                {"name": "t", "command": ["echo", "x"]},
                {"name": "u", "command": ["echo", "x"], "depends_on": ["{{ dep }}"]},
            ],
            "sweep": {"matrix": {"dep": ["t", "t", "ghost", "t"]}, "max_parallel": 2},
        }
        path = tmp_path / "cells.yaml"
        path.write_text(yaml.dump(data))
        return path

    def test_bad_cell_fails_validation(self, tmp_path: Path, isolated_db: Path):
        result = validate_workflow(str(self._sweep_yaml(tmp_path)))
        assert result["success"] is False
        assert "cell 2" in result["error"]

    def test_tool_sweep_cells_are_validated_too(self, tmp_path: Path, isolated_db):
        path = _write_workflow(tmp_path)
        data = yaml.safe_load(path.read_text())
        data["jobs"][0]["depends_on"] = ["{{ dep }}"]
        data["args"]["dep"] = "x"
        path.write_text(yaml.dump(data))
        result = validate_workflow(
            str(path), sweep={"matrix": {"dep": ["train", "nope"]}}
        )
        assert result["success"] is False
        assert "cell 0" in result["error"] or "cell 1" in result["error"]

    def test_valid_sweep_reports_cell_count(self, tmp_path: Path, isolated_db: Path):
        path = _write_sweep_workflow(tmp_path)
        result = validate_workflow(str(path))
        assert result["success"] is True, result
        assert result["cell_count"] == 2
        assert result["valid"] is True

    def test_plain_workflow_has_no_cells(self, tmp_path: Path, isolated_db: Path):
        result = validate_workflow(str(_write_workflow(tmp_path)))
        assert result["success"] is True, result
        assert result["cell_count"] == 0


class TestListWorkflowsProject:
    @staticmethod
    def _wf(path: Path, name: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            yaml.dump({"name": name, "jobs": [{"name": "a", "command": ["echo"]}]})
        )

    def test_includes_project_workflows_dir(self, tmp_path: Path):
        root = tmp_path / "proj"
        self._wf(root / ".srunx" / "workflows" / "train.yaml", "train")
        self._wf(root / ".srunx" / "workflows" / "eval.yml", "eval")
        self._wf(root / "flows" / "plain.yaml", "plain")
        self._wf(root / ".hidden" / "secret.yaml", "secret")
        self._wf(root / ".srunx" / "other" / "nope.yaml", "nope")
        (root / ".srunx" / "config.toml").write_text('name = "proj"\n')

        result = list_workflows(project=str(root))
        names = sorted(w["name"] for w in result["workflows"])
        assert result["success"] is True
        assert names == ["eval", "plain", "train"]

    def test_directory_plus_project(self, tmp_path: Path):
        root = tmp_path / "proj"
        self._wf(root / ".srunx" / "workflows" / "train.yaml", "train")
        (root / ".srunx" / "config.toml").write_text('name = "proj"\n')
        elsewhere = tmp_path / "elsewhere"
        self._wf(elsewhere / "x.yaml", "x")

        result = list_workflows(directory=str(elsewhere), project=str(root))
        assert sorted(w["name"] for w in result["workflows"]) == ["train", "x"]

    def test_no_duplicates_when_directory_is_the_project(self, tmp_path: Path):
        root = tmp_path / "proj"
        self._wf(root / ".srunx" / "workflows" / "train.yaml", "train")
        (root / ".srunx" / "config.toml").write_text('name = "proj"\n')
        result = list_workflows(directory=str(root), project=str(root))
        assert result["count"] == 1

    def test_without_project_hidden_srunx_stays_skipped(self, tmp_path: Path):
        self._wf(tmp_path / ".srunx" / "workflows" / "train.yaml", "train")
        result = list_workflows(directory=str(tmp_path))
        assert result["count"] == 0


class TestWorkflowToolsNoAmbientConfig:
    """Workflow read tools see only the cluster / project they were given."""

    @pytest.fixture
    def env(self, tmp_path: Path, isolated_db: Path, monkeypatch: pytest.MonkeyPatch):
        import os
        from types import SimpleNamespace

        from srunx.common.config import clear_settings_cache

        cfg = Path(os.environ["XDG_CONFIG_HOME"]) / "srunx" / "config.toml"
        cfg.write_text(
            'default_cluster = "ambient"\n\n'
            "[clusters.ambient]\n"
            'transport = "local"\n'
            '[clusters.ambient.defaults.resources]\npartition = "ambient-part"\n\n'
            "[clusters.chosen]\n"
            'transport = "ssh"\nhostname = "chosen.example.com"\nusername = "u"\n'
            '[clusters.chosen.defaults.resources]\npartition = "chosen-part"\n'
        )
        # A project in the server's cwd with its own distinctive defaults,
        # selecting the ambient cluster.
        cwd_proj = tmp_path / "cwdproj"
        (cwd_proj / ".srunx").mkdir(parents=True)
        (cwd_proj / ".srunx" / "config.toml").write_text(
            'name = "cwdproj"\ncluster = "ambient"\n'
            '[defaults.resources]\npartition = "cwd-proj-part"\n'
        )
        # An explicit project.
        arg_proj = tmp_path / "argproj"
        (arg_proj / ".srunx").mkdir(parents=True)
        (arg_proj / ".srunx" / "config.toml").write_text(
            'name = "argproj"\n[defaults.resources]\npartition = "arg-proj-part"\n'
        )
        clear_settings_cache()
        monkeypatch.setenv("SRUNX_CLUSTER", "ambient")
        monkeypatch.chdir(cwd_proj)
        return SimpleNamespace(
            yaml=_write_workflow(tmp_path), arg_proj=arg_proj, tmp=tmp_path
        )

    @staticmethod
    def _seen_partition(call) -> str | None:
        from srunx.common.config import get_config
        from srunx.runtime.workflow.runner import WorkflowRunner

        real = WorkflowRunner.from_yaml
        seen: list[str | None] = []

        def spy(*args, **kwargs):
            seen.append(get_config().resources.partition)
            return real(*args, **kwargs)

        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.from_yaml", side_effect=spy
        ):
            result = call()
        assert result["success"] is True, result
        assert seen, "loader never ran"
        assert len(set(seen)) == 1, seen
        return seen[0]

    @pytest.mark.parametrize("tool", ["validate", "get"])
    def test_no_cluster_no_project_shows_no_defaults(self, env, tool):
        fn = validate_workflow if tool == "validate" else get_workflow
        assert self._seen_partition(lambda: fn(str(env.yaml))) is None

    @pytest.mark.parametrize("tool", ["validate", "get"])
    def test_cluster_shows_exactly_that_cluster(self, env, tool):
        fn = validate_workflow if tool == "validate" else get_workflow
        got = self._seen_partition(lambda: fn(str(env.yaml), cluster="chosen"))
        assert got == "chosen-part"

    @pytest.mark.parametrize("tool", ["validate", "get"])
    def test_project_shows_exactly_that_project(self, env, tool):
        fn = validate_workflow if tool == "validate" else get_workflow
        got = self._seen_partition(lambda: fn(str(env.yaml), project=str(env.arg_proj)))
        assert got == "arg-proj-part"

    @pytest.mark.parametrize("tool", ["validate", "get"])
    def test_project_and_cluster_layer_in_order(self, env, tool):
        fn = validate_workflow if tool == "validate" else get_workflow
        got = self._seen_partition(
            lambda: fn(str(env.yaml), project=str(env.arg_proj), cluster="chosen")
        )
        # project defaults outrank the user's cluster defaults
        assert got == "arg-proj-part"

    def test_unknown_cluster_is_an_error(self, env):
        result = validate_workflow(str(env.yaml), cluster="nope")
        assert result["success"] is False
        assert "nope" in result["error"]


# -- background runs (Phase 7) ----------------------------------------------


def _background(kind: RunKind, run_id: int) -> Any:
    from srunx.runtime.workflow.background import REGISTRY

    run = REGISTRY.get(kind, run_id)
    assert run is not None, (kind, run_id)
    return run


def _rows(sql: str, *params: Any) -> list[tuple[Any, ...]]:
    from srunx.observability.storage.connection import open_connection

    conn = open_connection()
    try:
        return [tuple(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def _run_lock_files() -> list[str]:
    from srunx.common import paths

    locks = paths.locks_dir()
    if not locks.exists():
        return []
    return sorted(p.name for p in locks.glob("run-*.lock"))


class _BlockingRunner:
    """Patched ``WorkflowRunner.run``: blocks until released, records its kwargs."""

    def __init__(self, error: BaseException | None = None) -> None:
        self.started = threading.Event()
        self.release = threading.Event()
        self.calls: list[dict[str, Any]] = []
        self.error = error

    def __call__(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        self.started.set()
        assert self.release.wait(10), "test never released the runner"
        if self.error is not None:
            raise self.error
        return {}


class TestRunWorkflowAsync:
    """The tool returns the run id while the run continues in the background."""

    def test_returns_run_id_while_runner_is_blocked(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        from srunx.runtime.workflow.run_lock import is_run_lock_held

        yaml_path = _write_workflow(tmp_path)
        runner = _BlockingRunner()
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.run", side_effect=runner
        ):
            try:
                result = run_workflow(str(yaml_path), cluster="local", wait_seconds=0)
                assert result["success"] is True, result
                assert result["kind"] == "workflow"
                assert result["finished"] is False
                assert result["cluster"] == "local"
                run_id = result["run_id"]
                assert _rows("SELECT triggered_by FROM workflow_runs") == [("mcp",)]
                assert runner.started.wait(5)
                assert is_run_lock_held("workflow", run_id) is True
            finally:
                runner.release.set()
            run = _background("workflow", run_id)
            assert run.done.wait(5)

        assert is_run_lock_held("workflow", run_id) is False
        call = runner.calls[0]
        assert call["workflow_run_id"] == run_id
        assert call["triggered_by"] == "mcp"
        assert call["control"].run_id == run_id

    def test_wait_seconds_returns_the_final_result(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        with patch("srunx.runtime.workflow.runner.WorkflowRunner.run", return_value={}):
            result = run_workflow(str(yaml_path), cluster="local", wait_seconds=10)
        assert result["success"] is True, result
        assert result["finished"] is True
        assert result["workflow"] == "mcp_wf"
        assert result["results"] == {}
        assert result["all_completed"] is True

    def test_wait_seconds_elapses_with_finished_false(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        runner = _BlockingRunner()
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.run", side_effect=runner
        ):
            try:
                result = run_workflow(str(yaml_path), cluster="local", wait_seconds=0.2)
                assert result["success"] is True, result
                assert result["finished"] is False
            finally:
                runner.release.set()
            assert _background("workflow", result["run_id"]).done.wait(5)

    @pytest.mark.parametrize("wait", [-1, 300.5, 3600])
    def test_wait_seconds_out_of_range_is_rejected(
        self, tmp_path: Path, isolated_db: Path, wait: float
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        with patch("srunx.runtime.workflow.runner.WorkflowRunner.run") as run:
            result = run_workflow(str(yaml_path), cluster="local", wait_seconds=wait)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        assert result["param"] == "wait_seconds"
        run.assert_not_called()
        assert _rows("SELECT id FROM workflow_runs") == []

    def test_sweep_returns_sweep_run_id_while_running(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:

        import anyio.to_thread

        yaml_path = _write_workflow(tmp_path)
        release = threading.Event()

        async def blocked(self: Any, sweep_run_id: int) -> _FakeSweepRun:
            await anyio.to_thread.run_sync(release.wait, 10)
            return _FakeSweepRun()

        with patch(
            "srunx.runtime.sweep.orchestrator.SweepOrchestrator.arun_from_materialized",
            new=blocked,
        ):
            try:
                result = run_workflow(
                    str(yaml_path),
                    sweep={"matrix": {"lr": [0.1, 0.01]}, "max_parallel": 2},
                    cluster="local",
                    wait_seconds=0,
                )
                assert result["success"] is True, result
                assert result["kind"] == "sweep"
                assert result["finished"] is False
                sweep_id = result["sweep_run_id"]
                assert _rows("SELECT id FROM sweep_runs") == [(sweep_id,)]
            finally:
                release.set()
            run = _background("sweep", sweep_id)
            assert run.done.wait(5)
        assert run.result["cell_count"] == 3


class TestRunWorkflowContextHandoff:
    """Real transport / scopes / sync session; only SLURM and SSH I/O faked."""

    @pytest.fixture
    def env(self, tmp_path: Path, isolated_db: Path) -> Iterator[Any]:
        from types import SimpleNamespace

        from loguru import logger as loguru_logger

        from srunx.common import config as config_mod
        from srunx.domain import JobStatus

        _write_user_config()
        root = _write_project(tmp_path)
        script = root / "step.sbatch"
        script.write_text("#!/bin/bash\necho hi\n")
        wf = tmp_path / "shell.yaml"
        wf.write_text(
            yaml.dump(
                {"name": "shell_wf", "jobs": [{"name": "a", "path": str(script)}]}
            )
        )

        seen: list[dict[str, Any]] = []
        state: dict[str, Any] = {"error": None}

        from srunx.runtime.workflow.runner import WorkflowRunner

        real_runner_run = WorkflowRunner.run

        def spying_runner_run(self: Any, *args: Any, **kwargs: Any) -> Any:
            # The worker thread itself (job threads of the runner are not
            # part of the handoff contract).
            active = config_mod.active_config()
            seen.append(
                {
                    "cluster": active.cluster if active else None,
                    "project_root": active.project_root if active else None,
                    "project": config_mod._project_override.get(),
                    "thread": threading.current_thread().name,
                }
            )
            return real_runner_run(self, *args, **kwargs)

        def fake_run(job: Any, **kwargs: Any) -> Any:
            if state["error"] is not None:
                raise state["error"]
            job.job_id = 7
            job.status = JobStatus.COMPLETED
            return job

        executor = MagicMock(name="executor")
        executor.run.side_effect = fake_run
        messages: list[str] = []
        sink = loguru_logger.add(lambda m: messages.append(str(m)), level="DEBUG")
        disconnects: list[bool] = []
        try:
            with (
                patch(
                    "srunx.slurm.clients.ssh.SlurmSSHClient.__init__", return_value=None
                ),
                patch(
                    "srunx.slurm.clients.ssh.SlurmSSHClient.connection_spec",
                    new=MagicMock(),
                ),
                patch(
                    "srunx.slurm.clients.ssh.SlurmSSHClient.disconnect",
                    new=lambda self: disconnects.append(True),
                ),
                patch("srunx.slurm.ssh_executor.SlurmSSHExecutorPool") as pool_cls,
                patch.object(WorkflowRunner, "run", spying_runner_run),
            ):
                pool_cls.return_value.lease.side_effect = lambda: (
                    contextlib.nullcontext(executor)
                )
                yield SimpleNamespace(
                    yaml=wf,
                    root=root,
                    seen=seen,
                    state=state,
                    messages=messages,
                    pool=pool_cls.return_value,
                    disconnects=disconnects,
                )
        finally:
            loguru_logger.remove(sink)

    @staticmethod
    def _call(env: Any) -> dict[str, Any]:
        return run_workflow(
            str(env.yaml), cluster="pyxis", project=str(env.root), sync=False
        )

    @staticmethod
    def _assert_released(env: Any, result: dict[str, Any]) -> None:
        from srunx.runtime.workflow.run_lock import is_run_lock_held
        from srunx.sync.lock import acquire_sync_lock

        run = _background("workflow", result["run_id"])
        assert run.done.wait(5)
        assert not any("different Context" in m for m in env.messages), env.messages
        assert not any("releasing resources" in m for m in env.messages)
        env.pool.close.assert_called_once()
        assert env.disconnects == [True]
        assert is_run_lock_held("workflow", result["run_id"]) is False
        with acquire_sync_lock("pyxis", "cookbook2", timeout=0.5):
            pass

    def test_worker_normal_exit(self, env: Any) -> None:
        result = self._call(env)
        assert result["success"] is True, result
        assert result["finished"] is True
        assert result["held_mounts"] == ["cookbook2"]
        assert result["all_completed"] is True
        self._assert_released(env, result)
        assert _background("workflow", result["run_id"]).exception is None

    def test_worker_exception_exit(self, env: Any) -> None:
        env.state["error"] = RuntimeError("SLURM rejected the job")
        result = self._call(env)
        assert result["success"] is False
        assert "SLURM rejected" in result["error"]
        assert result["finished"] is True
        self._assert_released(env, result)
        assert _rows(
            "SELECT status FROM workflow_runs WHERE id = ?", result["run_id"]
        ) == [("failed",)]

    def test_worker_sees_call_project_config(self, env: Any) -> None:

        result = self._call(env)
        assert result["success"] is True, result
        assert len(env.seen) == 1
        seen = env.seen[0]
        assert seen["cluster"] == "pyxis"
        assert seen["project_root"] == str(env.root.resolve())
        assert seen["project"] == env.root.resolve()
        assert seen["thread"] == f"srunx-workflow-run-{result['run_id']}"
        assert seen["thread"] != threading.current_thread().name

    def test_caller_context_restored(self, env: Any) -> None:
        from srunx.common import config as config_mod
        from srunx.common.config import SrunxConfig, activate_config, use_project
        from srunx.mcp.tools.workflows import _start_run_workflow

        outer = SrunxConfig()
        other = env.root.parent / "outer"
        (other / ".srunx").mkdir(parents=True)
        (other / ".srunx" / "config.toml").write_text('name = "outer"\n')
        with use_project(other), activate_config(outer):
            before = (config_mod.active_config(), config_mod._project_override.get())
            started = _start_run_workflow(
                yaml_path=str(env.yaml),
                from_job=None,
                to_job=None,
                single_job=None,
                dry_run=False,
                args=None,
                sweep=None,
                cluster="pyxis",
                project=str(env.root),
                mount=None,
                sync=False,
                approve_new_target=False,
                endpoint=None,
                preset="terminal",
            )
            after = (config_mod.active_config(), config_mod._project_override.get())
            assert not isinstance(started, dict), started
            assert started.done.wait(5)
            # The worker exiting must not disturb the caller's context either.
            final = (config_mod.active_config(), config_mod._project_override.get())
        assert before[0] is outer and after[0] is outer and final[0] is outer
        assert before[1] == after[1] == final[1] == other.resolve()
        assert started.exception is None
        assert env.seen[0]["project"] == env.root.resolve()


class TestRunWorkflowFailureStates:
    """Every row that becomes visible ends in a terminal state."""

    def test_worker_exception_marks_plain_run_failed(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        from srunx.runtime.workflow.run_lock import is_run_lock_held

        yaml_path = _write_workflow(tmp_path)
        with patch(
            "srunx.runtime.workflow.runner.WorkflowRunner.run",
            side_effect=RuntimeError("runner exploded"),
        ):
            result = run_workflow(str(yaml_path), cluster="local")
        assert result["success"] is False
        assert result["finished"] is True
        assert "runner exploded" in result["error"]
        assert _rows("SELECT status, error FROM workflow_runs") == [
            ("failed", "runner exploded")
        ]
        assert is_run_lock_held("workflow", result["run_id"]) is False

    def test_worker_exception_marks_sweep_failed(
        self, tmp_path: Path, isolated_db: Path
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        with patch(
            "srunx.runtime.sweep.orchestrator.SweepOrchestrator.arun_from_materialized",
            new=AsyncMock(side_effect=RuntimeError("orchestrator crashed")),
        ):
            result = run_workflow(
                str(yaml_path),
                sweep={"matrix": {"lr": [0.1, 0.01]}, "max_parallel": 2},
                cluster="local",
            )
        assert result["success"] is False
        sweep_id = result["sweep_run_id"]
        assert _rows("SELECT status, cells_pending, cells_running FROM sweep_runs") == [
            ("failed", 0, 0)
        ]
        statuses = {
            r[0]
            for r in _rows(
                "SELECT status FROM workflow_runs WHERE sweep_run_id = ?", sweep_id
            )
        }
        assert statuses <= {"failed", "cancelled"}

    @pytest.mark.parametrize("sweep", [False, True])
    @pytest.mark.parametrize(
        "failing",
        [
            "srunx.mcp.tools.workflows._record_target",
            "srunx.runtime.workflow.background.BackgroundRunRegistry.start",
        ],
    )
    def test_failure_after_rows_before_worker_marks_failed_and_releases(
        self, tmp_path: Path, isolated_db: Path, sweep: bool, failing: str
    ) -> None:
        from srunx.runtime.workflow.run_lock import is_run_lock_held

        yaml_path = _write_workflow(tmp_path)
        extra: dict[str, Any] = {}
        if sweep:
            extra["sweep"] = {"matrix": {"lr": [0.1, 0.01]}, "max_parallel": 2}
        with (
            patch(failing, side_effect=RuntimeError("lost before the worker")),
            patch("srunx.runtime.workflow.runner.WorkflowRunner.run") as run,
        ):
            result = run_workflow(str(yaml_path), cluster="local", **extra)

        assert result["success"] is False
        assert "lost before the worker" in result["error"]
        run.assert_not_called()
        if sweep:
            ((sweep_id, status, pending),) = _rows(
                "SELECT id, status, cells_pending FROM sweep_runs"
            )
            assert (status, pending) == ("failed", 0)
            assert _rows("SELECT id FROM workflow_runs WHERE status = 'pending'") == []
            assert is_run_lock_held("sweep", sweep_id) is False
        else:
            ((run_id, status),) = _rows("SELECT id, status FROM workflow_runs")
            assert status == "failed"
            assert is_run_lock_held("workflow", run_id) is False

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"from_job": "no_such_job"},
            {"endpoint": "missing"},
            {"sweep": {"matrix": {"lr": []}, "max_parallel": 2}},
        ],
    )
    def test_preflight_error_leaves_no_row_and_no_lock(
        self, tmp_path: Path, isolated_db: Path, kwargs: dict[str, Any]
    ) -> None:
        yaml_path = _write_workflow(tmp_path)
        with (
            patch("srunx.runtime.workflow.runner.WorkflowRunner.run") as run,
            patch(
                "srunx.runtime.workflow.background.BackgroundRunRegistry.start"
            ) as start,
        ):
            result = run_workflow(str(yaml_path), cluster="local", **kwargs)
        assert result["success"] is False, result
        run.assert_not_called()
        start.assert_not_called()
        assert _rows("SELECT id FROM workflow_runs") == []
        assert _rows("SELECT id FROM sweep_runs") == []
        assert _run_lock_files() == []

    @pytest.mark.parametrize("sweep", [False, True])
    def test_run_lock_held_when_row_first_visible(
        self, tmp_path: Path, isolated_db: Path, sweep: bool
    ) -> None:

        from srunx.runtime.workflow import run_lock as run_lock_mod

        real_creation_lock = run_lock_mod.run_creation_lock
        observed: list[tuple[str, Any]] = []

        def visible() -> list[tuple[RunKind, int]]:
            found: list[tuple[RunKind, int]] = [
                ("sweep", r[0]) for r in _rows("SELECT id FROM sweep_runs")
            ]
            found += [
                ("workflow", r[0])
                for r in _rows(
                    "SELECT id FROM workflow_runs WHERE sweep_run_id IS NULL"
                )
            ]
            return found

        @contextlib.contextmanager
        def spying_creation_lock(*a: Any, **kw: Any) -> Iterator[None]:
            with real_creation_lock(*a, **kw):
                observed.append(("rows on entry", visible()))
                yield
                # Still inside the creation lock: every visible run is owned.
                observed.append(
                    (
                        "held on exit",
                        [run_lock_mod.is_run_lock_held(k, i) for k, i in visible()],
                    )
                )

        yaml_path = _write_workflow(tmp_path)
        extra: dict[str, Any] = {}
        if sweep:
            extra["sweep"] = {"matrix": {"lr": [0.1, 0.01]}, "max_parallel": 2}
        with (
            patch.object(run_lock_mod, "run_creation_lock", spying_creation_lock),
            patch("srunx.runtime.workflow.runner.WorkflowRunner.run", return_value={}),
            patch(
                "srunx.runtime.sweep.orchestrator.SweepOrchestrator.arun_from_materialized",
                new=AsyncMock(return_value=_FakeSweepRun()),
            ),
        ):
            result = run_workflow(str(yaml_path), cluster="local", **extra)
        assert result["success"] is True, result
        assert observed == [("rows on entry", []), ("held on exit", [True])]
