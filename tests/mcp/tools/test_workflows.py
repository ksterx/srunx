"""Tests for srunx.mcp.tools.workflows.

Covers all five workflow tools (``create_workflow`` / ``validate_workflow``
/ ``run_workflow`` / ``list_workflows`` / ``get_workflow``) plus the
sweep + mount-routing integration paths through ``run_workflow``.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

from srunx.mcp.tools.workflows import (
    create_workflow,
    list_workflows,
    run_workflow,
    validate_workflow,
)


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
            mock_orch.run.return_value = _FakeSweepRun()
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
            mock_orch.run.return_value = _FakeSweepRun()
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
