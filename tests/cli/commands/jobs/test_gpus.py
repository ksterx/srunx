"""Tests for the ``srunx gpus`` command (GPU aggregate snapshot).

The partition/state/nodelist listing now lives under ``srunx sinfo``
(see ``test_cli_sinfo.py``). This file covers the GPU-summary surface
that moved out of ``sinfo`` and into ``gpus``.
"""

import json
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from srunx.cli.main import app
from srunx.observability.monitoring.types import ResourceSnapshot


@pytest.fixture
def runner():
    """Create CLI test runner."""
    return CliRunner()


@pytest.fixture
def mock_snapshot():
    """Create mock resource snapshot."""
    return ResourceSnapshot(
        partition="gpu",
        total_gpus=16,
        gpus_in_use=10,
        gpus_available=6,
        jobs_running=3,
        nodes_total=4,
        nodes_idle=1,
        nodes_down=0,
    )


@pytest.fixture
def mock_snapshot_all_partitions():
    """Create mock resource snapshot for all partitions."""
    return ResourceSnapshot(
        partition=None,
        total_gpus=32,
        gpus_in_use=20,
        gpus_available=12,
        jobs_running=5,
        nodes_total=8,
        nodes_idle=2,
        nodes_down=1,
    )


class TestGpusCommand:
    """Test suite for the ``srunx gpus`` GPU-aggregate output."""

    def test_resources_table_format_default(self, runner, mock_snapshot_all_partitions):
        """Test resources command with default table format."""
        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.return_value = (
                mock_snapshot_all_partitions
            )
            mock_monitor_class.return_value = mock_monitor

            result = runner.invoke(app, ["gpus"])

            assert result.exit_code == 0
            assert "Total GPUs" in result.stdout
            assert "32" in result.stdout  # total_gpus
            assert "20" in result.stdout  # gpus_in_use
            assert "12" in result.stdout  # gpus_available
            assert "Running Jobs" in result.stdout
            assert "5" in result.stdout  # jobs_running
            assert "Total Nodes" in result.stdout
            assert "8" in result.stdout  # nodes_total
            assert "Idle Nodes" in result.stdout
            assert "2" in result.stdout  # nodes_idle
            assert "Down Nodes" in result.stdout
            assert "1" in result.stdout  # nodes_down

    def test_resources_table_format_with_partition(self, runner, mock_snapshot):
        """Test resources command with specific partition."""
        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.return_value = mock_snapshot
            mock_monitor_class.return_value = mock_monitor

            result = runner.invoke(app, ["gpus", "--partition", "gpu"])

            assert result.exit_code == 0
            assert "16" in result.stdout  # total_gpus
            assert "10" in result.stdout  # gpus_in_use
            assert "6" in result.stdout  # gpus_available
            assert "3" in result.stdout  # jobs_running
            assert "4" in result.stdout  # nodes_total
            assert "1" in result.stdout  # nodes_idle
            assert "0" in result.stdout  # nodes_down

            # Verify ResourceMonitor was created with correct partition
            mock_monitor_class.assert_called_once_with(
                min_gpus=0, partition="gpu", source=None
            )

    def test_resources_json_format_default(self, runner, mock_snapshot_all_partitions):
        """Test resources command with JSON format."""
        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.return_value = (
                mock_snapshot_all_partitions
            )
            mock_monitor_class.return_value = mock_monitor

            result = runner.invoke(app, ["gpus", "--format", "json"])

            assert result.exit_code == 0
            data = json.loads(result.stdout)

            assert data["partition"] is None
            assert data["gpus_total"] == 32
            assert data["gpus_in_use"] == 20
            assert data["gpus_available"] == 12
            assert data["jobs_running"] == 5
            assert data["nodes_total"] == 8
            assert data["nodes_idle"] == 2
            assert data["nodes_down"] == 1

    def test_resources_json_format_with_partition(self, runner, mock_snapshot):
        """Test resources command with JSON format and partition."""
        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.return_value = mock_snapshot
            mock_monitor_class.return_value = mock_monitor

            result = runner.invoke(app, ["gpus", "-p", "gpu", "-f", "json"])

            assert result.exit_code == 0
            data = json.loads(result.stdout)

            assert data["partition"] == "gpu"
            assert data["gpus_total"] == 16
            assert data["gpus_in_use"] == 10
            assert data["gpus_available"] == 6
            assert data["jobs_running"] == 3
            assert data["nodes_total"] == 4
            assert data["nodes_idle"] == 1
            assert data["nodes_down"] == 0

            # Verify ResourceMonitor was created with correct partition
            mock_monitor_class.assert_called_once_with(
                min_gpus=0, partition="gpu", source=None
            )

    def test_resources_zero_gpus_available(self, runner):
        """Test resources command when no GPUs available."""
        snapshot = ResourceSnapshot(
            partition="gpu",
            total_gpus=16,
            gpus_in_use=16,
            gpus_available=0,
            jobs_running=8,
            nodes_total=4,
            nodes_idle=0,
            nodes_down=0,
        )

        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.return_value = snapshot
            mock_monitor_class.return_value = mock_monitor

            result = runner.invoke(app, ["gpus", "--format", "json"])

            assert result.exit_code == 0
            data = json.loads(result.stdout)
            assert data["gpus_available"] == 0
            assert data["gpus_total"] == data["gpus_in_use"]

    def test_resources_with_down_nodes(self, runner):
        """Test resources command with some nodes down."""
        snapshot = ResourceSnapshot(
            partition="gpu",
            total_gpus=8,  # Only from available nodes
            gpus_in_use=4,
            gpus_available=4,
            jobs_running=2,
            nodes_total=4,
            nodes_idle=1,
            nodes_down=2,  # 2 nodes down
        )

        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.return_value = snapshot
            mock_monitor_class.return_value = mock_monitor

            result = runner.invoke(app, ["gpus", "--format", "json"])

            assert result.exit_code == 0
            data = json.loads(result.stdout)
            assert data["nodes_total"] == 4
            assert data["nodes_down"] == 2
            # Total GPUs should only count available nodes
            assert data["gpus_total"] == 8

    def test_resources_error_handling(self, runner):
        """Test resources command error handling."""
        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.side_effect = Exception(
                "SLURM connection error"
            )
            mock_monitor_class.return_value = mock_monitor

            result = runner.invoke(app, ["gpus"])

            assert result.exit_code == 1
            assert "Error" in result.stdout

    def test_resources_partition_not_found(self, runner):
        """Test resources command with non-existent partition."""
        # ResourceMonitor will return zeros for non-existent partition
        snapshot = ResourceSnapshot(
            partition="nonexistent",
            total_gpus=0,
            gpus_in_use=0,
            gpus_available=0,
            jobs_running=0,
            nodes_total=0,
            nodes_idle=0,
            nodes_down=0,
        )

        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.return_value = snapshot
            mock_monitor_class.return_value = mock_monitor

            result = runner.invoke(app, ["gpus", "-p", "nonexistent", "-f", "json"])

            assert result.exit_code == 0
            data = json.loads(result.stdout)
            # Should return zeros for non-existent partition
            assert data["gpus_total"] == 0
            assert data["nodes_total"] == 0

    def test_resources_short_flags(self, runner, mock_snapshot):
        """Test resources command with short flag variants."""
        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.return_value = mock_snapshot
            mock_monitor_class.return_value = mock_monitor

            # Test -p and -f short flags
            result = runner.invoke(app, ["gpus", "-p", "gpu", "-f", "json"])

            assert result.exit_code == 0
            data = json.loads(result.stdout)
            assert data["partition"] == "gpu"

            # Verify ResourceMonitor was created correctly
            mock_monitor_class.assert_called_once_with(
                min_gpus=0, partition="gpu", source=None
            )

    def test_resources_high_utilization(self, runner):
        """Test resources command with high GPU utilization."""
        snapshot = ResourceSnapshot(
            partition="gpu",
            total_gpus=100,
            gpus_in_use=95,
            gpus_available=5,
            jobs_running=20,
            nodes_total=25,
            nodes_idle=1,
            nodes_down=0,
        )

        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.return_value = snapshot
            mock_monitor_class.return_value = mock_monitor

            result = runner.invoke(app, ["gpus", "--format", "json"])

            assert result.exit_code == 0
            data = json.loads(result.stdout)
            # 95% utilization
            assert data["gpus_in_use"] / data["gpus_total"] == 0.95
            assert data["gpus_available"] == 5


class TestGpusSshParity:
    """#139: ``--profile`` routes ``gpus`` through the SSH adapter.

    SSH path uses :class:`SSHAdapterResourceSource` (the same backend
    the resource snapshotter / Web ``/api/resources`` already use), so
    these tests mock the SSH transport handle and assert the cluster
    snapshot path runs against the adapter — never the local
    ``subprocess.run('sinfo')`` fallback.
    """

    def test_profile_routes_through_ssh_adapter_cluster_snapshot(self, runner):
        from srunx.transport.registry import TransportHandle

        fake_adapter = MagicMock()
        fake_adapter.get_cluster_snapshot.return_value = {
            "partition": None,
            "total_gpus": 64,
            "gpus_in_use": 16,
            "gpus_available": 48,
            "jobs_running": 4,
            "nodes_total": 8,
            "nodes_idle": 4,
            "nodes_down": 0,
        }
        fake_handle = TransportHandle(
            scheduler_key="ssh:dgx",
            profile_name="dgx",
            transport_type="ssh",
            job_ops=fake_adapter,
            queue_client=fake_adapter,
            executor_factory=MagicMock(),
            submission_context=None,
        )

        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(fake_handle, None),
        ):
            result = runner.invoke(
                app, ["gpus", "--cluster", "dgx", "--format", "json"]
            )

        assert result.exit_code == 0, result.stdout + (result.stderr or "")
        data = json.loads(result.stdout)
        assert data["gpus_total"] == 64
        assert data["gpus_available"] == 48
        # The whole point of #139 — local sinfo must NOT have run.
        fake_adapter.get_cluster_snapshot.assert_called_once()
        fake_adapter.get_resources.assert_not_called()

    def test_profile_with_partition_uses_per_partition_query(self, runner):
        from srunx.transport.registry import TransportHandle

        fake_adapter = MagicMock()
        fake_adapter.get_resources.return_value = [
            {
                "partition": "gpu",
                "total_gpus": 32,
                "gpus_in_use": 8,
                "gpus_available": 24,
                "jobs_running": 2,
                "nodes_total": 4,
                "nodes_idle": 2,
                "nodes_down": 0,
            }
        ]
        fake_handle = TransportHandle(
            scheduler_key="ssh:dgx",
            profile_name="dgx",
            transport_type="ssh",
            job_ops=fake_adapter,
            queue_client=fake_adapter,
            executor_factory=MagicMock(),
            submission_context=None,
        )

        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(fake_handle, None),
        ):
            result = runner.invoke(
                app,
                [
                    "gpus",
                    "--cluster",
                    "dgx",
                    "--partition",
                    "gpu",
                    "--format",
                    "json",
                ],
            )

        assert result.exit_code == 0, result.stdout + (result.stderr or "")
        data = json.loads(result.stdout)
        assert data["partition"] == "gpu"
        assert data["gpus_total"] == 32
        # Per-partition path: get_resources('gpu') called, NOT
        # get_cluster_snapshot.
        fake_adapter.get_resources.assert_called_once_with("gpu")
        fake_adapter.get_cluster_snapshot.assert_not_called()

    def test_local_path_unchanged_when_no_profile(
        self, runner, mock_snapshot_all_partitions
    ):
        """Regression guard: local default still uses ResourceMonitor subprocess.

        Without ``--profile``/``$SRUNX_CLUSTER`` the SSH branch
        must NOT activate — the existing
        :class:`TestResourcesCommand` tests already cover the table
        path, this one explicitly asserts ``source=None`` so the
        subprocess fallback stays the default.
        """
        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as mock_monitor_class:
            mock_monitor = MagicMock()
            mock_monitor.get_partition_resources.return_value = (
                mock_snapshot_all_partitions
            )
            mock_monitor_class.return_value = mock_monitor

            result = runner.invoke(
                app, ["gpus", "--cluster", "local", "--format", "json"]
            )

        assert result.exit_code == 0
        # ``source=None`` means the local subprocess path runs — see
        # the docstring on ``ResourceMonitor.get_partition_resources``.
        mock_monitor_class.assert_called_once_with(
            min_gpus=0, partition=None, source=None
        )


def _denied_ssh_handle(profile: str = "prod"):
    """A transport whose real SSH adapter gets the shell's sinfo denial."""
    import threading

    from srunx.slurm.clients.ssh import SlurmSSHClient
    from srunx.transport.registry import TransportHandle

    adapter = object.__new__(SlurmSSHClient)
    adapter._profile_name = profile
    adapter._io_lock = threading.RLock()
    adapter._ensure_connected = lambda: None  # type: ignore[method-assign]
    adapter._client = MagicMock()
    adapter._client.slurm.execute_slurm_command.return_value = (
        "",
        "bash: line 1: /usr/bin/sinfo: Permission denied\n",
        126,
    )
    return TransportHandle(
        scheduler_key=f"ssh:{profile}",
        profile_name=profile,
        transport_type="ssh",
        job_ops=adapter,
        queue_client=adapter,
        executor_factory=MagicMock(),
        submission_context=None,
    )


class TestGpusSinfoDenied:
    """#256: a cluster that denies sinfo fails with a clear message."""

    @pytest.mark.parametrize("partition", [[], ["--partition", "gpu"]])
    def test_ssh_denied_names_command_and_cluster(self, runner, partition):
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(_denied_ssh_handle(), None),
        ):
            result = runner.invoke(app, ["gpus", "--cluster", "prod", *partition])

        assert result.exit_code == 1
        assert result.exception is None or isinstance(result.exception, SystemExit)
        out = " ".join(result.stdout.split())
        assert "'sinfo' is denied to your user on cluster 'prod'" in out
        assert "/usr/bin/sinfo: Permission denied" in out
        assert "squeue- and sacct-based commands still work" in out
        assert "Traceback" not in result.stdout

    def test_local_denied_names_local_cluster(self, runner):
        with patch(
            "subprocess.run",
            side_effect=PermissionError(13, "Permission denied", "sinfo"),
        ):
            result = runner.invoke(app, ["gpus", "--cluster", "local"])

        assert result.exit_code == 1
        out = " ".join(result.stdout.split())
        assert "'sinfo' is denied to your user on cluster 'local'" in out
