"""Tests for srunx.mcp.tools.resources.

The local branch still goes through ``ResourceMonitor`` (snapshot), so that
patch is preserved. The SSH branch routes through ``mcp_transport``: we patch
it at the tool's lookup site with a contextmanager yielding an ``rt`` whose
``transport_type == "ssh"`` and whose ``job_ops.get_resources`` returns the
adapter payload.
"""

from contextlib import contextmanager
from unittest.mock import MagicMock, patch

from srunx.mcp.tools.resources import get_resources


def _fake_transport(rt):
    @contextmanager
    def _cm(cluster, **kwargs):
        yield rt

    return _cm


class TestGetResources:
    """Test get_resources tool."""

    def test_invalid_partition(self):
        result = get_resources(partition="gpu; whoami")
        assert result["success"] is False
        assert "Invalid partition name" in result["error"]

    @patch("srunx.observability.monitoring.resource_monitor.ResourceMonitor")
    def test_local_resources(self, mock_monitor_cls):
        mock_monitor = MagicMock()
        snapshot = MagicMock()
        snapshot.partition = "gpu"
        snapshot.total_gpus = 8
        snapshot.gpus_in_use = 3
        snapshot.gpus_available = 5
        snapshot.gpu_utilization = 0.375
        snapshot.jobs_running = 2
        snapshot.nodes_total = 4
        snapshot.nodes_idle = 2
        snapshot.nodes_down = 0
        mock_monitor.get_partition_resources.return_value = snapshot
        mock_monitor_cls.return_value = mock_monitor

        result = get_resources(partition="gpu", cluster="local")
        assert result["success"] is True
        assert result["total_gpus"] == 8
        assert result["gpus_available"] == 5
        assert result["gpu_utilization"] == 0.375

    def test_ssh_resources(self):
        rt = MagicMock()
        rt.transport_type = "ssh"
        rt.job_ops.get_resources.return_value = {"gpu": {"total": 4, "available": 2}}
        with patch("srunx.mcp.tools.resources.mcp_transport", _fake_transport(rt)):
            result = get_resources(partition="gpu", cluster="prod")
        assert result["success"] is True
        assert result["partition"] == "gpu"
        assert result["resources"] == {"gpu": {"total": 4, "available": 2}}
        rt.job_ops.get_resources.assert_called_once_with("gpu")

    def test_ssh_resources_no_partition(self):
        rt = MagicMock()
        rt.transport_type = "ssh"
        rt.job_ops.get_resources.return_value = {"all": {"total": 8}}
        with patch("srunx.mcp.tools.resources.mcp_transport", _fake_transport(rt)):
            result = get_resources(cluster="prod")
        assert result["success"] is True
        assert result["partition"] is None
        rt.job_ops.get_resources.assert_called_once_with(None)


class TestSinfo:
    """sinfo tool: partition rows, unavailable instead of empty success."""

    @staticmethod
    def _row(name="gpu"):
        from srunx.slurm.partitions import PartitionRow

        return PartitionRow(
            partition=name,
            is_default=True,
            avail="up",
            timelimit="1-00:00:00",
            nodes=4,
            state="idle",
            nodelist="n[1-4]",
        )

    def test_ssh_rows(self):
        from srunx.mcp.tools.resources import sinfo

        rt = MagicMock()
        rt.transport_type = "ssh"
        with (
            patch("srunx.mcp.tools.resources.mcp_transport", _fake_transport(rt)),
            patch(
                "srunx.mcp.tools.resources.fetch_sinfo_rows_ssh",
                return_value=[self._row()],
            ) as fetch,
        ):
            result = sinfo(cluster="prod", partition="gpu")
        fetch.assert_called_once_with(rt.job_ops, "gpu")
        assert result["success"] is True
        assert result["count"] == 1
        assert result["partitions"][0]["partition"] == "gpu"
        assert result["partitions"][0]["nodelist"] == "n[1-4]"

    def test_local_rows(self):
        from srunx.mcp.tools.resources import sinfo

        rt = MagicMock()
        rt.transport_type = "local"
        with (
            patch("srunx.mcp.tools.resources.mcp_transport", _fake_transport(rt)),
            patch(
                "srunx.mcp.tools.resources.fetch_sinfo_rows_local",
                return_value=[self._row("cpu")],
            ) as fetch,
        ):
            result = sinfo(cluster="local")
        fetch.assert_called_once_with(None)
        assert result["partitions"][0]["partition"] == "cpu"

    @staticmethod
    def _failures():
        import subprocess

        return [
            RuntimeError("Remote command failed (1): sinfo: error: denied"),
            FileNotFoundError("sinfo"),
            subprocess.CalledProcessError(1, "sinfo", stderr="denied"),
        ]

    def test_command_failure_is_unavailable(self):
        from srunx.mcp.tools.resources import sinfo

        for exc in self._failures():
            rt = MagicMock()
            rt.transport_type = "ssh"
            with (
                patch("srunx.mcp.tools.resources.mcp_transport", _fake_transport(rt)),
                patch(
                    "srunx.mcp.tools.resources.fetch_sinfo_rows_ssh", side_effect=exc
                ),
            ):
                result = sinfo(cluster="prod")
            assert result["success"] is False
            assert result["error_code"] == "unavailable"
            assert result["detail"]

    def test_invalid_partition_and_missing_cluster(self):
        from srunx.mcp.tools.resources import sinfo

        assert sinfo(cluster="prod", partition="a; b")["error_code"] == "usage_error"
        assert sinfo(cluster=None)["error_code"] == "usage_error"
