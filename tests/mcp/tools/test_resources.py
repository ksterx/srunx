"""Tests for srunx.mcp.tools.resources.

The local branch still goes through ``ResourceMonitor`` (snapshot), so that
patch is preserved. The SSH branch routes through ``mcp_transport``: we patch
it at the tool's lookup site with a contextmanager yielding an ``rt`` whose
``transport_type == "ssh"`` and whose ``job_ops.get_resources`` returns the
adapter payload.
"""

import subprocess
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import pytest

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

    @patch("srunx.observability.monitoring.resource_monitor.ResourceMonitor")
    def test_local_query_is_strict(self, mock_monitor_cls):
        mock_monitor_cls.return_value.get_partition_resources.return_value = MagicMock(
            gpu_utilization=0.0
        )
        get_resources(cluster="local")
        assert mock_monitor_cls.call_args.kwargs["strict"] is True

    @pytest.mark.parametrize(
        "failure",
        [
            subprocess.CalledProcessError(1, ["squeue"], stderr="access denied"),
            FileNotFoundError(2, "No such file or directory", "sinfo"),
            RuntimeError("sinfo failed"),
            subprocess.TimeoutExpired(["sinfo"], 5),
        ],
    )
    @patch("srunx.observability.monitoring.resource_monitor.ResourceMonitor")
    def test_local_failure_is_unavailable_not_zeros(self, mock_monitor_cls, failure):
        mock_monitor_cls.return_value.get_partition_resources.side_effect = failure
        result = get_resources(cluster="local")
        assert result["success"] is False
        assert result["error_code"] == "unavailable"
        assert result["detail"]

    def test_ssh_failure_is_unavailable(self):
        rt = MagicMock()
        rt.transport_type = "ssh"
        rt.job_ops.get_resources.side_effect = RuntimeError("Remote command failed")
        with patch("srunx.mcp.tools.resources.mcp_transport", _fake_transport(rt)):
            result = get_resources(cluster="prod")
        assert result["success"] is False
        assert result["error_code"] == "unavailable"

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


class TestWaitForGpus:
    """wait_for_gpus: async, bounded, works over SSH (REQ-G5)."""

    @staticmethod
    def _ssh_rt(available_seq):
        rt = MagicMock()
        rt.transport_type = "ssh"
        it = iter(available_seq)
        last = {"v": available_seq[-1]}

        def snapshot():
            try:
                last["v"] = next(it)
            except StopIteration:
                pass
            return {
                "partition": None,
                "total_gpus": 8,
                "gpus_in_use": 8 - last["v"],
                "gpus_available": last["v"],
                "jobs_running": 0,
                "nodes_total": 1,
                "nodes_idle": 0,
                "nodes_down": 0,
            }

        rt.job_ops.get_cluster_snapshot.side_effect = snapshot
        return rt

    @staticmethod
    def _call(rt, closed=None, **kw):
        import anyio

        from srunx.mcp.tools.resources import wait_for_gpus

        def open_(cluster):
            return rt, (lambda: closed.append(cluster) if closed is not None else None)

        async def main():
            return await wait_for_gpus(**kw)

        with patch("srunx.mcp.tools.resources.open_mcp_transport", open_):
            return anyio.run(main)

    def test_available_now_over_ssh(self):
        closed: list = []
        rt = self._ssh_rt([4])
        result = self._call(rt, closed, cluster="prod", min_gpus=2, timeout_seconds=5)
        assert result["success"] is True
        assert result["available"] is True and result["timed_out"] is False
        assert result["gpus_available"] == 4
        assert closed == ["prod"]

    def test_timeout_returns_last_observed(self):
        rt = self._ssh_rt([1])
        result = self._call(rt, cluster="prod", min_gpus=4, timeout_seconds=0)
        assert result["success"] is True
        assert result["available"] is False and result["timed_out"] is True
        assert result["gpus_available"] == 1

    def test_polls_until_enough(self):
        rt = self._ssh_rt([0, 3])
        result = self._call(
            rt,
            cluster="prod",
            min_gpus=2,
            timeout_seconds=30,
            interval_seconds=1,
        )
        assert result["available"] is True
        assert rt.job_ops.get_cluster_snapshot.call_count == 2

    def test_partition_goes_to_get_resources(self):
        rt = MagicMock()
        rt.transport_type = "ssh"
        rt.job_ops.get_resources.return_value = [
            {
                "partition": "gpu",
                "total_gpus": 4,
                "gpus_in_use": 0,
                "gpus_available": 4,
                "jobs_running": 0,
                "nodes_total": 1,
                "nodes_idle": 1,
                "nodes_down": 0,
            }
        ]
        result = self._call(
            rt, cluster="prod", min_gpus=1, partition="gpu", timeout_seconds=1
        )
        assert result["available"] is True
        rt.job_ops.get_resources.assert_called_with("gpu")

    def test_local_uses_resource_monitor(self):
        rt = MagicMock()
        rt.transport_type = "local"
        snap = MagicMock()
        snap.gpus_available = 5
        with patch(
            "srunx.observability.monitoring.resource_monitor.ResourceMonitor"
        ) as monitor_cls:
            monitor_cls.return_value.get_partition_resources.return_value = snap
            result = self._call(rt, cluster="local", min_gpus=2, timeout_seconds=1)
        assert result["available"] is True and result["gpus_available"] == 5

    @staticmethod
    def _local_run(script):
        """subprocess.run stand-in; *script* maps (tool, n-th call) -> None | 'fail'."""
        import subprocess
        from types import SimpleNamespace

        counts: dict[str, int] = {}

        def run(cmd, **kwargs):
            tool = cmd[0]
            n = counts[tool] = counts.get(tool, 0) + 1
            if script(tool, n) == "fail":
                raise subprocess.CalledProcessError(1, cmd, stderr="denied")
            if tool == "sinfo":
                return SimpleNamespace(stdout="n1 gpu:4 idle\n", returncode=0)
            return SimpleNamespace(stdout="", returncode=0)

        return run

    @pytest.mark.parametrize("failing", ["sinfo", "squeue"])
    def test_local_first_poll_failure_is_unavailable(self, failing):
        rt = MagicMock()
        rt.transport_type = "local"
        run = self._local_run(lambda tool, n: "fail" if tool == failing else None)
        with patch(
            "srunx.observability.monitoring.resource_monitor.subprocess.run", run
        ):
            result = self._call(rt, cluster="local", min_gpus=1, timeout_seconds=1)
        assert result["success"] is False
        assert result["error_code"] == "unavailable"

    def test_local_later_transient_failure_is_tolerated(self):
        rt = MagicMock()
        rt.transport_type = "local"
        # Poll 1: 4 GPUs in use -> 0 free. Poll 2: squeue denied. Poll 3: free.
        import subprocess
        from types import SimpleNamespace

        calls = {"squeue": 0}

        def run(cmd, **kwargs):
            if cmd[0] == "sinfo":
                return SimpleNamespace(stdout="n1 gpu:4 idle\n", returncode=0)
            calls["squeue"] += 1
            if calls["squeue"] == 2:
                raise subprocess.CalledProcessError(1, cmd, stderr="denied")
            out = "1 RUNNING gres:gpu:4\n" if calls["squeue"] == 1 else ""
            return SimpleNamespace(stdout=out, returncode=0)

        with patch(
            "srunx.observability.monitoring.resource_monitor.subprocess.run", run
        ):
            result = self._call(
                rt,
                cluster="local",
                min_gpus=1,
                timeout_seconds=30,
                interval_seconds=1,
            )
        assert result["success"] is True
        assert result["available"] is True and result["gpus_available"] == 4
        # The denied poll was not read as "nothing in use" (that would end at 2).
        assert calls["squeue"] == 3

    @pytest.mark.parametrize(
        "kw",
        [
            {"timeout_seconds": 1801},
            {"timeout_seconds": -1},
            {"interval_seconds": 0.5},
            {"min_gpus": 0},
            {"partition": "a; b"},
        ],
    )
    def test_bad_arguments_are_usage_errors(self, kw):
        rt = self._ssh_rt([1])
        args = {"cluster": "prod", "min_gpus": 1, "timeout_seconds": 1}
        args.update(kw)
        result = self._call(rt, **args)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"
        rt.job_ops.get_cluster_snapshot.assert_not_called()

    def test_missing_cluster_is_usage_error(self):
        import anyio

        from srunx.mcp.tools.resources import wait_for_gpus

        async def main():
            return await wait_for_gpus(cluster=None, min_gpus=1, timeout_seconds=1)

        result = anyio.run(main)
        assert result["error_code"] == "usage_error"


def _denied_adapter(profile: str = "prod"):
    """A real SSH adapter whose remote shell denies ``sinfo`` (exit 126)."""
    import threading

    from srunx.slurm.clients.ssh import SlurmSSHClient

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
    return adapter


class TestSinfoDenied:
    """#256: every resource tool maps a denied sinfo to a clear ``unavailable``."""

    @staticmethod
    def _assert_denied(result, cluster: str) -> None:
        assert result["success"] is False
        assert result["error_code"] == "unavailable"
        assert (
            f"'sinfo' is denied to your user on cluster '{cluster}'"
            in (result["error"])
        )
        assert "squeue- and sacct-based commands still work" in result["error"]
        assert "Permission denied" in result["detail"]

    @staticmethod
    def _ssh_rt():
        rt = MagicMock()
        rt.transport_type = "ssh"
        rt.job_ops = _denied_adapter()
        return rt

    @staticmethod
    def _local_rt():
        rt = MagicMock()
        rt.transport_type = "local"
        return rt

    _LOCAL_DENIAL = PermissionError(13, "Permission denied", "sinfo")

    @pytest.mark.parametrize("partition", [None, "gpu"])
    def test_get_resources_ssh(self, partition):
        with patch(
            "srunx.mcp.tools.resources.mcp_transport", _fake_transport(self._ssh_rt())
        ):
            result = get_resources(partition=partition, cluster="prod")
        self._assert_denied(result, "prod")

    def test_get_resources_ssh_node_query_denied_after_listing(self):
        from srunx.slurm.clients._ssh_resources import list_partition_resources
        from tests.slurm.clients.test__ssh_resources import list_ok_nodes_denied

        rt = MagicMock()
        rt.transport_type = "ssh"
        fake = list_ok_nodes_denied()
        rt.job_ops.get_resources.side_effect = lambda p=None: list_partition_resources(
            fake, p
        )
        with patch("srunx.mcp.tools.resources.mcp_transport", _fake_transport(rt)):
            result = get_resources(cluster="prod")
        self._assert_denied(result, "prod")

    def test_get_resources_local(self):
        with (
            patch(
                "srunx.mcp.tools.resources.mcp_transport",
                _fake_transport(self._local_rt()),
            ),
            patch("subprocess.run", side_effect=self._LOCAL_DENIAL),
        ):
            result = get_resources(cluster="local")
        self._assert_denied(result, "local")

    def test_sinfo_ssh(self):
        from srunx.mcp.tools.resources import sinfo

        with patch(
            "srunx.mcp.tools.resources.mcp_transport", _fake_transport(self._ssh_rt())
        ):
            result = sinfo(cluster="prod")
        self._assert_denied(result, "prod")

    def test_sinfo_local(self):
        from srunx.mcp.tools.resources import sinfo

        with (
            patch(
                "srunx.mcp.tools.resources.mcp_transport",
                _fake_transport(self._local_rt()),
            ),
            patch("subprocess.run", side_effect=self._LOCAL_DENIAL),
        ):
            result = sinfo(cluster="local")
        self._assert_denied(result, "local")

    def test_wait_for_gpus_ssh(self):
        result = TestWaitForGpus._call(
            self._ssh_rt(), cluster="prod", min_gpus=1, timeout_seconds=5
        )
        self._assert_denied(result, "prod")

    def test_wait_for_gpus_local(self):
        with patch("subprocess.run", side_effect=self._LOCAL_DENIAL):
            result = TestWaitForGpus._call(
                self._local_rt(), cluster="local", min_gpus=1, timeout_seconds=5
            )
        self._assert_denied(result, "local")
