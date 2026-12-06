"""Phase 5b: monitor CLI transport integration.

Covers the ``--profile`` / ``--local`` conflict check (REQ-1, AC-1.2)
for ``srunx monitor jobs`` — the shared ``resolve_transport`` entry
point raises :class:`typer.BadParameter` before any SLURM work happens,
so the runner exits non-zero without touching the network.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from typer.testing import CliRunner

from srunx.cli.main import app


class TestMonitorJobsTransport:
    """``srunx monitor jobs`` transport flag plumbing."""

    def test_profile_and_local_conflict(self) -> None:
        runner = CliRunner()
        result = runner.invoke(
            app,
            ["monitor", "jobs", "--cluster", "foo", "--cluster", "local", "12345"],
        )
        assert result.exit_code != 0


class TestMonitorResourcesTransport:
    """``srunx monitor resources`` accepts the options as future no-ops.

    Phase 5b documents that the flags are available for CLI parity even
    though ResourceMonitor itself still queries the local cluster. The
    conflict check must still fire on ``--profile`` + ``--local``.
    """

    def test_profile_and_local_conflict(self) -> None:
        runner = CliRunner()
        result = runner.invoke(
            app,
            [
                "monitor",
                "resources",
                "--min-gpus",
                "1",
                "--cluster",
                "foo",
                "--cluster",
                "local",
            ],
        )
        assert result.exit_code != 0


class TestStringJobIds:
    def test_watch_jobs_passes_array_task_id_to_monitor(self) -> None:
        with patch("srunx.cli.watch.JobMonitor") as monitor_cls:
            monitor_cls.return_value = MagicMock()
            result = CliRunner().invoke(
                app, ["watch", "jobs", "123_4", "--cluster", "local"]
            )
        assert result.exit_code == 0, result.output
        assert monitor_cls.call_args.kwargs["job_ids"] == ["123_4"]

    def test_malformed_id_exits_2(self) -> None:
        result = CliRunner().invoke(app, ["watch", "jobs", "12a", "--cluster", "local"])
        assert result.exit_code == 2


class TestWatchResourcesSsh:
    """``watch resources --cluster <ssh>`` queries the SSH cluster (REQ-G5)."""

    @staticmethod
    def _rt(gpus_available: int) -> MagicMock:
        rt = MagicMock()
        rt.transport_type = "ssh"
        rt.job_ops.get_cluster_snapshot.return_value = {
            "partition": None,
            "total_gpus": 8,
            "gpus_in_use": 8 - gpus_available,
            "gpus_available": gpus_available,
            "jobs_running": 1,
            "nodes_total": 2,
            "nodes_idle": 0,
            "nodes_down": 0,
        }
        return rt

    def _invoke(self, rt: MagicMock, extra: list[str] | None = None):
        from contextlib import contextmanager

        @contextmanager
        def fake_resolve(**kwargs):
            fake_resolve.kwargs = kwargs  # type: ignore[attr-defined]
            yield rt

        args = ["watch", "resources", "--min-gpus", "2", "--cluster", "dgx"]
        with (
            patch("srunx.cli.watch.peek_scheduler_key", return_value="ssh:dgx"),
            patch("srunx.cli.watch.resolve_transport", fake_resolve),
        ):
            return CliRunner().invoke(app, args + (extra or [])), fake_resolve

    def test_queries_the_ssh_adapter_not_local_sinfo(self) -> None:
        rt = self._rt(gpus_available=4)
        with patch(
            "srunx.observability.monitoring.resource_monitor.subprocess.run",
            side_effect=AssertionError("local sinfo must not run"),
        ):
            result, fake = self._invoke(rt)
        assert result.exit_code == 0, result.output
        rt.job_ops.get_cluster_snapshot.assert_called()
        assert fake.kwargs["cluster"] == "dgx"
        assert "ignores SSH" not in result.output

    def test_ssh_failure_is_reported(self) -> None:
        rt = self._rt(gpus_available=4)
        rt.job_ops.get_cluster_snapshot.side_effect = RuntimeError("ssh down")
        result, _ = self._invoke(rt)
        assert result.exit_code == 1
        assert "ssh down" in result.output
