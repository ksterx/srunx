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
