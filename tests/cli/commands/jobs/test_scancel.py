"""Tests for ``srunx scancel``."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from typer.testing import CliRunner

from srunx.cli.main import app
from srunx.transport.registry import TransportHandle


def _handle(job_ops: MagicMock) -> TransportHandle:
    return TransportHandle(
        scheduler_key="ssh:dgx",
        profile_name="dgx",
        transport_type="ssh",
        job_ops=job_ops,
        queue_client=job_ops,
        executor_factory=MagicMock(),
        submission_context=None,
    )


class TestStringJobIds:
    def test_scancel_passes_array_task_id(self) -> None:
        job_ops = MagicMock()
        with patch(
            "srunx.transport.registry._build_ssh_handle",
            return_value=(_handle(job_ops), None),
        ):
            result = CliRunner().invoke(app, ["scancel", "123_4", "--cluster", "dgx"])
        assert result.exit_code == 0, result.output
        job_ops.cancel.assert_called_once_with("123_4")

    def test_malformed_id_exits_2(self) -> None:
        result = CliRunner().invoke(app, ["scancel", "12a"])
        assert result.exit_code == 2
