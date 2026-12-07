"""Tests for ``srunx.slurm.partitions`` sinfo fetchers on clusters that deny ``sinfo``.

Row parsing is covered in ``tests/cli/commands/jobs/test_sinfo.py``.
"""

from __future__ import annotations

import subprocess
from unittest.mock import MagicMock, patch

import pytest

from srunx.common.exceptions import SchedulerCommandDeniedError
from srunx.slurm.partitions import (
    fetch_sinfo_rows_local,
    fetch_sinfo_rows_ssh,
    run_sinfo_local,
)


class TestRunSinfoLocal:
    def test_returns_stdout(self) -> None:
        done = subprocess.CompletedProcess(["sinfo"], 0, stdout="x\n", stderr="")
        with patch("srunx.slurm.partitions.subprocess.run", return_value=done) as run:
            assert run_sinfo_local(["-o", "%P"], timeout=5) == "x\n"
        assert run.call_args.args[0] == ["sinfo", "-o", "%P"]

    def test_unexecutable_binary_is_denied(self) -> None:
        err = PermissionError(13, "Permission denied", "sinfo")
        with (
            patch("srunx.slurm.partitions.subprocess.run", side_effect=err),
            pytest.raises(SchedulerCommandDeniedError) as info,
        ):
            run_sinfo_local([], timeout=5)
        assert info.value.command == "sinfo"
        assert info.value.cluster is None
        assert "Permission denied" in info.value.detail

    def test_wrapper_refusal_is_denied(self) -> None:
        err = subprocess.CalledProcessError(
            1, ["sinfo"], output="", stderr="sinfo: Permission denied\n"
        )
        with (
            patch("srunx.slurm.partitions.subprocess.run", side_effect=err),
            pytest.raises(SchedulerCommandDeniedError) as info,
        ):
            run_sinfo_local([], timeout=5)
        assert info.value.detail == "sinfo: Permission denied"

    def test_wrapper_refusal_on_stdout_is_denied(self) -> None:
        err = subprocess.CalledProcessError(
            1, ["sinfo"], output="sinfo: Permission denied\n", stderr=""
        )
        with (
            patch("srunx.slurm.partitions.subprocess.run", side_effect=err),
            pytest.raises(SchedulerCommandDeniedError) as info,
        ):
            run_sinfo_local([], timeout=5)
        assert info.value.detail == "sinfo: Permission denied"

    def test_other_failure_propagates_unchanged(self) -> None:
        err = subprocess.CalledProcessError(1, ["sinfo"], stderr="controller down")
        with (
            patch("srunx.slurm.partitions.subprocess.run", side_effect=err),
            pytest.raises(subprocess.CalledProcessError),
        ):
            run_sinfo_local([], timeout=5)

    def test_fetch_rows_local_uses_it(self) -> None:
        err = PermissionError(13, "Permission denied", "sinfo")
        with (
            patch("srunx.slurm.partitions.subprocess.run", side_effect=err),
            pytest.raises(SchedulerCommandDeniedError),
        ):
            fetch_sinfo_rows_local("gpu")


class TestFetchSinfoRowsSsh:
    def test_denied_over_ssh(self) -> None:
        client = MagicMock()
        client._profile_name = "gmo"
        client._client.slurm.execute_slurm_command.return_value = (
            "",
            "bash: line 1: /usr/bin/sinfo: Permission denied\n",
            126,
        )
        with pytest.raises(SchedulerCommandDeniedError) as info:
            fetch_sinfo_rows_ssh(client)
        assert info.value.cluster == "gmo"
