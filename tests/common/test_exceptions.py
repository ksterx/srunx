"""Tests for srunx.common.exceptions transport selection error."""

from __future__ import annotations

import pytest

from srunx.common.exceptions import TransportSelectionError


class TestTransportSelectionError:
    def test_is_value_error(self) -> None:
        """Subclasses ValueError so broad ``except ValueError`` still works."""
        assert issubclass(TransportSelectionError, ValueError)

    def test_message_preserved(self) -> None:
        exc = TransportSelectionError("bad selection")
        assert str(exc) == "bad selection"

    def test_param_hint_defaults_none(self) -> None:
        exc = TransportSelectionError("bad selection")
        assert exc.param_hint is None

    def test_param_hint_carried(self) -> None:
        exc = TransportSelectionError("conflict", param_hint="--profile / --local")
        assert exc.param_hint == "--profile / --local"


class TestDeniedReason:
    """Detect a SLURM command the cluster refuses to run for this user."""

    def test_shell_permission_denied_exit_126(self) -> None:
        from srunx.common.exceptions import denied_reason

        stderr = "bash: line 1: /usr/bin/sinfo: Permission denied\n"
        assert denied_reason("sinfo", stderr, 126) == (
            "bash: line 1: /usr/bin/sinfo: Permission denied"
        )

    def test_exit_126_without_text(self) -> None:
        from srunx.common.exceptions import denied_reason

        assert denied_reason("sinfo", "", 126) == "exit 126 (command not executable)"

    def test_wrapper_message_naming_the_command(self) -> None:
        from srunx.common.exceptions import denied_reason

        assert denied_reason("sinfo", "sinfo: Permission denied\n", 1) == (
            "sinfo: Permission denied"
        )

    def test_slurm_access_denied_for_sinfo(self) -> None:
        from srunx.common.exceptions import denied_reason

        stderr = "sinfo: error: slurm_load_partitions: Access/permission denied\n"
        assert denied_reason("sinfo", stderr, 1) == stderr.strip()

    def test_per_object_access_denied_is_not_a_command_denial(self) -> None:
        """SLURM refusing one job (e.g. another user's) is not a denied binary."""
        from srunx.common.exceptions import denied_reason

        scancel = (
            "scancel: error: Kill job error on job id 1234: Access/permission denied\n"
        )
        assert denied_reason("scancel", scancel, 1) is None
        scontrol = "slurm_load_jobs error: Access/permission denied\n"
        assert denied_reason("scontrol", scontrol, 1) is None

    def test_unexecutable_binary_is_denied_for_any_command(self) -> None:
        from srunx.common.exceptions import denied_reason

        stderr = "bash: line 1: /usr/bin/scancel: Permission denied\n"
        assert denied_reason("scancel", stderr, 1) == stderr.strip()
        assert denied_reason("squeue", "", 126) == "exit 126 (command not executable)"

    def test_unrelated_permission_denied_is_not_a_denial(self) -> None:
        """A login-profile line about another file does not deny ``sinfo``."""
        from srunx.common.exceptions import denied_reason

        stderr = (
            "/home/u/.bashrc: line 3: /opt/x/env.sh: Permission denied\n"
            "sinfo: error: Unable to contact slurm controller\n"
        )
        assert denied_reason("sinfo", stderr, 1) is None

    @pytest.mark.parametrize(
        "line",
        [
            "/home/u/check-sinfo: Permission denied",
            "mysinfo: Permission denied",
            "bash: /opt/sinfo.d/env.sh: Permission denied",
            "sinfo_wrapper: Permission denied",
        ],
    )
    def test_other_executable_names_are_not_sinfo(self, line: str) -> None:
        from srunx.common.exceptions import denied_reason

        assert denied_reason("sinfo", line + "\n", 1) is None

    @pytest.mark.parametrize(
        "line",
        [
            "sinfo: Permission denied",
            "/usr/bin/sinfo: Permission denied",
            "bash: line 1: /usr/bin/sinfo: Permission denied",
            "bash: sinfo: Permission denied",
        ],
    )
    def test_command_or_path_with_that_basename_is_denied(self, line: str) -> None:
        from srunx.common.exceptions import denied_reason

        assert denied_reason("sinfo", line + "\n", 1) == line

    def test_success_and_other_failures(self) -> None:
        from srunx.common.exceptions import denied_reason

        assert denied_reason("sinfo", "Permission denied", 0) is None
        assert denied_reason("sinfo", "sinfo: error: timeout", 1) is None


class TestSchedulerCommandDeniedError:
    def test_is_scheduler_unavailable_and_runtime_error(self) -> None:
        from srunx.common.exceptions import (
            SchedulerCommandDeniedError,
            SchedulerUnavailableError,
        )

        exc = SchedulerCommandDeniedError("sinfo", cluster="gmo", detail="x")
        assert isinstance(exc, SchedulerUnavailableError)
        assert isinstance(exc, RuntimeError)
        assert exc.command == "sinfo"
        assert exc.cluster == "gmo"
        assert exc.detail == "x"

    def test_sinfo_message_names_command_cluster_and_consequence(self) -> None:
        from srunx.common.exceptions import SchedulerCommandDeniedError

        exc = SchedulerCommandDeniedError(
            "sinfo", cluster="gmo", detail="/usr/bin/sinfo: Permission denied"
        )
        msg = str(exc)
        assert "'sinfo' is denied to your user on cluster 'gmo'" in msg
        assert "/usr/bin/sinfo: Permission denied" in msg
        assert "gpus" in msg and "cannot work" in msg
        assert "squeue" in msg and "sacct" in msg

    def test_cluster_filled_later_changes_message(self) -> None:
        from srunx.common.exceptions import SchedulerCommandDeniedError

        exc = SchedulerCommandDeniedError("sinfo")
        assert "this cluster" in str(exc)
        exc.cluster = "local"
        assert "cluster 'local'" in str(exc)

    def test_other_command_has_no_capacity_hint(self) -> None:
        from srunx.common.exceptions import SchedulerCommandDeniedError

        msg = str(SchedulerCommandDeniedError("squeue", cluster="c"))
        assert "'squeue' is denied" in msg
        assert "gpus" not in msg
