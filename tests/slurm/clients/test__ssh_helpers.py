"""Tests for ``srunx.slurm.clients._ssh_helpers._run_slurm_cmd``.

The fake client returns what a cluster that denies ``sinfo`` returns over
SSH: the shell's ``Permission denied`` line and exit 126.
"""

from __future__ import annotations

import re
from unittest.mock import MagicMock

import pytest

from srunx.common.exceptions import SchedulerCommandDeniedError
from srunx.slurm.clients._ssh_helpers import _execute_slurm_cmd, _run_slurm_cmd

DENIED_STDERR = "bash: line 1: /usr/bin/sinfo: Permission denied\n"


def fake_client(
    stdout: str = "", stderr: str = "", exit_code: int = 0, profile: str = "gmo"
) -> MagicMock:
    client = MagicMock()
    client._profile_name = profile
    client._client.slurm.execute_slurm_command.return_value = (
        stdout,
        stderr,
        exit_code,
    )
    return client


class TestRunSlurmCmd:
    def test_returns_stdout(self) -> None:
        assert _run_slurm_cmd(fake_client(stdout="ok\n"), "squeue") == "ok\n"

    def test_denied_command_raises_typed_error(self) -> None:
        client = fake_client(stderr=DENIED_STDERR, exit_code=126)
        with pytest.raises(SchedulerCommandDeniedError) as info:
            _run_slurm_cmd(client, "sinfo -o '%P' --noheader")
        exc = info.value
        assert exc.command == "sinfo"
        assert exc.cluster == "gmo"
        assert exc.detail == DENIED_STDERR.strip()
        assert "'sinfo' is denied to your user on cluster 'gmo'" in str(exc)

    def test_other_failure_stays_runtime_error(self) -> None:
        client = fake_client(stderr="sinfo: error: timeout\n", exit_code=1)
        with pytest.raises(RuntimeError) as info:
            _run_slurm_cmd(client, "sinfo -o '%P' --noheader")
        assert not isinstance(info.value, SchedulerCommandDeniedError)
        assert "Remote command failed (1)" in str(info.value)

    def test_access_denied_on_another_users_job_stays_plain(self) -> None:
        """``scancel`` of a job the user may not touch keeps the old error."""
        stderr = (
            "scancel: error: Kill job error on job id 1234: Access/permission denied\n"
        )
        client = fake_client(stderr=stderr, exit_code=1)
        with pytest.raises(RuntimeError) as info:
            _run_slurm_cmd(client, "scancel 1234")
        assert not isinstance(info.value, SchedulerCommandDeniedError)
        assert str(info.value) == f"Remote command failed (1): {stderr.strip()}"

    def test_denial_printed_on_stdout_is_detected(self) -> None:
        """A site wrapper may print its refusal on stdout and exit 1."""
        client = fake_client(stdout="sinfo: Permission denied\n", exit_code=1)
        with pytest.raises(SchedulerCommandDeniedError) as info:
            _run_slurm_cmd(client, "sinfo -o '%P' --noheader")
        assert info.value.detail == "sinfo: Permission denied"

    def test_env_goes_to_the_environment_setup_not_the_command(self) -> None:
        """#284: the command keeps its bare binary so the path rewrite applies."""
        client = fake_client(stdout="ok\n")
        _run_slurm_cmd(client, "squeue --jobs 1", env={"SLURM_BITSTR_LEN": "0"})
        client._client.slurm.execute_slurm_command.assert_called_once_with(
            "squeue --jobs 1", job_env_vars={"SLURM_BITSTR_LEN": "0"}, timeout=None
        )

    def test_unset_prefixes_go_to_the_environment_setup(self) -> None:
        client = fake_client(stdout="ok\n")
        _run_slurm_cmd(
            client,
            "squeue --jobs 1",
            env={"SLURM_BITSTR_LEN": "0"},
            unset_env_prefixes=("SQUEUE_", "SACCT_"),
        )
        client._client.slurm.execute_slurm_command.assert_called_once_with(
            "squeue --jobs 1",
            job_env_vars={"SLURM_BITSTR_LEN": "0"},
            unset_env_prefixes=("SQUEUE_", "SACCT_"),
            timeout=None,
        )

    def test_without_env_the_command_is_sent_alone(self) -> None:
        client = fake_client(stdout="ok\n")
        _run_slurm_cmd(client, "squeue --jobs 1")
        client._client.slurm.execute_slurm_command.assert_called_once_with(
            "squeue --jobs 1", timeout=None
        )


class TestRunSlurmCmdAfterMarker:
    """#297: with ``after_marker`` only what the command printed after the
    marker line comes back, so login output cannot glue onto its first row."""

    @staticmethod
    def _client(answer) -> MagicMock:
        client = MagicMock()
        client._profile_name = "dgx"
        client._client.slurm.execute_slurm_command.side_effect = answer
        return client

    def test_output_before_the_marker_is_dropped(self) -> None:
        def answer(cmd: str, **kw: object) -> tuple[str, str, int]:
            return f"Welcome\n{kw['begin_marker']}\n7|RUNNING\n", "", 0

        client = self._client(answer)
        assert _run_slurm_cmd(client, "squeue", after_marker=True) == "7|RUNNING\n"
        marker = client._client.slurm.execute_slurm_command.call_args.kwargs[
            "begin_marker"
        ]
        assert re.fullmatch(r"[0-9a-f]{16}", marker)

    def test_each_call_gets_its_own_marker(self) -> None:
        seen: list[object] = []

        def answer(cmd: str, **kw: object) -> tuple[str, str, int]:
            seen.append(kw["begin_marker"])
            return f"\n{kw['begin_marker']}\n", "", 0

        client = self._client(answer)
        _run_slurm_cmd(client, "squeue", after_marker=True)
        _run_slurm_cmd(client, "squeue", after_marker=True)
        assert len(set(seen)) == 2

    def test_missing_marker_is_no_answer(self) -> None:
        client = self._client(lambda cmd, **kw: ("7|RUNNING\n", "", 0))
        with pytest.raises(RuntimeError) as info:
            _run_slurm_cmd(client, "squeue --jobs 7", after_marker=True)
        assert "marker" in str(info.value)
        assert "invalid job id" not in str(info.value).lower()

    def test_failed_command_after_the_marker_keeps_its_error(self) -> None:
        """squeue ran (the marker came first): its ``Invalid job id`` is an
        answer the caller can read."""
        client = self._client(
            lambda cmd, **kw: (
                f"\n{kw['begin_marker']}\n",
                f"\n{kw['begin_marker']}\nslurm_load_jobs error: Invalid job id\n",
                1,
            )
        )
        with pytest.raises(RuntimeError, match="Invalid job id"):
            _run_slurm_cmd(client, "squeue --jobs 7", after_marker=True)

    def test_stderr_before_its_marker_is_dropped(self) -> None:
        """Codex review of #299: a login file's ``Invalid job id`` is not the
        command's, which failed for another reason."""
        client = self._client(
            lambda cmd, **kw: (
                f"\n{kw['begin_marker']}\n",
                "slurm_load_jobs error: Invalid job id\n"
                f"\n{kw['begin_marker']}\n"
                "slurm_load_jobs error: Unable to contact slurm controller\n",
                1,
            )
        )
        with pytest.raises(RuntimeError) as info:
            _run_slurm_cmd(client, "squeue --jobs 7", after_marker=True)
        assert "Unable to contact slurm controller" in str(info.value)
        assert "invalid job id" not in str(info.value).lower()

    def test_stderr_without_its_marker_is_empty(self) -> None:
        """A login file sent stderr elsewhere: nothing left on it can be told
        from login output."""
        client = self._client(
            lambda cmd, **kw: (
                f"\n{kw['begin_marker']}\n",
                "slurm_load_jobs error: Invalid job id\n",
                1,
            )
        )
        assert _execute_slurm_cmd(client, "squeue --jobs 7", after_marker=True) == (
            "",
            "",
            1,
        )

    def test_both_markers_on_stdout_leave_only_the_command_output(self) -> None:
        """A login file merging stderr into stdout puts both marker lines
        there; the output after the last one is the command's."""
        client = self._client(
            lambda cmd, **kw: (
                f"Welcome\n{kw['begin_marker']}\n\n{kw['begin_marker']}\n7|RUNNING\n",
                "",
                0,
            )
        )
        assert _run_slurm_cmd(client, "squeue", after_marker=True) == "7|RUNNING\n"

    def test_failure_before_the_marker_is_no_answer_whatever_stderr_says(
        self,
    ) -> None:
        """A login file failed (exit 1) before the marker and the command;
        what it printed on stderr is not the command's answer."""
        client = self._client(
            lambda cmd, **kw: ("", "slurm_load_jobs error: Invalid job id\n", 1)
        )
        with pytest.raises(RuntimeError) as info:
            _run_slurm_cmd(client, "squeue --jobs 7", after_marker=True)
        assert "marker" in str(info.value)
        assert "invalid job id" not in str(info.value).lower()

    def test_denied_command_after_the_marker_is_still_detected(self) -> None:
        client = self._client(
            lambda cmd, **kw: (f"\n{kw['begin_marker']}\n", DENIED_STDERR, 126)
        )
        with pytest.raises(SchedulerCommandDeniedError):
            _run_slurm_cmd(client, "squeue --jobs 7", after_marker=True)


class TestSshTransportErrors:
    """paramiko / socket failures leave as TransportError subclasses (#272)."""

    @pytest.mark.parametrize(
        ("raised", "expected"),
        [
            ("auth", "TransportAuthError"),
            ("channel", "TransportConnectionError"),
            ("eof", "TransportConnectionError"),
            ("oserror", "TransportConnectionError"),
            ("timeout", "TransportTimeoutError"),
        ],
    )
    def test_mapping(self, raised: str, expected: str) -> None:
        import paramiko

        from srunx.slurm.clients._ssh_helpers import ssh_transport_errors

        exc = {
            "auth": paramiko.AuthenticationException("denied"),
            "channel": paramiko.ChannelException(2, "Connect failed"),
            "eof": EOFError(),
            "oserror": ConnectionResetError("reset"),
            "timeout": TimeoutError("slow"),
        }[raised]
        with pytest.raises(Exception) as info:
            with ssh_transport_errors():
                raise exc
        assert type(info.value).__name__ == expected
        assert info.value.__cause__ is exc

    def test_transport_and_other_errors_pass_unchanged(self) -> None:
        from srunx.common.exceptions import TransportTimeoutError
        from srunx.slurm.clients._ssh_helpers import ssh_transport_errors

        for exc in (TransportTimeoutError("t"), ValueError("v")):
            with pytest.raises(type(exc)) as info:
                with ssh_transport_errors():
                    raise exc
            assert info.value is exc
