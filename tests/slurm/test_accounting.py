"""Tests for srunx.slurm.accounting."""

from __future__ import annotations

import pytest

from srunx.slurm.accounting import build_sacct_filter_args


class TestSacctJobIdFilter:
    def test_array_task_id_passes_through_intact(self) -> None:
        assert build_sacct_filter_args(job_ids=["123_4"]) == ["--jobs", "123_4"]

    def test_multiple_ids_comma_joined(self) -> None:
        args = build_sacct_filter_args(job_ids=["12", "123_4", "123_[1-5]"])
        assert args == ["--jobs", "12,123_4,123_[1-5]"]

    @pytest.mark.parametrize("bad", ["12a", "", "1__2", "123+0", "1;ls"])
    def test_malformed_id_rejected(self, bad: str) -> None:
        with pytest.raises(ValueError):
            build_sacct_filter_args(job_ids=[bad])

    def test_no_ids_emits_no_jobs_flag(self) -> None:
        assert build_sacct_filter_args(job_ids=None) == []


class TestFetchStateRows:
    """One batched ``sacct`` per 500 ids; epoch times; fails loudly (#257)."""

    @staticmethod
    def _runner(stdout: str, rc: int = 0, stderr: str = ""):
        calls: list[list[str]] = []

        def run(argv):
            calls.append(list(argv))
            return stdout, stderr, rc

        return run, calls

    def test_one_query_for_all_ids_with_epoch_times(self) -> None:
        from srunx.slurm.accounting import fetch_state_rows

        run, calls = self._runner(
            "10|COMPLETED|1765000000|1765000090|00:01:30\n"
            "11|PENDING|Unknown|Unknown|00:00:00\n"
        )
        rows = dict(fetch_state_rows(run, ["10", "11"], unreadable=set()))

        assert len(calls) == 1
        argv = calls[0]
        assert argv[4:6] == ["env", "SLURM_TIME_FORMAT=%s"]
        # Array task expressions are otherwise cut at 64 bytes.
        assert "SLURM_BITSTR_LEN=0" in argv
        assert "sacct" in argv
        assert "--allocations" in argv
        assert argv[argv.index("--jobs") + 1] == "10,11"

        done = rows["10"]
        assert done.status == "COMPLETED"
        assert done.duration_secs == 90
        assert done.started_at is not None
        assert done.started_at.utcoffset() is not None
        assert int(done.started_at.timestamp()) == 1765000000
        assert done.completed_at is not None
        assert int(done.completed_at.timestamp()) == 1765000090

        pending = rows["11"]
        assert pending.status == "PENDING"
        assert pending.started_at is None
        assert pending.completed_at is None

    def test_reason_suffix_and_steps_dropped(self) -> None:
        from srunx.slurm.accounting import fetch_state_rows

        run, _ = self._runner(
            "10|CANCELLED by 1000|1765000000|1765000010|00:00:10\n"
            "10.batch|CANCELLED|1765000000|1765000010|00:00:10\n"
        )
        rows = fetch_state_rows(run, ["10"], unreadable=set())
        assert [(jid, snap.status) for jid, snap in rows] == [("10", "CANCELLED")]

    def test_cut_off_row_marks_its_job_unreadable(self) -> None:
        from srunx.slurm.accounting import fetch_state_rows

        cut = "123_[5-9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,41,4"
        run, _ = self._runner(f"{cut}|PENDING|Unknown|Unknown|00:00:00\n")
        unreadable: set[str] = set()
        assert fetch_state_rows(run, ["123"], unreadable=unreadable) == []
        assert unreadable == {"123"}

    def test_hetjob_component_rows_are_kept(self) -> None:
        """Review of #299: the resolver folds ``123+0`` / ``123+1`` into the
        job id sbatch printed; before they made it unreadable."""
        from srunx.slurm.accounting import fetch_state_rows

        run, _ = self._runner(
            "123+0|COMPLETED|1765000000|1765000090|00:01:30\n"
            "123+1|FAILED|1765000000|1765000050|00:00:50\n"
        )
        unreadable: set[str] = set()
        rows = fetch_state_rows(run, ["123"], unreadable=unreadable)
        assert [(jid, snap.status) for jid, snap in rows] == [
            ("123+0", "COMPLETED"),
            ("123+1", "FAILED"),
        ]
        assert unreadable == set()

    def test_command_is_bounded_by_timeout_when_available(self) -> None:
        from srunx.slurm.accounting import STATE_QUERY_TIMEOUT, fetch_state_rows

        run, calls = self._runner("")
        fetch_state_rows(run, ["10"], unreadable=set())
        argv = calls[0]
        assert argv[:2] == ["sh", "-c"]
        assert "command -v timeout" in argv[2]
        assert str(STATE_QUERY_TIMEOUT) in argv[2]
        assert argv[4:6] == ["env", "SLURM_TIME_FORMAT=%s"]

    @pytest.mark.parametrize("rc", [1, 127])
    def test_non_zero_exit_raises_unavailable(self, rc: int) -> None:
        from srunx.common.exceptions import SchedulerUnavailableError
        from srunx.slurm.accounting import fetch_state_rows

        run, _ = self._runner("", rc=rc, stderr="slurmdbd: connection refused")
        with pytest.raises(SchedulerUnavailableError) as exc:
            fetch_state_rows(run, ["10"], unreadable=set())
        assert "connection refused" in exc.value.detail

    def test_no_ids_makes_no_call(self) -> None:
        from srunx.slurm.accounting import fetch_state_rows

        run, calls = self._runner("")
        assert fetch_state_rows(run, [], unreadable=set()) == []
        assert calls == []

    def test_large_batches_are_chunked(self) -> None:
        from srunx.slurm.accounting import STATE_QUERY_CHUNK, fetch_state_rows

        run, calls = self._runner("")
        ids = [str(i) for i in range(1, STATE_QUERY_CHUNK + 2)]
        fetch_state_rows(run, ids, unreadable=set())
        assert len(calls) == 2


class TestFetchSacctRowsSsh:
    def test_gets_the_long_command_timeout(self) -> None:
        """``srunx sacct`` over a long range can stay silent for minutes (#282)."""
        from unittest.mock import MagicMock

        from srunx.slurm.accounting import fetch_sacct_rows_ssh

        adapter = MagicMock()
        adapter.long_command_timeout = 300.0
        execute = adapter._client.slurm.execute_slurm_command
        execute.return_value = ("", "", 0)

        assert fetch_sacct_rows_ssh(adapter, all_users=True) == []
        assert execute.call_args.args[0].startswith("sacct ")
        assert execute.call_args.kwargs["timeout"] == 300.0


# A csh / tcsh login shell expands "!x" as a history event even inside single
# quotes and under -c (#272), so a command srunx sends over SSH has no "!".
_HISTORY_BANG = r"!\S"
_SHOW_ENV = (
    "#!/bin/sh\n"
    "printf 'STATES=%s\\nLOCAL=%s\\nKEEP=%s\\nTF=%s\\nML=%s\\n' "
    '"${SQUEUE_STATES-unset}" "${SACCT_LOCAL-unset}" "${KEEP_ME-unset}" '
    '"${SLURM_TIME_FORMAT-unset}" "${MULTILINE-unset}"\n'
)


class TestStateQueryEnvLoop:
    """The POSIX loop that drops ``SQUEUE_*`` / ``SACCT_*`` before a state
    query (#285) works in every POSIX sh and survives a csh login shell."""

    def test_command_text_has_no_csh_history_event(self) -> None:
        import re
        import shlex

        from srunx.slurm.accounting import state_query_argv

        argv = state_query_argv("squeue", ["--noheader", "--jobs", "7"])
        assert re.search(_HISTORY_BANG, shlex.join(argv)) is None
        assert "\n" not in argv[2]

    @staticmethod
    def _run(shell: str, tmp_path, parent: str = ""):
        """Run the query's ``sh -c`` under ``shell``; with ``parent``, as a
        child of a bash that ran ``parent`` first (a login profile)."""
        import shlex
        import shutil
        import subprocess

        from srunx.slurm.accounting import state_query_argv

        path = shutil.which(shell)
        bash = shutil.which("bash")
        if path is None or bash is None:
            pytest.skip(f"{shell} or bash is not installed")
        shim = tmp_path / "squeue"
        shim.write_text(_SHOW_ENV)
        shim.chmod(0o755)
        argv = state_query_argv("squeue", ["--noheader"])
        cmd = [path, "-c", argv[2], *argv[3:]]
        if parent:
            cmd = [bash, "-c", parent + shlex.join(cmd)]
        return subprocess.run(
            cmd,
            env={
                "PATH": f"{tmp_path}:/usr/bin:/bin",
                "SQUEUE_STATES": "PENDING",
                "SACCT_LOCAL": "1",
                "KEEP_ME": "1",
                # Lines of a value that look like variables, well-formed or not.
                "MULTILINE": "a\nSQUEUE_X=1\nSQUEUE_not-a-name=1\n*",
            },
            cwd=tmp_path,
            capture_output=True,
            text=True,
            check=False,
        )

    @pytest.mark.parametrize("shell", ["sh", "dash", "bash"])
    def test_profile_filters_do_not_reach_the_command(
        self, shell: str, tmp_path, real_subprocess: None
    ) -> None:
        done = self._run(shell, tmp_path)

        assert done.returncode == 0, done.stderr
        lines = done.stdout.splitlines()
        assert {"STATES=unset", "LOCAL=unset", "KEEP=1", "TF=%s"} <= set(lines)
        assert "ML=a" in lines  # the multi-line value is passed on unchanged

    @pytest.mark.parametrize("shell", ["sh", "dash", "bash"])
    def test_variable_read_only_in_the_profile_is_dropped(
        self, shell: str, tmp_path, real_subprocess: None
    ) -> None:
        # A profile's ``readonly`` holds in the login shell only: the query's
        # ``sh`` is a new process, where the variable is a plain exported one.
        done = self._run(shell, tmp_path, parent="readonly SQUEUE_STATES; ")

        assert done.returncode == 0, done.stderr
        lines = done.stdout.splitlines()
        assert {"STATES=unset", "LOCAL=unset", "KEEP=1"} <= set(lines)
