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


class TestQueryJobStates:
    """One batched ``sacct`` per call; epoch times; fails loudly (#257)."""

    @staticmethod
    def _runner(stdout: str, rc: int = 0, stderr: str = ""):
        calls: list[list[str]] = []

        def run(argv):
            calls.append(list(argv))
            return stdout, stderr, rc

        return run, calls

    def test_one_query_for_all_ids_with_epoch_times(self) -> None:
        from srunx.slurm.accounting import query_job_states

        run, calls = self._runner(
            "10|COMPLETED|1765000000|1765000090|00:01:30\n"
            "11|PENDING|Unknown|Unknown|00:00:00\n"
        )
        result = query_job_states(run, ["10", "11"])

        assert len(calls) == 1
        argv = calls[0]
        assert argv[4:6] == ["env", "SLURM_TIME_FORMAT=%s"]
        # Array task expressions are otherwise cut at 64 bytes.
        assert "SLURM_BITSTR_LEN=0" in argv
        assert "sacct" in argv
        assert "--allocations" in argv
        assert argv[argv.index("--jobs") + 1] == "10,11"

        done = result["10"]
        assert done.status == "COMPLETED"
        assert done.duration_secs == 90
        assert done.started_at is not None
        assert done.started_at.utcoffset() is not None
        assert int(done.started_at.timestamp()) == 1765000000
        assert done.completed_at is not None
        assert int(done.completed_at.timestamp()) == 1765000090

        pending = result["11"]
        assert pending.status == "PENDING"
        assert pending.started_at is None
        assert pending.completed_at is None

    def test_reason_suffix_and_steps_dropped(self) -> None:
        from srunx.slurm.accounting import query_job_states

        run, _ = self._runner(
            "10|CANCELLED by 1000|1765000000|1765000010|00:00:10\n"
            "10.batch|CANCELLED|1765000000|1765000010|00:00:10\n"
        )
        result = query_job_states(run, ["10"])
        assert result["10"].status == "CANCELLED"

    def test_unreported_id_is_absent(self) -> None:
        from srunx.slurm.accounting import query_job_states

        run, _ = self._runner("10|RUNNING|1765000000|Unknown|00:05:00\n")
        result = query_job_states(run, ["10", "99"])
        assert set(result) == {"10"}

    def test_array_parent_aggregates_task_rows(self) -> None:
        from srunx.slurm.accounting import query_job_states

        run, _ = self._runner(
            "50_1|COMPLETED|1765000000|1765000010|00:00:10\n"
            "50_2|FAILED|1765000000|1765000020|00:00:20\n"
        )
        result = query_job_states(run, ["50"])
        assert result["50"].status == "FAILED"
        # First task start to last task end.
        assert result["50"].duration_secs == 20

    def test_array_parent_with_pending_range_is_pending(self) -> None:
        from srunx.slurm.accounting import query_job_states

        run, _ = self._runner(
            "50_1|COMPLETED|1765000000|1765000010|00:00:10\n"
            "50_[2-5]|PENDING|Unknown|Unknown|00:00:00\n"
        )
        assert query_job_states(run, ["50"])["50"].status == "PENDING"

    def test_task_id_is_not_answered_by_a_range_row(self) -> None:
        from srunx.slurm.accounting import query_job_states

        run, _ = self._runner("123_[4-9]|PENDING|Unknown|Unknown|00:00:00\n")
        assert query_job_states(run, ["123_4"]) == {}

    def test_cut_off_range_row_makes_the_parent_unknown(self) -> None:
        """A row the parser cannot read must not be ignored (fail closed)."""
        from srunx.slurm.accounting import query_job_states

        # sacct cut the pending range at 64 bytes: not a valid job id.
        cut = "123_[5-9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,41,4"
        run, _ = self._runner(
            "123_1|COMPLETED|1765000000|1765000010|00:00:10\n"
            f"{cut}|PENDING|Unknown|Unknown|00:00:00\n"
        )
        assert query_job_states(run, ["123"])["123"].status == "UNKNOWN"

    def test_unparsable_row_of_another_job_does_not_taint(self) -> None:
        from srunx.slurm.accounting import query_job_states

        run, _ = self._runner(
            "10|COMPLETED|1765000000|1765000010|00:00:10\n"
            "123_[5-9,11,13,1|PENDING|Unknown|Unknown|00:00:00\n"
        )
        result = query_job_states(run, ["10", "123"])
        assert result["10"].status == "COMPLETED"
        assert result["123"].status == "UNKNOWN"

    def test_command_is_bounded_by_timeout_when_available(self) -> None:
        from srunx.slurm.accounting import STATE_QUERY_TIMEOUT, query_job_states

        run, calls = self._runner("")
        query_job_states(run, ["10"])
        argv = calls[0]
        assert argv[:2] == ["sh", "-c"]
        assert "command -v timeout" in argv[2]
        assert str(STATE_QUERY_TIMEOUT) in argv[2]
        assert argv[4:6] == ["env", "SLURM_TIME_FORMAT=%s"]

    @pytest.mark.parametrize("rc", [1, 127])
    def test_non_zero_exit_raises_unavailable(self, rc: int) -> None:
        from srunx.common.exceptions import SchedulerUnavailableError
        from srunx.slurm.accounting import query_job_states

        run, _ = self._runner("", rc=rc, stderr="slurmdbd: connection refused")
        with pytest.raises(SchedulerUnavailableError) as exc:
            query_job_states(run, ["10"])
        assert "connection refused" in exc.value.detail

    def test_no_ids_makes_no_call(self) -> None:
        from srunx.slurm.accounting import query_job_states

        run, calls = self._runner("")
        assert query_job_states(run, []) == {}
        assert calls == []

    def test_large_batches_are_chunked(self) -> None:
        from srunx.slurm.accounting import STATE_QUERY_CHUNK, query_job_states

        run, calls = self._runner("")
        ids = [str(i) for i in range(1, STATE_QUERY_CHUNK + 2)]
        query_job_states(run, ids)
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
