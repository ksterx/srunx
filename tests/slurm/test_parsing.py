"""Tests for srunx.slurm.parsing."""

from __future__ import annotations

import pytest

from srunx.common import slurm_env
from srunx.slurm import parsing
from srunx.slurm.parsing import (
    parse_sacct_status_rows,
    parse_squeue_status_rows,
)

# Long array rows without ``SLURM_BITSTR_LEN`` (#284): any cut row must stay
# unparseable (real squeue cuts ``%i`` at 31 bytes, sacct at 64 with ``...``).
SQUEUE_CUT = "123_[2-3,5,7,9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,41,4"
SACCT_CUT = "123_[2-3,5,7,9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,...]"


def test_query_environment_is_re_exported_from_common() -> None:
    """Defined in the common layer so ``srunx.ssh`` can use it too."""
    assert parsing.FULL_ARRAY_ENV is slurm_env.FULL_ARRAY_ENV
    assert parsing.QUERY_ENV_PREFIXES is slurm_env.QUERY_ENV_PREFIXES
    assert parsing.query_env is slurm_env.query_env


class TestParseSqueueStatusRows:
    def test_rows_keyed_by_id(self) -> None:
        unreadable: set[str] = set()
        rows = parse_squeue_status_rows(
            "123_1|RUNNING|2026-01-01T00:00:00|0:10|n1\n123_[2-3]|PENDING|N/A|0:00|\n",
            unreadable=unreadable,
        )
        assert [(jid, snap.status) for jid, snap in rows] == [
            ("123_1", "RUNNING"),
            ("123_[2-3]", "PENDING"),
        ]
        assert rows[1][1].is_array_range is True
        assert unreadable == set()

    def test_cut_range_row_marks_its_array(self) -> None:
        unreadable: set[str] = set()
        rows = parse_squeue_status_rows(
            f"{SQUEUE_CUT}|PENDING|N/A|0:00|\n", unreadable=unreadable
        )
        assert rows == []
        assert unreadable == {"123"}

    def test_short_task_row_marks_its_array(self) -> None:
        unreadable: set[str] = set()
        assert parse_squeue_status_rows("123_4|RUNNING\n", unreadable=unreadable) == []
        assert unreadable == {"123"}

    def test_short_plain_rows_are_skipped_unmarked(self) -> None:
        unreadable: set[str] = set()
        rows = parse_squeue_status_rows("125|RUNNING\n", unreadable=unreadable)
        assert rows == []
        assert unreadable == set()

    def test_epoch_start_time_is_utc(self) -> None:
        """``SLURM_TIME_FORMAT=%s`` prints ``%S`` as epoch seconds."""
        unreadable: set[str] = set()
        ((_, snap),) = parse_squeue_status_rows(
            "10|RUNNING|1765000000|1:30|n1\n", unreadable=unreadable
        )
        assert snap.started_at is not None
        assert snap.started_at.utcoffset() is not None
        assert int(snap.started_at.timestamp()) == 1765000000
        assert snap.duration_secs == 90

    @pytest.mark.parametrize("value", ["20251206054640", "9" * 30])
    def test_digits_that_are_no_epoch_time_are_no_start(self, value: str) -> None:
        """A user ``SLURM_TIME_FORMAT`` such as ``%Y%m%d%H%M%S`` (login
        profile over SSH) prints digits that are out of range as epoch."""
        unreadable: set[str] = set()
        ((_, snap),) = parse_squeue_status_rows(
            f"10|RUNNING|{value}|1:30|n1\n", unreadable=unreadable
        )
        assert snap.started_at is None

    def test_local_start_time_stays_naive(self) -> None:
        unreadable: set[str] = set()
        ((_, snap),) = parse_squeue_status_rows(
            "10|RUNNING|2026-01-01T00:00:00|0:10|n1\n", unreadable=unreadable
        )
        assert snap.started_at is not None
        assert snap.started_at.tzinfo is None


class TestHetjobSqueueRows:
    def test_component_rows_are_kept(self) -> None:
        unreadable: set[str] = set()
        rows = parse_squeue_status_rows(
            "123+0|RUNNING|N/A|0:10|n1|None|het\n123+1|RUNNING|N/A|0:10|n2|None|het\n",
            unreadable=unreadable,
        )
        assert [jid for jid, _ in rows] == ["123+0", "123+1"]
        assert unreadable == set()


class TestParseSacctStatusRows:
    def test_steps_are_skipped(self) -> None:
        unreadable: set[str] = set()
        rows = parse_sacct_status_rows(
            "123_1|COMPLETED|N/A|N/A|0:10|n1\n"
            "123_1.batch|COMPLETED|N/A|N/A|0:10|n1\n"
            "125.extern|COMPLETED|N/A|N/A|0:10|n1\n",
            unreadable=unreadable,
        )
        assert [jid for jid, _ in rows] == ["123_1"]
        assert unreadable == set()

    def test_cut_range_row_is_not_mistaken_for_a_step(self) -> None:
        unreadable: set[str] = set()
        rows = parse_sacct_status_rows(
            f"123_1|COMPLETED|N/A|N/A|0:10|n1\n{SACCT_CUT}|PENDING|N/A|N/A|0:00|\n",
            unreadable=unreadable,
        )
        assert [jid for jid, _ in rows] == ["123_1"]
        assert unreadable == {"123"}

    def test_hetjob_component_rows_are_kept_and_their_steps_skipped(self) -> None:
        """Review of #299: the resolver folds them into the job id."""
        unreadable: set[str] = set()
        rows = parse_sacct_status_rows(
            "124+0|COMPLETED|N/A|N/A|0:10|n1\n124+0.batch|COMPLETED|N/A|N/A|0:10|n1\n"
            "124+1|FAILED|N/A|N/A|0:10|n2\n124+1.0|FAILED|N/A|N/A|0:10|n2\n",
            unreadable=unreadable,
        )
        assert [(jid, snap.status) for jid, snap in rows] == [
            ("124+0", "COMPLETED"),
            ("124+1", "FAILED"),
        ]
        assert unreadable == set()

    def test_unreadable_hetjob_row_marks_the_job(self) -> None:
        unreadable: set[str] = set()
        assert parse_sacct_status_rows("124+0|COMPLETED\n", unreadable=unreadable) == []
        assert unreadable == {"124"}


# ── The workflow monitors' squeue (#299) ────────


class TestSplitSqueueTrailer:
    def test_rows_exit_status_and_clusters(self) -> None:
        out = "7|RUNNING|0|0:10|n1|None|t\n\nsrunx-squeue-exit=0 srunx-clusters=\n"
        assert parsing.split_squeue_trailer(out) == (
            "7|RUNNING|0|0:10|n1|None|t\n",
            0,
            "",
        )

    def test_exit_status_and_one_cluster(self) -> None:
        assert parsing.split_squeue_trailer(
            "\nsrunx-squeue-exit=1 srunx-clusters=gpu\n"
        ) == ("", 1, "gpu")

    def test_trailing_blank_lines_are_ignored(self) -> None:
        out = "\nsrunx-squeue-exit=0 srunx-clusters=a,b\n\n\n"
        assert parsing.split_squeue_trailer(out) == ("", 0, "a,b")

    @pytest.mark.parametrize(
        "out",
        [
            "",
            "7|RUNNING|0|0:10|n1|None|t\n",
            # Output after the line: it is not squeue's last word.
            "\nsrunx-squeue-exit=0 srunx-clusters=\nlogout\n",
            # Glued to text printed without a final newline.
            "motdsrunx-squeue-exit=0 srunx-clusters=\n",
            "\nsrunx-squeue-exit= srunx-clusters=\n",
            "\nsrunx-squeue-exit=x srunx-clusters=\n",
        ],
        ids=["empty", "no-line", "not-last", "glued", "no-status", "not-a-number"],
    )
    def test_without_the_line_is_none(self, out: str) -> None:
        assert parsing.split_squeue_trailer(out) is None

    def test_trailer_prints_status_and_clusters_on_a_line_of_its_own(self) -> None:
        assert parsing.SQUEUE_TRAILER == (
            "; printf '\\nsrunx-squeue-exit=%s srunx-clusters=%s\\n' "
            '"$?" "${SLURM_CLUSTERS-}"'
        )


class TestNamesSeveralClusters:
    @pytest.mark.parametrize("value", ["a,b", "gpu,", ",gpu", "all", "ALL", " all "])
    def test_several(self, value: str) -> None:
        assert parsing.names_several_clusters(value)

    @pytest.mark.parametrize("value", ["", "gpu", "allgpu", "small"])
    def test_one_or_none(self, value: str) -> None:
        assert not parsing.names_several_clusters(value)


class TestSqueueRejectedLocal:
    @pytest.mark.parametrize(
        "stderr",
        [
            "squeue: unrecognized option '--local'\nTry \"squeue --help\"\n",
            "squeue: unrecognized option `--local'\n",
            "squeue: unrecognized option: local\n",
        ],
        ids=["glibc", "old-glibc", "musl"],
    )
    def test_local_rejected(self, stderr: str) -> None:
        assert parsing.squeue_rejected_local(stderr)

    @pytest.mark.parametrize(
        "stderr",
        [
            "",
            "squeue: unrecognized option '--locale'\n",
            "squeue: unrecognized option '--foo'\n",
            "squeue: unrecognized option: locale\n",
            "slurm_load_jobs error: Invalid job id specified\n",
        ],
    )
    def test_anything_else_is_not(self, stderr: str) -> None:
        assert not parsing.squeue_rejected_local(stderr)


class TestIdsWithoutRows:
    """``QueueAnswer.unseen``: requested ids no command had a row for."""

    def test_own_row_speaks_for_an_id(self) -> None:
        assert parsing.ids_without_rows(["7", "8"], ["7"]) == {"8"}

    @pytest.mark.parametrize("row", ["123_4", "123_[5-9]"])
    def test_task_and_range_rows_speak_for_the_array(self, row: str) -> None:
        assert parsing.ids_without_rows(["123"], [row]) == frozenset()

    def test_a_sibling_row_does_not_speak_for_a_task(self) -> None:
        assert parsing.ids_without_rows(["123_4"], ["123_5", "123"]) == {"123_4"}

    def test_records_speak_for_their_id(self) -> None:
        assert parsing.ids_without_rows(["7"], [], records=["7"]) == frozenset()

    def test_an_unreadable_row_speaks_for_its_array_and_tasks(self) -> None:
        assert parsing.ids_without_rows(
            ["123", "123_4", "8"], [], unreadable=["123"]
        ) == {"8"}

    def test_no_rows(self) -> None:
        assert parsing.ids_without_rows(["123", "7"], []) == {"123", "7"}

    def test_hetjob_component_rows_speak_for_the_job(self) -> None:
        assert parsing.ids_without_rows(["123", "12"], ["123+1"]) == {"12"}


class TestScontrolJobSnapshot:
    """``scontrol show job <id>`` counts only as the job's own record."""

    def test_own_record(self) -> None:
        snap = parsing.scontrol_job_snapshot(
            "7", "JobId=7 JobName=x JobState=COMPLETED ExitCode=0:0\n"
        )
        assert snap is not None and snap.status == "COMPLETED"

    def test_completed_with_a_non_zero_exit_code_is_failed(self) -> None:
        snap = parsing.scontrol_job_snapshot(
            "7", "JobId=7 JobState=COMPLETED ExitCode=2:0\n"
        )
        assert snap is not None and snap.status == "FAILED"

    @pytest.mark.parametrize("output", ["", "\n", "slurm_load_jobs error\n"])
    def test_no_job_state_is_none(self, output: str) -> None:
        assert parsing.scontrol_job_snapshot("7", output) is None

    def test_several_records_are_unknown(self) -> None:
        snap = parsing.scontrol_job_snapshot(
            "7", "JobId=7 JobState=FAILED\n\nJobId=8 JobState=RUNNING\n"
        )
        assert snap is not None and snap.status == "UNKNOWN"

    def test_an_arrays_record_is_unknown_for_the_array_id(self) -> None:
        snap = parsing.scontrol_job_snapshot(
            "123", "JobId=124 ArrayJobId=123 ArrayTaskId=0 JobState=RUNNING\n"
        )
        assert snap is not None and snap.status == "UNKNOWN"

    def test_an_arrays_ended_records_are_unknown_for_the_array_id(self) -> None:
        """Re-review of #299: the worst task's record may be gone already, so
        the ones left do not name the array's end state; scontrol still
        knows the job (status() must not call it not found)."""
        snap = parsing.scontrol_job_snapshot(
            "123", "JobId=124 ArrayJobId=123 ArrayTaskId=0 JobState=FAILED\n"
        )
        assert snap is not None and snap.status == "UNKNOWN"

    def test_a_tasks_record_answers_for_the_task(self) -> None:
        snap = parsing.scontrol_job_snapshot(
            "123_4", "JobId=124 ArrayJobId=123 ArrayTaskId=4 JobState=FAILED\n"
        )
        assert snap is not None and snap.status == "FAILED"

    HET = (
        "JobId=123 HetJobId=123 HetJobOffset=0 JobState={0} ExitCode=0:0\n\n"
        "JobId=124 HetJobId=123 HetJobOffset=1 JobState={1} ExitCode={2}\n"
    )

    def test_hetjob_records_are_folded_while_one_runs(self) -> None:
        """Review of #299: ``scontrol show job`` prints one record per
        component; they are one job's, folded as squeue's rows are."""
        snap = parsing.scontrol_job_snapshot(
            "123", self.HET.format("COMPLETED", "RUNNING", "0:0")
        )
        assert snap is not None and snap.status == "RUNNING"

    def test_ended_hetjob_records_take_the_most_severe_state(self) -> None:
        snap = parsing.scontrol_job_snapshot(
            "123", self.HET.format("COMPLETED", "COMPLETED", "1:0")
        )
        assert snap is not None and snap.status == "FAILED"

    def test_records_of_another_hetjob_are_unknown(self) -> None:
        snap = parsing.scontrol_job_snapshot(
            "124", self.HET.format("COMPLETED", "RUNNING", "0:0")
        )
        assert snap is not None and snap.status == "UNKNOWN"


class TestAccountingDisabled:
    @pytest.mark.parametrize(
        "error",
        [
            "Slurm accounting storage is disabled",
            "sacct exit 1: Slurm accounting storage is disabled",
            "Remote command failed (1): SLURM ACCOUNTING STORAGE IS DISABLED",
        ],
    )
    def test_disabled(self, error: str) -> None:
        assert parsing.accounting_disabled(error)

    @pytest.mark.parametrize(
        "error",
        [
            None,
            "",
            "sacct exit 1: sacct: error: Problem talking to the database: "
            "Connection refused",
            "Slurm unable to initialize storage plugin",
            "Slurm job completion is disabled",
        ],
    )
    def test_anything_else_is_not(self, error: str | None) -> None:
        assert not parsing.accounting_disabled(error)


class TestScontrolArrayEnded:
    """Re-review of #299: an array's ``scontrol`` records that have all
    ended say the array ended, not how (purged tasks are missing)."""

    @staticmethod
    def _records(*states: str) -> str:
        return "\n\n".join(
            f"JobId={124 + i} ArrayJobId=123 ArrayTaskId={i} JobState={s} ExitCode=0:0"
            for i, s in enumerate(states)
        )

    def test_all_ended(self) -> None:
        assert parsing.scontrol_array_ended("123", self._records("COMPLETED", "FAILED"))

    def test_one_ended_record_left(self) -> None:
        assert parsing.scontrol_array_ended("123", self._records("CANCELLED"))

    @pytest.mark.parametrize("active", ["RUNNING", "PENDING", "REQUEUED", "COMPLETING"])
    def test_a_record_still_active_is_not_ended(self, active: str) -> None:
        assert not parsing.scontrol_array_ended(
            "123", self._records("COMPLETED", active)
        )

    def test_another_jobs_records_are_not(self) -> None:
        assert not parsing.scontrol_array_ended("12", self._records("COMPLETED"))

    def test_a_plain_record_is_not(self) -> None:
        assert not parsing.scontrol_array_ended(
            "7", "JobId=7 JobState=COMPLETED ExitCode=0:0\n"
        )

    def test_a_task_id_is_not(self) -> None:
        assert not parsing.scontrol_array_ended("123_0", self._records("COMPLETED"))

    def test_no_records(self) -> None:
        assert not parsing.scontrol_array_ended("123", "")
