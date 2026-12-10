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

    def test_hetjob_and_short_plain_rows_are_skipped_unmarked(self) -> None:
        unreadable: set[str] = set()
        rows = parse_squeue_status_rows(
            "124+0|RUNNING|N/A|0:10|n2\n125|RUNNING\n", unreadable=unreadable
        )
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

    def test_hetjob_rows_are_skipped_unmarked(self) -> None:
        unreadable: set[str] = set()
        rows = parse_sacct_status_rows(
            "124+0|COMPLETED|N/A|N/A|0:10|n1\n124+0.batch|COMPLETED|N/A|N/A|0:10|n1\n",
            unreadable=unreadable,
        )
        assert rows == []
        assert unreadable == set()
