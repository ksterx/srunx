"""Tests for srunx.domain.job_ids."""

from __future__ import annotations

import pytest

from srunx.domain.job_ids import (
    array_task,
    base_job_id,
    het_job_id,
    is_array_range,
    normalize_job_id,
    try_parse_job_id,
)


class TestNormalizeJobId:
    def test_int_becomes_decimal_string(self) -> None:
        assert normalize_job_id(123) == "123"

    @pytest.mark.parametrize("value", ["123", "123_4", "123_[1-5]", "123_[1-5%2]"])
    def test_valid_ids_are_returned_unchanged(self, value: str) -> None:
        assert normalize_job_id(value) == value

    @pytest.mark.parametrize(
        "value", ["12a", "", "1__2", "123+0", "123_", "_4", " 1", "123\n", "123_4\n"]
    )
    def test_malformed_ids_are_rejected(self, value: str) -> None:
        with pytest.raises(ValueError):
            normalize_job_id(value)

    @pytest.mark.parametrize("value", [True, -1])
    def test_bool_and_negative_int_rejected(self, value: int) -> None:
        with pytest.raises(ValueError):
            normalize_job_id(value)


class TestTryParseJobId:
    def test_valid(self) -> None:
        assert try_parse_job_id("123_4") == "123_4"

    @pytest.mark.parametrize("text", ["123+0", "", "abc", "1__2", "123\n"])
    def test_unmodelled_returns_none_without_raising(self, text: str) -> None:
        assert try_parse_job_id(text) is None


class TestHelpers:
    def test_base_job_id(self) -> None:
        assert base_job_id("123_4") == "123"
        assert base_job_id("123_[1-5]") == "123"
        assert base_job_id("123") == "123"

    def test_array_task(self) -> None:
        assert array_task("123_4") == "4"
        assert array_task("123_[1-5]") == "[1-5]"
        assert array_task("123") is None

    def test_is_array_range(self) -> None:
        assert is_array_range("123_[1-5]") is True
        assert is_array_range("123_4") is False
        assert is_array_range("123") is False


class TestHasPositiveBase:
    def test_positive(self) -> None:
        from srunx.domain.job_ids import has_positive_base

        assert has_positive_base("1") and has_positive_base("123_4")
        assert has_positive_base("10")

    def test_zero_base(self) -> None:
        from srunx.domain.job_ids import has_positive_base

        assert not has_positive_base("0")
        assert not has_positive_base("000_4")


class TestIsWellFormedTaskRange:
    @pytest.mark.parametrize("task", ["[1-3]", "[0]", "[1,4-6]", "[3-3]", "[007-9]"])
    def test_accepts(self, task: str) -> None:
        from srunx.domain.job_ids import is_well_formed_task_range

        assert is_well_formed_task_range(task)

    @pytest.mark.parametrize(
        "task", ["[3-1]", "[1--3]", "[-3]", "[1,,3]", "[]", "[1-]", "[1-3", "4"]
    )
    def test_rejects(self, task: str) -> None:
        from srunx.domain.job_ids import is_well_formed_task_range

        assert not is_well_formed_task_range(task)


class TestIsSlurmJobIdInRange:
    @pytest.mark.parametrize(
        "job_id", ["1", "4294967293", "123_0", "123_4000000", "123_[0-3,7]"]
    )
    def test_accepts(self, job_id: str) -> None:
        from srunx.domain.job_ids import is_slurm_job_id_in_range

        assert is_slurm_job_id_in_range(job_id)

    @pytest.mark.parametrize(
        "job_id",
        [
            "0",
            "4294967294",  # NO_VAL
            "4294967419",  # wraps to 123 as a uint32
            "123_4000001",
            "123_4294967419",
            "123_[1-4294967419]",
            "0123",
            "123_04",
            "123_[01-3]",
        ],
    )
    def test_rejects(self, job_id: str) -> None:
        from srunx.domain.job_ids import is_slurm_job_id_in_range

        assert not is_slurm_job_id_in_range(job_id)

    @pytest.mark.parametrize(
        ("row_id", "job_id"),
        [("123+0", "123"), ("123+12", "123")],
    )
    def test_het_job_id_of_a_component_row(self, row_id: str, job_id: str) -> None:
        assert het_job_id(row_id) == job_id

    @pytest.mark.parametrize(
        "row_id", ["123", "123_4", "123_[1-5]", "123+", "+0", "123+0.batch", "1+2+3"]
    )
    def test_het_job_id_of_anything_else_is_none(self, row_id: str) -> None:
        assert het_job_id(row_id) is None
