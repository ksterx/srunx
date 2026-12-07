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
