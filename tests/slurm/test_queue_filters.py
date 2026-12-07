"""Tests for srunx.slurm.queue_filters (shared by ``srunx squeue`` and MCP)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from srunx.slurm.queue_filters import (
    compile_patterns,
    filter_by_job_ids,
    filter_queue_jobs,
)


def _job(job_id="1", name="train", partition="gpu", nodelist="n1", requested=None):
    return SimpleNamespace(
        job_id=job_id,
        name=name,
        partition=partition,
        nodelist=nodelist,
        requested_nodelist=requested,
    )


class TestCompilePatterns:
    def test_compiles_each(self):
        pats = compile_patterns(["a.*", "b"])
        assert [p.pattern for p in pats] == ["a.*", "b"]

    def test_none_is_empty(self):
        assert compile_patterns(None) == []

    def test_invalid_regex_is_value_error(self):
        with pytest.raises(ValueError, match="Invalid regular expression"):
            compile_patterns(["("])


class TestFilterQueueJobs:
    def test_include_matches_any_location_field(self):
        jobs = [_job("1", name="train"), _job("2", name="eval", partition="cpu")]
        out = filter_queue_jobs(jobs, compile_patterns(["cpu"]), [])
        assert [j.job_id for j in out] == ["2"]

    def test_exclude_wins(self):
        jobs = [_job("1", name="train"), _job("2", name="eval")]
        out = filter_queue_jobs(
            jobs, compile_patterns(["."]), compile_patterns(["eval"])
        )
        assert [j.job_id for j in out] == ["1"]

    def test_no_patterns_keeps_all(self):
        jobs = [_job("1"), _job("2")]
        assert filter_queue_jobs(jobs, [], []) == jobs


class TestFilterByJobIds:
    def test_keeps_only_wanted_ids_as_strings(self):
        jobs = [_job("1"), _job("123_4"), _job("5")]
        assert [j.job_id for j in filter_by_job_ids(jobs, ["123_4", "5"])] == [
            "123_4",
            "5",
        ]

    def test_empty_means_no_filter(self):
        jobs = [_job("1")]
        assert filter_by_job_ids(jobs, None) == jobs
