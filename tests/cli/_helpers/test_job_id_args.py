"""Tests for srunx.cli._helpers.job_id_args."""

from __future__ import annotations

import pytest
import typer

from srunx.cli._helpers.job_id_args import parse_job_id, parse_job_ids


def test_array_ids_pass_through() -> None:
    assert parse_job_id("123_4") == "123_4"
    assert parse_job_ids(["1", "123_[1-5]"]) == ["1", "123_[1-5]"]


def test_none_stays_none() -> None:
    assert parse_job_ids(None) is None


@pytest.mark.parametrize("bad", ["12a", "", "123+0", "1__2"])
def test_malformed_id_is_a_bad_parameter(bad: str) -> None:
    with pytest.raises(typer.BadParameter):
        parse_job_id(bad)
