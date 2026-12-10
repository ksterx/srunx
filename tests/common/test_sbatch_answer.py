"""Tests for srunx.common.sbatch_answer: one rule for sbatch's answer.

Every sbatch route (SSH since #282, local since #292) passes the job id it
found on a whole stdout line, sbatch's exit code and its output to
:func:`judge_sbatch_answer`, which says whether the job exists, was refused
(``None``) or may exist (:class:`SbatchIndeterminateError`).
"""

from __future__ import annotations

from typing import Any
from unittest.mock import Mock

import pytest

from srunx.common.exceptions import SbatchIndeterminateError
from srunx.common.sbatch_answer import COMMUNICATION_FAILURES, judge_sbatch_answer

TIMED_OUT = (
    "sbatch: error: Batch job submission failed: Socket timed out on send/recv "
    "operation"
)
RETRYING = (
    "sbatch: error: Slurm temporarily unable to accept job, sleeping and retrying."
)
INVALID_PARTITION = (
    "sbatch: error: Batch job submission failed: Invalid partition name specified"
)
CONNECT_FAILURE = (
    "sbatch: error: Batch job submission failed: Unable to contact slurm "
    "controller (connect failure)"
)
CONNECTION_FAILURE = (
    "sbatch: error: Batch job submission failed: Communication connection failure"
)


def _judge(
    job_id: str | None,
    exit_code: int,
    *,
    stdout: str = "",
    stderr: str = "",
    logger: Any = None,
) -> str | None:
    return judge_sbatch_answer(
        job_id,
        exit_code,
        "the detail",
        stdout=stdout,
        stderr=stderr,
        logger=logger if logger is not None else Mock(),
    )


class TestJudgeSbatchAnswer:
    @pytest.mark.parametrize("exit_code", [0, 1, 137, -9])
    def test_a_job_id_means_the_job_exists(self, exit_code: int) -> None:
        logger = Mock()

        assert _judge("123", exit_code, stderr=TIMED_OUT, logger=logger) == "123"

        if exit_code:
            warning = str(logger.warning.call_args)
            assert str(exit_code) in warning and "123" in warning
        else:
            logger.warning.assert_not_called()

    @pytest.mark.parametrize(
        ("stderr", "exit_code"),
        [
            ("", 0),
            (INVALID_PARTITION, 0),
            ("Killed", 137),
            (RETRYING, 137),
            ("", -9),
            (TIMED_OUT, 1),
            (f"{RETRYING}\n{TIMED_OUT}", 1),
            (f"{INVALID_PARTITION}\n{TIMED_OUT}", 1),
        ]
        + [
            (f"sbatch: error: Batch job submission failed: {failure}", 1)
            for failure in COMMUNICATION_FAILURES
        ],
    )
    def test_a_job_may_exist(self, stderr: str, exit_code: int) -> None:
        with pytest.raises(SbatchIndeterminateError, match="a job may exist"):
            _judge(None, exit_code, stderr=stderr)

    @pytest.mark.parametrize("exit_code", [137, -9])
    def test_a_signal_is_named(self, exit_code: int) -> None:
        with pytest.raises(SbatchIndeterminateError, match="killed by signal 9;"):
            _judge(None, exit_code)

    def test_an_error_line_on_stdout_counts(self) -> None:
        with pytest.raises(SbatchIndeterminateError, match="Socket timed out"):
            _judge(None, 1, stdout=TIMED_OUT)

    @pytest.mark.parametrize(
        ("stderr", "exit_code"),
        [
            (INVALID_PARTITION, 1),
            (f"{TIMED_OUT}\n{INVALID_PARTITION}", 1),
            (CONNECT_FAILURE, 1),
            (CONNECTION_FAILURE, 1),
            # not an ``sbatch: error:`` line, so it does not decide
            (f"note: {TIMED_OUT}", 1),
            ("", 1),
            ("bash: line 1: sbatch: command not found", 127),
        ],
    )
    def test_nothing_was_submitted(self, stderr: str, exit_code: int) -> None:
        assert _judge(None, exit_code, stderr=stderr) is None

    def test_failures_before_the_request_left_are_not_listed(self) -> None:
        for text in (CONNECT_FAILURE, CONNECTION_FAILURE):
            assert not any(failure in text for failure in COMMUNICATION_FAILURES)
