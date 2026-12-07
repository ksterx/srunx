"""Tests for ``srunx.slurm.scancel`` (argv building + per-id outcomes)."""

from __future__ import annotations

import pytest

from srunx.slurm.scancel import (
    CancelOutcome,
    classify_scancel,
    normalize_state_filter,
    scancel_argv,
)


class TestScancelArgv:
    def test_ids_in_order(self) -> None:
        assert scancel_argv(["1", "2_3", "4_[1-3]"]) == [
            "scancel",
            "1",
            "2_3",
            "4_[1-3]",
        ]

    def test_filters_use_equals_form(self) -> None:
        # ``--name=-x`` keeps a dash-leading name from being read as a flag.
        assert scancel_argv([], name="-x", state="PENDING") == [
            "scancel",
            "--name=-x",
            "--state=PENDING",
        ]

    def test_rejects_malformed_id(self) -> None:
        with pytest.raises(ValueError):
            scancel_argv(["1; ls"])

    def test_rejects_empty_request(self) -> None:
        with pytest.raises(ValueError):
            scancel_argv([])


class TestNormalizeStateFilter:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("pending", "PENDING"),
            ("PD", "PD"),
            ("r", "R"),
            ("Suspended", "SUSPENDED"),
        ],
    )
    def test_accepts_scancel_states(self, value: str, expected: str) -> None:
        assert normalize_state_filter(value) == expected

    @pytest.mark.parametrize("value", ["COMPLETED", "", "RUNNING,PENDING"])
    def test_rejects_other_states(self, value: str) -> None:
        with pytest.raises(ValueError):
            normalize_state_filter(value)


def _ok(job_id: str) -> CancelOutcome:
    return CancelOutcome(job_id, "cancelled")


class TestClassifyScancel:
    def test_clean_exit_cancels_every_id(self) -> None:
        assert classify_scancel(["1", "2"], 0, "") == [_ok("1"), _ok("2")]

    def test_per_id_errors(self) -> None:
        stderr = (
            "scancel: error: Kill job error on job id 2: Invalid job id specified\n"
            "scancel: error: Kill job error on job id 3_4: "
            "Job/step already completing or completed\n"
        )
        got = classify_scancel(["1", "2", "3_4"], 1, stderr)
        assert got == [
            _ok("1"),
            CancelOutcome("2", "not_found", "Invalid job id specified"),
            CancelOutcome("3_4", "refused", "Job/step already completing or completed"),
        ]

    def test_range_id_with_colon_step(self) -> None:
        stderr = (
            "scancel: error: Kill job error on job id 7_[1-9:2]: "
            "Access/permission denied\n"
        )
        got = classify_scancel(["7_[1-9:2]"], 1, stderr)
        assert got == [
            CancelOutcome("7_[1-9:2]", "refused", "Access/permission denied")
        ]

    def test_task_error_is_attributed_to_its_array_request(self) -> None:
        stderr = (
            "scancel: error: Kill job error on job id 5_2: Access/permission denied\n"
        )
        got = classify_scancel(["5_[1-3]", "6"], 1, stderr)
        assert got == [
            CancelOutcome("5_[1-3]", "refused", "5_2: Access/permission denied"),
            _ok("6"),
        ]

    def test_single_id_gets_an_unattributed_error(self) -> None:
        got = classify_scancel(["9"], 1, "scancel: error: Invalid job id specified\n")
        assert got == [CancelOutcome("9", "not_found", "Invalid job id specified")]

    def test_stderr_noise_on_clean_exit_is_ignored(self) -> None:
        assert classify_scancel(["9"], 0, "Welcome to the cluster\n") == [_ok("9")]

    def test_missing_scancel_binary_fails_a_single_id(self) -> None:
        got = classify_scancel(["9"], 127, "bash: scancel: command not found\n")
        assert got == [CancelOutcome("9", "failed", "bash: scancel: command not found")]

    def test_unexplained_failure_marks_the_rest_failed(self) -> None:
        stderr = (
            "scancel: error: Kill job error on job id 2: Invalid job id specified\n"
            "scancel: error: Unable to contact slurm controller\n"
        )
        got = classify_scancel(["1", "2"], 1, stderr)
        assert got[0].status == "failed"
        assert "Unable to contact slurm controller" in got[0].detail
        assert got[1] == CancelOutcome("2", "not_found", "Invalid job id specified")

    def test_silent_nonzero_exit_is_a_failure(self) -> None:
        got = classify_scancel(["1", "2"], 127, "")
        assert [o.status for o in got] == ["failed", "failed"]
        assert "127" in got[0].detail

    def test_error_line_on_clean_exit_still_counts(self) -> None:
        stderr = (
            "scancel: error: Kill job error on job id 2: Invalid job id specified\n"
        )
        got = classify_scancel(["1", "2"], 0, stderr)
        assert got == [
            _ok("1"),
            CancelOutcome("2", "not_found", "Invalid job id specified"),
        ]
