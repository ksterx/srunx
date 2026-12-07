"""Tests for ``srunx.slurm.scancel`` (argv building + per-id outcomes).

The stderr fixtures follow ``scancel -v`` as written by SchedMD's
``src/scancel/scancel.c`` (21.08 and master) through ``src/common/log.c``:
``scancel: Terminating job <id>`` is logged *before* the kill request, and a
failed request adds ``scancel: error: Kill job error on job id <id>: <reason>``
(with ``-v`` even for unknown or finished jobs, which scancel otherwise hides
and does not count in its exit code).
"""

from __future__ import annotations

import pytest

from srunx.slurm.scancel import (
    SCANCEL_UNSET_PREFIX,
    CancelOutcome,
    classify_scancel,
    kill_errors,
    normalize_state_filter,
    other_errors,
    parse_uid,
    scancel_argv,
    scancel_env,
    terminated_job_ids,
    validate_scancel_job_id,
)

INVALID = "Invalid job id specified"
DONE = "Job/step already completing or completed"
DENIED = "Access/permission denied"


def _term(job_id: str) -> str:
    return f"scancel: Terminating job {job_id}\n"


def _err(job_id: str, reason: str) -> str:
    return f"scancel: error: Kill job error on job id {job_id}: {reason}\n"


class TestScancelArgv:
    def test_verbose_and_ids_in_order(self) -> None:
        assert scancel_argv(["1", "2_3", "4_[1-3]"]) == [
            "scancel",
            "-v",
            "1",
            "2_3",
            "4_[1-3]",
        ]

    def test_filters_are_limited_to_the_owner(self) -> None:
        # ``--name=-x`` keeps a dash-leading name from being read as a flag.
        assert scancel_argv([], name="-x", state="PENDING", user="1000") == [
            "scancel",
            "-v",
            "--name=-x",
            "--state=PENDING",
            "--user=1000",
        ]

    def test_filters_without_an_owner_are_refused(self) -> None:
        with pytest.raises(ValueError, match="owner"):
            scancel_argv([], name="train")

    def test_rejects_malformed_id(self) -> None:
        with pytest.raises(ValueError):
            scancel_argv(["1; ls"])

    def test_rejects_empty_request(self) -> None:
        with pytest.raises(ValueError):
            scancel_argv([])


class TestValidateScancelJobId:
    @pytest.mark.parametrize("job_id", ["123", "123_4", "123_[1-3]", "123_[1,4-6]"])
    def test_accepts_scancel_forms(self, job_id: str) -> None:
        assert validate_scancel_job_id(job_id) == job_id

    # squeue prints these range forms, but scancel's own parser rejects them.
    @pytest.mark.parametrize(
        "job_id",
        [
            "123_[1-9:2]",
            "123_[1-5%2]",
            "12a",
            "1.0",
            "0",
            "00_4",
            "123_[3-1]",
            "123_[1--3]",
            "123_[1,,3]",
        ],
    )
    def test_rejects_other_forms(self, job_id: str) -> None:
        with pytest.raises(ValueError):
            validate_scancel_job_id(job_id)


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
    def test_confirmed_ids_are_cancelled(self) -> None:
        stderr = _term("1") + _term("2_3") + _term("4_[1-3]")
        assert classify_scancel(["1", "2_3", "4_[1-3]"], 0, stderr) == [
            _ok("1"),
            _ok("2_3"),
            _ok("4_[1-3]"),
        ]

    def test_unknown_and_finished_ids_on_a_clean_exit(self) -> None:
        # scancel exits 0 here: both errors are "ignored" for SIGKILL.
        stderr = (
            _term("1")
            + _term("2")
            + _term("3_4")
            + _err("2", INVALID)
            + _err("3_4", DONE)
        )
        assert classify_scancel(["1", "2", "3_4"], 0, stderr) == [
            _ok("1"),
            CancelOutcome("2", "not_found", INVALID),
            CancelOutcome("3_4", "refused", DONE),
        ]

    def test_permission_denied_is_refused(self) -> None:
        stderr = _term("5") + _err("5", DENIED)
        assert classify_scancel(["5"], 1, stderr) == [
            CancelOutcome("5", "refused", DENIED)
        ]

    def test_task_lines_belong_to_their_array_request(self) -> None:
        # ``scancel --ctld`` answers per job record, e.g. per array task.
        stderr = _term("5_1") + _term("5_2") + _err("5_2", DENIED) + _term("6")
        assert classify_scancel(["5_[1-3]", "6"], 1, stderr) == [
            CancelOutcome("5_[1-3]", "refused", f"5_2: {DENIED}"),
            _ok("6"),
        ]

    def test_unconfirmed_id_is_unknown_even_on_clean_exit(self) -> None:
        got = classify_scancel(["1", "2"], 0, _term("1"))
        assert got[0] == _ok("1")
        assert got[1].status == "unknown"
        assert "did not confirm" in got[1].detail

    def test_verbose_info_lines_are_not_errors(self) -> None:
        stderr = (
            "scancel: Consumable Resources (CR) Node Selection plugin loaded\n"
            + _term("9")
        )
        assert classify_scancel(["9"], 0, stderr) == [_ok("9")]

    def test_unattributed_error_explains_the_unconfirmed_ids(self) -> None:
        stderr = "scancel: error: Unable to contact slurm controller\n"
        got = classify_scancel(["1", "2"], 1, stderr)
        assert [o.status for o in got] == ["unknown", "unknown"]
        assert got[0].detail == "error: Unable to contact slurm controller"

    def test_missing_scancel_binary(self) -> None:
        got = classify_scancel(["9"], 127, "bash: scancel: command not found\n")
        assert got == [
            CancelOutcome(
                "9", "unknown", "bash: scancel: command not found; scancel exited 127"
            )
        ]

    @pytest.mark.parametrize("returncode", [-9, 2, 124, 137, 255])
    def test_abnormal_exit_unconfirms_terminating_ids(self, returncode: int) -> None:
        # scancel itself only exits 0 or 1; "Terminating" precedes the kill
        # request, so a scancel killed mid-run confirmed nothing.
        stderr = _term("1") + _term("2") + _err("2", INVALID)
        got = classify_scancel(["1", "2"], returncode, stderr)
        assert got[0] == CancelOutcome("1", "unknown", f"scancel exited {returncode}")
        assert got[1] == CancelOutcome("2", "not_found", INVALID)

    def test_exit_1_keeps_confirmed_ids(self) -> None:
        stderr = _term("1") + _term("2") + _err("2", DENIED)
        assert classify_scancel(["1", "2"], 1, stderr)[0] == _ok("1")

    def test_silent_nonzero_exit(self) -> None:
        got = classify_scancel(["1"], 2, "")
        assert got == [CancelOutcome("1", "unknown", "scancel exited 2")]


class TestEnvironment:
    def test_scancel_env_drops_target_and_option_variables(self) -> None:
        env = {
            "PATH": "/bin",
            "SLURM_CLUSTERS": "a,b",
            "SLURM_CONF": "/etc/slurm/slurm.conf",
            "SCANCEL_NAME": "x",
            "SCANCEL_INTERACTIVE": "true",
            "SCANCEL_FUTURE": "1",
        }
        assert scancel_env(env) == {
            "PATH": "/bin",
            "SLURM_CONF": "/etc/slurm/slurm.conf",
        }

    def test_shell_prefix_unsets_every_variable_scancel_reads(self) -> None:
        prefix = SCANCEL_UNSET_PREFIX
        assert prefix.startswith("unset SLURM_CLUSTERS ")
        assert prefix.endswith("; ")
        for name in ("SCANCEL_NAME", "SCANCEL_USER", "SCANCEL_INTERACTIVE"):
            assert f" {name}" in prefix


class TestParseUid:
    def test_marker_line_among_profile_output(self) -> None:
        out = "Welcome!\n42\nsrunx-uid=1001\nbye\n"
        assert parse_uid(out) == "1001"

    @pytest.mark.parametrize(
        "out", ["", "1001\n", "srunx-uid=me\n", "srunx-uid=1\nsrunx-uid=2\n"]
    )
    def test_fails_closed(self, out: str) -> None:
        with pytest.raises(ValueError):
            parse_uid(out)


class TestTerminatedJobIds:
    def test_counts_confirmed_jobs_without_errors(self) -> None:
        stderr = (
            _term("10")
            + _term("11")
            + _err("11", DONE)
            + _term("12_3")
            + "scancel: error: No active jobs match ALL job filters, including: "
            "job_name=x\n"
        )
        assert terminated_job_ids(stderr) == ["10", "12_3"]

    def test_nothing_matched(self) -> None:
        assert terminated_job_ids("") == []


def test_kill_errors_and_other_errors() -> None:
    stderr = (
        _term("1")
        + _err("1", DONE)
        + "scancel: Consumable Resources (CR) Node Selection plugin loaded\n"
        + "scancel: error: Unable to contact slurm controller\n"
    )
    assert kill_errors(stderr) == [("1", DONE)]
    assert other_errors(stderr) == ["error: Unable to contact slurm controller"]
