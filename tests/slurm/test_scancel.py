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
    parse_scancel_exit,
    parse_uid,
    remote_scancel_command,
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

    @pytest.mark.parametrize(
        "name", ["a\nscancel: Terminating job 9", "a\rb", "a\x00", "a\x7f"]
    )
    def test_name_with_control_characters_is_refused(self, name: str) -> None:
        with pytest.raises(ValueError, match="control"):
            scancel_argv([], name=name, user="1000")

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
            "4294967419",
            "123_4294967419",
            "0123",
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
        assert classify_scancel(["1", "2_3", "4_[1-3]"], 0, stderr, completed=True) == [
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
        assert classify_scancel(["1", "2", "3_4"], 0, stderr, completed=True) == [
            _ok("1"),
            CancelOutcome("2", "not_found", INVALID),
            CancelOutcome("3_4", "refused", DONE),
        ]

    def test_permission_denied_is_refused(self) -> None:
        stderr = _term("5") + _err("5", DENIED)
        assert classify_scancel(["5"], 1, stderr, completed=True) == [
            CancelOutcome("5", "refused", DENIED)
        ]

    def test_task_lines_belong_to_their_array_request(self) -> None:
        # ``scancel --ctld`` answers per job record, e.g. per array task.
        stderr = _term("5_1") + _term("5_2") + _err("5_2", DENIED) + _term("6")
        assert classify_scancel(["5_[1-3]", "6"], 1, stderr, completed=True) == [
            CancelOutcome("5_[1-3]", "refused", f"5_2: {DENIED}"),
            _ok("6"),
        ]

    def test_unconfirmed_id_is_unknown_even_on_clean_exit(self) -> None:
        got = classify_scancel(["1", "2"], 0, _term("1"), completed=True)
        assert got[0] == _ok("1")
        assert got[1].status == "unknown"
        assert "did not confirm" in got[1].detail

    def test_verbose_info_lines_are_not_errors(self) -> None:
        stderr = (
            "scancel: Consumable Resources (CR) Node Selection plugin loaded\n"
            + _term("9")
        )
        assert classify_scancel(["9"], 0, stderr, completed=True) == [_ok("9")]

    def test_unattributed_error_explains_the_unconfirmed_ids(self) -> None:
        stderr = "scancel: error: Unable to contact slurm controller\n"
        got = classify_scancel(["1", "2"], 1, stderr, completed=True)
        assert [o.status for o in got] == ["unknown", "unknown"]
        assert got[0].detail == "error: Unable to contact slurm controller"

    def test_missing_scancel_binary(self) -> None:
        got = classify_scancel(
            ["9"], 127, "bash: scancel: command not found\n", completed=True
        )
        assert got == [
            CancelOutcome("9", "unknown", "bash: scancel: command not found")
        ]

    def test_errno_exit_keeps_confirmed_ids(self) -> None:
        # scancel exits with the low 8 bits of the Slurm errno, e.g.
        # ESLURM_ACCESS_DENIED (2002) -> 210, after cancelling the others.
        stderr = _term("1") + _term("2") + _err("2", DENIED)
        assert classify_scancel(["1", "2"], 210, stderr, completed=True) == [
            _ok("1"),
            CancelOutcome("2", "refused", DENIED),
        ]

    def test_unfinished_scancel_confirms_nothing(self) -> None:
        # "Terminating" precedes the kill request: a scancel that did not run
        # to completion may have stopped right after it.
        stderr = _term("1") + _term("2") + _err("2", INVALID)
        got = classify_scancel(["1", "2"], -9, stderr, completed=False)
        assert got[0] == CancelOutcome("1", "unknown", "scancel did not finish (-9)")
        assert got[1] == CancelOutcome("2", "not_found", INVALID)

    def test_silent_nonzero_exit(self) -> None:
        got = classify_scancel(["1"], 2, "", completed=True)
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

    def test_shell_prefix_unsets_by_prefix(self) -> None:
        assert SCANCEL_UNSET_PREFIX == (
            'for v in $(compgen -e); do case $v in SCANCEL_*) unset "$v";; esac; '
            "done; unset SLURM_CLUSTERS; "
        )


class TestScancelExitMarker:
    def test_command_appends_the_marker(self) -> None:
        assert remote_scancel_command(["scancel", "-v", "1_[1-3]"]) == (
            SCANCEL_UNSET_PREFIX
            + "scancel -v '1_[1-3]'; printf 'srunx-scancel-exit=%s\\n' \"$?\""
        )

    def test_marker_gives_scancel_own_exit(self) -> None:
        assert parse_scancel_exit("motd\nsrunx-scancel-exit=210\n") == 210

    @pytest.mark.parametrize(
        "out",
        ["", "srunx-scancel-exit=\n", "srunx-scancel-exit=1\nsrunx-scancel-exit=0\n"],
    )
    def test_missing_or_ambiguous_marker(self, out: str) -> None:
        assert parse_scancel_exit(out) is None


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

    def test_range_lines_count_once_and_odd_ids_are_ignored(self) -> None:
        stderr = _term("123_[0-99%4]") + _term("999;rm") + _term("7")
        assert terminated_job_ids(stderr) == ["123_[0-99%4]", "7"]


def test_kill_errors_and_other_errors() -> None:
    stderr = (
        _term("1")
        + _err("1", DONE)
        + "scancel: Consumable Resources (CR) Node Selection plugin loaded\n"
        + "scancel: error: Unable to contact slurm controller\n"
    )
    assert kill_errors(stderr) == [("1", DONE)]
    assert other_errors(stderr) == ["error: Unable to contact slurm controller"]


class TestRaiseUnlessCancelled:
    """How a single-id ``cancel()`` reports scancel's verdict (#283)."""

    @staticmethod
    def _raise(outcome: CancelOutcome) -> None:
        from srunx.slurm.scancel import raise_unless_cancelled

        raise_unless_cancelled(outcome)

    def test_confirmed_cancel_returns(self) -> None:
        self._raise(_ok("5"))

    def test_unknown_id_is_not_found(self) -> None:
        from srunx.common.exceptions import JobNotFoundError

        with pytest.raises(JobNotFoundError, match="Job 5 not found"):
            self._raise(CancelOutcome("5", "not_found", INVALID))

    @pytest.mark.parametrize("detail", [DONE, f"5_1: {DONE}; 5_2: {DONE}"])
    def test_finished_job_is_already_terminal(self, detail: str) -> None:
        from srunx.common.exceptions import JobAlreadyTerminalError

        with pytest.raises(JobAlreadyTerminalError, match="Job 5"):
            self._raise(CancelOutcome("5", "refused", detail))

    @pytest.mark.parametrize("detail", [DENIED, f"{DONE}; {DENIED}"])
    def test_other_refusal_is_refused(self, detail: str) -> None:
        from srunx.common.exceptions import JobCancelRefusedError

        with pytest.raises(JobCancelRefusedError, match="permission denied"):
            self._raise(CancelOutcome("5", "refused", detail))

    @pytest.mark.parametrize(
        "reason",
        [
            "Unable to contact slurm controller (connect failure)",
            "Socket timed out on send/recv operation",
            f"{DONE}; 5_2: Unable to contact slurm controller (send failure)",
        ],
    )
    def test_controller_not_reached_is_unavailable(self, reason: str) -> None:
        """scancel names the id but the kill request may not have arrived."""
        from srunx.common.exceptions import SchedulerUnavailableError

        with pytest.raises(SchedulerUnavailableError) as info:
            self._raise(CancelOutcome("5", "refused", reason))
        assert info.value.detail == reason

    def test_unconfirmed_cancel_is_unavailable(self) -> None:
        from srunx.common.exceptions import SchedulerUnavailableError

        with pytest.raises(SchedulerUnavailableError) as info:
            self._raise(CancelOutcome("5", "unknown", "scancel did not finish (-9)"))
        assert info.value.detail == "scancel did not finish (-9)"
        assert "5" in str(info.value)
