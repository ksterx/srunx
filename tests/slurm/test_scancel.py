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
    SCANCEL_CLUSTERS_CHECK,
    SCANCEL_ENV_PREFIXES,
    UID_COMMAND,
    CancelOutcome,
    classify_scancel,
    kill_errors,
    normalize_state_filter,
    other_errors,
    parse_scancel_exit,
    parse_scancel_refusal,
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
    def test_scancel_env_keeps_one_cluster_and_drops_scancel_options(self) -> None:
        """One ``SLURM_CLUSTERS`` cluster is where sbatch put the job, so
        scancel must look there too; ``SCANCEL_*`` only change scancel."""
        env = {
            "PATH": "/bin",
            "SLURM_CLUSTERS": "gpu",
            "SLURM_CONF": "/etc/slurm/slurm.conf",
            "SCANCEL_NAME": "x",
            "SCANCEL_INTERACTIVE": "true",
            "SCANCEL_FUTURE": "1",
        }
        assert scancel_env(env) == {
            "PATH": "/bin",
            "SLURM_CLUSTERS": "gpu",
            "SLURM_CONF": "/etc/slurm/slurm.conf",
        }

    def test_empty_cluster_variable_is_dropped(self) -> None:
        assert scancel_env({"PATH": "/bin", "SLURM_CLUSTERS": ""}) == {"PATH": "/bin"}

    @pytest.mark.parametrize("value", ["a,b", "all", "All"])
    def test_several_clusters_are_refused(self, value: str) -> None:
        from srunx.common.exceptions import AmbiguousClustersError

        with pytest.raises(AmbiguousClustersError, match="SLURM_CLUSTERS"):
            scancel_env({"SLURM_CLUSTERS": value})


class TestRemoteShell:
    """:func:`remote_scancel_command` run by a real bash with a stand-in scancel,
    after the shared unset loop as the SSH adapter sends it."""

    @staticmethod
    def _run(tmp_path, before: str = "", **env: str):
        import subprocess

        from srunx.ssh.core.slurm import unset_env_command

        fake = tmp_path / "scancel"
        fake.write_text(
            "#!/bin/sh\n"
            'echo "clusters=${SLURM_CLUSTERS-unset} name=${SCANCEL_NAME-unset}" >&2\n'
        )
        fake.chmod(0o755)
        command = (
            before
            + unset_env_command(SCANCEL_ENV_PREFIXES)
            + " && "
            + remote_scancel_command(["scancel", "-v", "5"])
        )
        return subprocess.run(
            ["bash", "-c", command],
            env={"PATH": f"{tmp_path}:/usr/bin:/bin", **env},
            capture_output=True,
            text=True,
            check=False,
        )

    def test_one_cluster_reaches_scancel(self, tmp_path, real_subprocess) -> None:
        proc = self._run(tmp_path, SLURM_CLUSTERS="gpu", SCANCEL_NAME="x")
        assert proc.stderr == "\nclusters=gpu name=unset\n"
        assert parse_scancel_exit(proc.stdout) == 0
        assert parse_scancel_refusal(proc.stdout) is None

    def test_empty_cluster_variable_is_unset(self, tmp_path, real_subprocess) -> None:
        proc = self._run(tmp_path, SLURM_CLUSTERS="")
        assert proc.stderr == "\nclusters=unset name=unset\n"

    def test_unfinished_profile_lines_do_not_hide_the_markers(
        self, tmp_path, real_subprocess
    ) -> None:
        """Each marker and scancel's first line start a line of their own."""
        proc = self._run(tmp_path, "printf motd; printf warn >&2; ")
        assert proc.stderr.splitlines()[-1] == "clusters=unset name=unset"
        assert parse_scancel_exit(proc.stdout) == 0
        refused = self._run(tmp_path, "printf motd; ", SLURM_CLUSTERS="a,b")
        assert parse_scancel_refusal(refused.stdout) == "SLURM_CLUSTERS"

    @pytest.mark.parametrize("value", ["a,b", "all", "ALL"])
    def test_several_clusters_stop_before_scancel(
        self, tmp_path, real_subprocess, value: str
    ) -> None:
        proc = self._run(tmp_path, SLURM_CLUSTERS=value)
        assert proc.stderr == ""  # scancel never ran
        assert parse_scancel_refusal(proc.stdout) == "SLURM_CLUSTERS"
        assert parse_scancel_exit(proc.stdout) is None

    def test_read_only_scancel_variable_stops_before_scancel(
        self, tmp_path, real_subprocess
    ) -> None:
        """#300: scancel never runs with a filter or prompt it was given."""
        proc = self._run(tmp_path, "readonly SCANCEL_NAME; ", SCANCEL_NAME="x")
        assert proc.returncode == 1
        assert "srunx-unset-failed=SCANCEL_NAME" in proc.stderr.splitlines()
        assert "name=" not in proc.stderr  # scancel never ran
        assert parse_scancel_exit(proc.stdout) is None

    def test_read_only_empty_cluster_variable_stops_before_scancel(
        self, tmp_path, real_subprocess
    ) -> None:
        proc = self._run(tmp_path, "readonly SLURM_CLUSTERS; ", SLURM_CLUSTERS="")
        assert proc.returncode != 0
        assert "clusters=" not in proc.stderr  # scancel never ran
        assert parse_scancel_exit(proc.stdout) is None

    def test_refusal_marker_must_be_a_whole_line(self) -> None:
        assert (
            parse_scancel_refusal("motd srunx-scancel-refused=SLURM_CLUSTERS\n") is None
        )
        assert parse_scancel_refusal("") is None


class TestScancelExitMarker:
    def test_marker_is_grouped_with_scancel_after_the_cluster_check(self) -> None:
        """#300: the marker follows scancel inside one group, and the group
        runs only when everything before it succeeded."""
        assert remote_scancel_command(["scancel", "-v", "1_[1-3]"]) == (
            SCANCEL_CLUSTERS_CHECK + " && { printf '\\n' >&2; scancel -v '1_[1-3]'; "
            "printf '\\nsrunx-scancel-exit=%s\\n' \"$?\"; }"
        )

    def test_failed_step_before_it_prints_no_marker(
        self, tmp_path, real_subprocess
    ) -> None:
        import subprocess

        fake = tmp_path / "scancel"
        fake.write_text("#!/bin/sh\necho ran >&2\n")
        fake.chmod(0o755)
        proc = subprocess.run(
            [
                "bash",
                "-c",
                "false && " + remote_scancel_command(["scancel", "-v", "5"]),
            ],
            env={"PATH": f"{tmp_path}:/usr/bin:/bin"},
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 1
        assert proc.stderr == ""
        assert parse_scancel_exit(proc.stdout) is None

    def test_shell_text_suits_a_csh_login_shell(self) -> None:
        """One line and no ``!`` history event: the command reaches the
        cluster through the account's login shell, which may be csh / tcsh."""
        import re

        text = remote_scancel_command(["scancel", "-v", "--name=a b", "5"])
        assert "\n" not in text
        assert re.search(r"!\S", text) is None

    def test_marker_gives_scancel_own_exit(self) -> None:
        assert parse_scancel_exit("motd\nsrunx-scancel-exit=210\n") == 210

    @pytest.mark.parametrize(
        "out",
        ["", "srunx-scancel-exit=\n", "srunx-scancel-exit=1\nsrunx-scancel-exit=0\n"],
    )
    def test_missing_or_ambiguous_marker(self, out: str) -> None:
        assert parse_scancel_exit(out) is None


class TestParseUid:
    def test_marker_starts_its_own_line_in_bash(self, real_subprocess) -> None:
        """A login profile may leave its last line unfinished (#300 review)."""
        import os
        import subprocess

        proc = subprocess.run(
            ["bash", "-c", "printf motd; " + UID_COMMAND],
            capture_output=True,
            text=True,
            check=True,
        )
        assert parse_uid(proc.stdout) == str(os.getuid())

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
            "Slurm backup controller in standby mode",
            "Zero Bytes were transmitted or received",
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
