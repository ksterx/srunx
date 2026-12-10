"""Tests for srunx.slurm.clients.local.LocalClient.

Focus: the submission-environment route (REQ-5). Local submit must invoke
sbatch with ``--export=ALL`` and a process environment composed as
``{**os.environ, **job.environment.env_vars}`` for both the Job and the
ShellJob branch. ``subprocess.run`` is mocked at the call site so we can
inspect the argv and the ``env=`` mapping.
"""

from __future__ import annotations

import os
import subprocess
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from srunx.domain import Job, JobEnvironment, ShellJob
from srunx.slurm.clients.local import LocalClient


def _fake_run_result(job_id: str = "12345") -> MagicMock:
    result = MagicMock()
    result.stdout = job_id
    result.stderr = ""
    result.returncode = 0
    return result


@pytest.fixture
def client() -> LocalClient:
    return LocalClient()


class TestLocalSubmitExportAll:
    def test_job_branch_export_all_and_merged_env(self, client):
        job = Job(
            name="job_export_test",
            command=["echo", "hi"],
            environment=JobEnvironment(env_vars={"FOO": "bar"}),
            log_dir="",
            work_dir="",
        )
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            return_value=_fake_run_result(),
        ) as mock_run:
            client.submit(job)

        args, kwargs = mock_run.call_args
        argv = args[0]
        assert "--export=ALL" in argv
        passed_env = kwargs["env"]
        # Merged over os.environ, with the job env_var present.
        assert passed_env["FOO"] == "bar"
        for key in os.environ:
            assert key in passed_env

    def test_shell_job_branch_export_all_and_merged_env(self, client, tmp_path):
        user_script = tmp_path / "run.sh"
        user_script.write_text("#!/bin/bash\necho hi\n")
        job = ShellJob(
            name="shell_export_test",
            script_path=str(user_script),
            environment=JobEnvironment(env_vars={"FOO": "bar"}),
        )
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            return_value=_fake_run_result(),
        ) as mock_run:
            client.submit(job)

        args, kwargs = mock_run.call_args
        argv = args[0]
        assert "--export=ALL" in argv
        passed_env = kwargs["env"]
        assert passed_env["FOO"] == "bar"
        for key in os.environ:
            assert key in passed_env


class TestLocalSubmitNoEnvPreservesExportPolicy:
    """No --env → leave the script's / site's export policy untouched.

    A command-line ``--export`` overrides a script's own ``#SBATCH
    --export=NONE``, so we must NOT force ``--export=ALL`` (nor override the
    child env) when no job env vars were requested.
    """

    def test_job_branch_no_env(self, client):
        job = Job(
            name="plain_job",
            command=["echo", "hi"],
            log_dir="",
            work_dir="",
        )
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            return_value=_fake_run_result(),
        ) as mock_run:
            client.submit(job)

        args, kwargs = mock_run.call_args
        assert "--export=ALL" not in args[0]
        assert kwargs["env"] is None

    def test_shell_job_branch_no_env(self, client, tmp_path):
        user_script = tmp_path / "run.sh"
        user_script.write_text("#!/bin/bash\necho hi\n")
        job = ShellJob(name="plain_shell", script_path=str(user_script))
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            return_value=_fake_run_result(),
        ) as mock_run:
            client.submit(job)

        args, kwargs = mock_run.call_args
        assert "--export=ALL" not in args[0]
        assert kwargs["env"] is None

    def test_job_path_override_does_not_break_sbatch_resolution(self, client):
        """A job-level PATH override must not hide sbatch from the launcher.

        ``subprocess.run`` resolves the executable via ``env["PATH"]``; if we
        passed the job's PATH there, a PATH without the SLURM bin dir would
        fail submission before queueing. The launcher must resolve sbatch
        against its own PATH (abs path) while the job still receives PATH via
        --export=ALL.
        """
        job = Job(
            name="path_job",
            command=["echo", "hi"],
            environment=JobEnvironment(env_vars={"PATH": "/custom/bin"}),
            log_dir="",
            work_dir="",
        )
        with (
            patch(
                "srunx.slurm.clients.local.shutil.which",
                return_value="/opt/slurm/bin/sbatch",
            ),
            patch(
                "srunx.slurm.clients.local.subprocess.run",
                return_value=_fake_run_result(),
            ) as mock_run,
        ):
            client.submit(job)

        args, kwargs = mock_run.call_args
        # Launcher invokes the abs-resolved sbatch (not bare "sbatch").
        assert args[0][0] == "/opt/slurm/bin/sbatch"
        # The job still receives the overridden PATH via --export=ALL.
        assert kwargs["env"]["PATH"] == "/custom/bin"
        assert "--export=ALL" in args[0]


class TestExtraSbatchArgs:
    """extra_sbatch_args must reach the local sbatch argv (fixes the bug
    where ``srunx sbatch --local script.sh -t 5:00`` silently dropped -t)."""

    def test_sbatch_invocation_extra_sbatch_args_order_with_env(self):
        from srunx.slurm.clients.local import _sbatch_invocation

        with patch(
            "srunx.slurm.clients.local.shutil.which",
            return_value="/opt/slurm/bin/sbatch",
        ):
            argv, env = _sbatch_invocation(
                "/tmp/s.sh",
                {"FOO": "bar"},
                ["--time=5:00", "--array=1-10"],
            )

        assert argv == [
            "/opt/slurm/bin/sbatch",
            "--parsable",
            "--export=ALL",
            "--time=5:00",
            "--array=1-10",
            "/tmp/s.sh",
        ]
        assert env is not None and env["FOO"] == "bar"

    def test_sbatch_invocation_script_args_after_script(self):
        from srunx.slurm.clients.local import _sbatch_invocation

        argv, _env = _sbatch_invocation(
            "/tmp/s.sh", {}, ["--time=5:00"], ["cfg.yaml", "--prepare-only"]
        )

        assert argv == [
            "sbatch",
            "--parsable",
            "--time=5:00",
            "/tmp/s.sh",
            "cfg.yaml",
            "--prepare-only",
        ]

    def test_sbatch_invocation_extra_sbatch_args_order_without_env(self):
        from srunx.slurm.clients.local import _sbatch_invocation

        argv, env = _sbatch_invocation("/tmp/s.sh", {}, ["--time=5:00", "--array=1-10"])

        assert argv == [
            "sbatch",
            "--parsable",
            "--time=5:00",
            "--array=1-10",
            "/tmp/s.sh",
        ]
        assert env is None

    def test_submit_forwards_extra_sbatch_args_job(self, client):
        job = Job(
            name="job_extra_test",
            command=["echo", "hi"],
            log_dir="",
            work_dir="",
        )
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            return_value=_fake_run_result(),
        ) as mock_run:
            client.submit(job, extra_sbatch_args=["--time=5:00", "--array=1-10"])

        args, _kwargs = mock_run.call_args
        argv = args[0]
        assert "--time=5:00" in argv
        assert "--array=1-10" in argv
        assert (
            argv.index("--time=5:00")
            < argv.index("--array=1-10")
            < argv.index(argv[-1])
        )

    def test_submit_forwards_extra_sbatch_args_shell_job(self, client, tmp_path):
        user_script = tmp_path / "run.sh"
        user_script.write_text("#!/bin/bash\necho hi\n")
        job = ShellJob(name="shell_extra_test", script_path=str(user_script))
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            return_value=_fake_run_result(),
        ) as mock_run:
            client.submit(job, extra_sbatch_args=["--time=5:00", "--array=1-10"])

        args, _kwargs = mock_run.call_args
        argv = args[0]
        assert "--time=5:00" in argv
        assert "--array=1-10" in argv

    def test_export_warning_when_env_present(self, client):
        job = Job(
            name="job_export_warn",
            command=["echo", "hi"],
            environment=JobEnvironment(env_vars={"FOO": "bar"}),
            log_dir="",
            work_dir="",
        )
        with (
            patch(
                "srunx.slurm.clients.local.subprocess.run",
                return_value=_fake_run_result(),
            ),
            patch("srunx.slurm.clients.local.logger") as mock_logger,
        ):
            client.submit(job, extra_sbatch_args=["--export=NONE"])

        assert mock_logger.warning.called


def _completed(stdout: str, returncode: int = 0, stderr: str = "") -> MagicMock:
    res = MagicMock()
    res.stdout = stdout
    res.stderr = stderr
    res.returncode = returncode
    return res


class TestArrayJobIds:
    """Array task ids stay strings on the local client (REQ-F1, F3)."""

    SQUEUE = (
        "123_4|gpu|arr|alice|RUNNING|0:10|1:00:00|1|4|n1|n1|gpu:1\n"
        "123_[5-7%2]|gpu|arr|alice|PENDING|0:00|1:00:00|1|4|(Priority)||gpu:1\n"
        "124+0|gpu|het|alice|RUNNING|0:10|1:00:00|1|4|n2|n2|gpu:1\n"
        "125|gpu|plain|alice|RUNNING|0:10|1:00:00|1|4|n3|n3|gpu:1\n"
    )

    def test_queue_keeps_task_and_range_ids_and_skips_hetjob(self) -> None:
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            return_value=_completed(self.SQUEUE),
        ):
            jobs = LocalClient().queue()

        assert [j.job_id for j in jobs] == ["123_4", "123_[5-7%2]", "125"]

    def test_queue_by_ids_keyed_by_task_id(self) -> None:
        calls: list[list[str]] = []

        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            calls.append(cmd)
            if cmd[0] == "squeue":
                return _completed("123_4|RUNNING|2026-01-01T00:00:00|0:10|n1\n")
            return _completed("")

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            result = LocalClient().queue_by_ids(["123_4"])

        assert list(result) == ["123_4"]
        assert result["123_4"].status == "RUNNING"
        assert calls[0][calls[0].index("--jobs") + 1] == "123_4"

    def test_strict_missing_scheduler_binaries_raise_unavailable(self) -> None:
        from srunx.common.exceptions import SchedulerUnavailableError

        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            raise FileNotFoundError(2, "No such file or directory", cmd[0])

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            assert LocalClient().queue_by_ids(["5"]) == {}  # default: no rows
            with pytest.raises(SchedulerUnavailableError):
                LocalClient().queue_by_ids(["5"], strict=True)

    def test_strict_failing_squeue_and_sacct_raise_with_detail(self) -> None:
        from srunx.common.exceptions import SchedulerUnavailableError

        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            return _completed("", returncode=1, stderr="Unable to contact slurm ctld")

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            with pytest.raises(SchedulerUnavailableError) as raised:
                LocalClient().queue_by_ids(["5"], strict=True)
        assert "Unable to contact" in raised.value.detail

    def test_strict_invalid_job_id_is_just_no_rows(self) -> None:
        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            if cmd[0] == "squeue":
                return _completed(
                    "", returncode=1, stderr="slurm_load_jobs error: Invalid job id"
                )
            return _completed("")

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            assert LocalClient().queue_by_ids(["5"], strict=True) == {}

    def test_strict_failing_squeue_is_fine_when_accounting_answers(self) -> None:
        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            if cmd[0] == "squeue":
                return _completed("", returncode=1, stderr="boom")
            return _completed("5|COMPLETED|N/A|N/A|0:10|n1\n")

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            result = LocalClient().queue_by_ids(["5"], strict=True)
        assert result["5"].status == "COMPLETED"

    def test_range_row_never_answers_for_task_id(self) -> None:
        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            if cmd[0] == "squeue":
                return _completed("123_[4-6]|PENDING|N/A|0:00|\n")
            return _completed("123_[4-6]|COMPLETED|N/A|N/A|0:00|\n")

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            assert LocalClient().queue_by_ids(["123_4"]) == {}

    def test_range_row_requested_by_own_id_is_flagged(self) -> None:
        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            if cmd[0] == "squeue":
                return _completed("123_[4-6]|PENDING|N/A|0:00|\n")
            return _completed("")

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            result = LocalClient().queue_by_ids(["123_[4-6]"])
        assert result["123_[4-6]"].is_array_range is True

    def test_sacct_task_row_kept_and_hetjob_rows_folded(self) -> None:
        """Review of #299: a heterogeneous job's component rows answer for
        the id sbatch printed."""

        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            if cmd[0] == "squeue":
                return _completed("")
            return _completed(
                "123_4|COMPLETED|N/A|N/A|0:10|n1\n"
                "123_4.batch|COMPLETED|N/A|N/A|0:10|n1\n"
                "124+0|COMPLETED|N/A|N/A|0:10|n1\n"
                "124+0.batch|COMPLETED|N/A|N/A|0:10|n1\n"
                "124+1|FAILED|N/A|N/A|0:10|n2\n"
            )

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            result = LocalClient().queue_by_ids(["123_4", "124"])
        assert {jid: snap.status for jid, snap in result.items()} == {
            "123_4": "COMPLETED",
            "124": "FAILED",
        }

    def test_queue_by_ids_rejects_malformed_id(self) -> None:
        with pytest.raises(ValueError):
            LocalClient().queue_by_ids(["12a"])

    def test_cancel_runs_verbose_scancel_on_the_inherited_cluster(self) -> None:
        """#283: the single-id cancel is the same ``scancel -v`` as cancel_many;
        one inherited ``SLURM_CLUSTERS`` cluster (where sbatch put the job) is
        kept, ``SCANCEL_*`` options are not."""
        with (
            patch.dict(
                os.environ,
                {"SLURM_CLUSTERS": "gpu", "SCANCEL_STATE": "PD", "SRUNX_KEEP": "1"},
            ),
            patch(
                "srunx.slurm.clients.local.subprocess.run",
                return_value=_completed("", stderr="scancel: Terminating job 123_4\n"),
            ) as run,
        ):
            LocalClient().cancel("123_4")
        run.assert_called_once()
        assert run.call_args.args[0] == ["scancel", "-v", "123_4"]
        env = run.call_args.kwargs["env"]
        assert env["SLURM_CLUSTERS"] == "gpu"
        assert "SCANCEL_STATE" not in env
        assert env["SRUNX_KEEP"] == "1"

    @pytest.mark.parametrize("method", ["cancel", "cancel_many"])
    def test_several_inherited_clusters_are_refused_before_scancel(
        self, method: str
    ) -> None:
        """scancel would act on every listed cluster, and the job's is unknown."""
        from srunx.common.exceptions import AmbiguousClustersError

        arg = "5" if method == "cancel" else ["5"]
        with (
            patch.dict(os.environ, {"SLURM_CLUSTERS": "gpu,cpu"}),
            patch("srunx.slurm.clients.local.subprocess.run") as run,
            pytest.raises(AmbiguousClustersError, match="SLURM_CLUSTERS"),
        ):
            getattr(LocalClient(), method)(arg)
        run.assert_not_called()

    @pytest.mark.parametrize(
        ("reason", "returncode", "error"),
        [
            ("Invalid job id specified", 0, "JobNotFoundError"),
            ("Job/step already completing or completed", 0, "JobAlreadyTerminalError"),
            ("Access/permission denied", 210, "JobCancelRefusedError"),
        ],
    )
    def test_cancel_reports_scancel_refusals(
        self, reason: str, returncode: int, error: str
    ) -> None:
        """scancel exits 0 for unknown / finished ids under the default signal,
        so only the ``-v`` error line tells they were not cancelled."""
        from srunx.common import exceptions

        stderr = (
            "scancel: Terminating job 5\n"
            f"scancel: error: Kill job error on job id 5: {reason}\n"
        )
        with (
            patch(
                "srunx.slurm.clients.local.subprocess.run",
                return_value=_completed("", returncode=returncode, stderr=stderr),
            ),
            pytest.raises(getattr(exceptions, error)),
        ):
            LocalClient().cancel("5")

    @pytest.mark.parametrize(
        ("returncode", "stderr"),
        [(-9, "scancel: Terminating job 5\n"), (0, "")],
    )
    def test_unconfirmed_cancel_is_not_success(
        self, returncode: int, stderr: str
    ) -> None:
        from srunx.common.exceptions import SchedulerUnavailableError

        with (
            patch(
                "srunx.slurm.clients.local.subprocess.run",
                return_value=_completed("", returncode=returncode, stderr=stderr),
            ),
            pytest.raises(SchedulerUnavailableError),
        ):
            LocalClient().cancel("5")

    @pytest.mark.parametrize("bad", ["0", "007", "4294967294", "5_[3-1]", "5_[1-5%2]"])
    def test_cancel_rejects_ids_scancel_cannot_take_before_running(
        self, bad: str
    ) -> None:
        with (
            patch("srunx.slurm.clients.local.subprocess.run") as run,
            pytest.raises(ValueError),
        ):
            LocalClient().cancel(bad)
        run.assert_not_called()

    def test_cancel_many_runs_one_verbose_scancel_for_every_id(self) -> None:
        from srunx.slurm.scancel import CancelOutcome

        stderr = (
            "scancel: Terminating job 1\n"
            "scancel: Terminating job 2\n"
            "scancel: Terminating job 3_[1-3]\n"
            "scancel: error: Kill job error on job id 2: Invalid job id specified\n"
        )
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            return_value=_completed("", returncode=0, stderr=stderr),
        ) as run:
            result = LocalClient().cancel_many(["1", "2", "3_[1-3]"])
        run.assert_called_once()
        assert run.call_args.args[0] == ["scancel", "-v", "1", "2", "3_[1-3]"]
        assert run.call_args.kwargs["check"] is False
        assert result.outcomes == [
            CancelOutcome("1", "cancelled"),
            CancelOutcome("2", "not_found", "Invalid job id specified"),
            CancelOutcome("3_[1-3]", "cancelled"),
        ]

    def test_cancel_many_filters_are_limited_to_the_caller(self) -> None:
        with (
            patch(
                "srunx.slurm.clients.local.subprocess.run", return_value=_completed("")
            ) as run,
            patch("srunx.slurm.clients.local.os.getuid", return_value=1234),
        ):
            result = LocalClient().cancel_many([], name="train", state="pending")
        assert run.call_args.args[0] == [
            "scancel",
            "-v",
            "--name=train",
            "--state=PENDING",
            "--user=1234",
        ]
        assert result.outcomes == []
        assert result.returncode == 0

    def test_cancel_many_keeps_one_cluster_and_drops_scancel_variables(self) -> None:
        with (
            patch.dict(
                os.environ,
                {"SLURM_CLUSTERS": "gpu", "SCANCEL_NAME": "x", "SRUNX_KEEP": "1"},
            ),
            patch(
                "srunx.slurm.clients.local.subprocess.run",
                return_value=_completed("", stderr="scancel: Terminating job 1\n"),
            ) as run,
        ):
            LocalClient().cancel_many(["1"])
        env = run.call_args.kwargs["env"]
        assert env["SLURM_CLUSTERS"] == "gpu"
        assert "SCANCEL_NAME" not in env
        assert env["SRUNX_KEEP"] == "1"

    def test_cancel_many_scancel_killed_by_signal_confirms_nothing(self) -> None:
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            return_value=_completed(
                "", returncode=-9, stderr="scancel: Terminating job 1\n"
            ),
        ):
            result = LocalClient().cancel_many(["1"])
        assert result.completed is False
        assert [o.status for o in result.outcomes] == ["unknown"]

    def test_cancel_many_errno_exit_keeps_confirmed_ids(self) -> None:
        stderr = (
            "scancel: Terminating job 1\n"
            "scancel: Terminating job 2\n"
            "scancel: error: Kill job error on job id 2: Access/permission denied\n"
        )
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            return_value=_completed("", returncode=210, stderr=stderr),
        ):
            result = LocalClient().cancel_many(["1", "2"])
        assert result.completed is True
        assert [o.status for o in result.outcomes] == ["cancelled", "refused"]

    def test_cancel_many_without_scancel_binary_leaves_ids_unknown(self) -> None:
        with patch(
            "srunx.slurm.clients.local.subprocess.run",
            side_effect=FileNotFoundError("scancel"),
        ):
            result = LocalClient().cancel_many(["1", "2"])
        assert result.returncode == 127
        assert [o.status for o in result.outcomes] == ["unknown", "unknown"]

    def test_cancel_many_rejects_malformed_id_before_running(self) -> None:
        with (
            patch("srunx.slurm.clients.local.subprocess.run") as run,
            pytest.raises(ValueError),
        ):
            LocalClient().cancel_many(["1", "1; ls"])
        run.assert_not_called()

    def test_submit_parses_parsable_output_as_string(self) -> None:
        job = Job(
            name="t",
            command=["echo"],
            environment=JobEnvironment(conda="env"),
        )
        with (
            patch("srunx.slurm.clients.local.subprocess.run") as run,
            patch("srunx.slurm.clients.local.render_job_script", return_value="/tmp/s"),
        ):
            run.return_value = _completed("123;cluster\n")
            result = LocalClient().submit(job)
        assert result.job_id == "123"


class TestArrayParentState:
    """``queue_by_ids(["123"])`` for an array aggregates its task rows (REQ-F5)."""

    @staticmethod
    def _patch(
        squeue: str = "",
        sacct: str | None = "",
        recorded: set[str] | None = None,
    ):
        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            if cmd[0] == "squeue":
                return _completed(squeue)
            if sacct is None:
                return _completed("", returncode=1)
            return _completed(sacct)

        from contextlib import ExitStack

        stack = ExitStack()
        stack.enter_context(
            patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake)
        )
        stack.enter_context(
            patch(
                "srunx.observability.storage.cli_helpers.recorded_array_ids",
                side_effect=lambda ids, *, scheduler_key: (
                    set(ids) & (recorded or set())
                ),
            )
        )
        return stack

    def test_running_child_is_non_terminal(self) -> None:
        with self._patch(
            squeue="123_1|RUNNING|2026-01-01T00:00:00|0:10|n1\n"
            "123_[2-3]|PENDING|N/A|0:00|\n"
        ):
            assert LocalClient().queue_by_ids(["123"])["123"].status == "RUNNING"

    def test_range_row_only_is_non_terminal(self) -> None:
        with self._patch(squeue="123_[1-5]|PENDING|N/A|0:00|\n"):
            assert LocalClient().queue_by_ids(["123"])["123"].status == "PENDING"

    def test_all_completed_is_completed(self) -> None:
        with self._patch(
            sacct="123_1|COMPLETED|N/A|N/A|0:10|n1\n"
            "123_1.batch|COMPLETED|N/A|N/A|0:10|n1\n"
            "123_2|COMPLETED|N/A|N/A|0:10|n1\n"
        ):
            assert LocalClient().queue_by_ids(["123"])["123"].status == "COMPLETED"

    def test_mixed_failure_is_failed(self) -> None:
        with self._patch(
            sacct="123_1|COMPLETED|N/A|N/A|0:10|n1\n123_2|FAILED|N/A|N/A|0:10|n1\n"
        ):
            assert LocalClient().queue_by_ids(["123"])["123"].status == "FAILED"

    def test_accounting_unavailable_is_unknown_not_terminal(self) -> None:
        with self._patch(sacct=None, recorded={"123"}):
            assert LocalClient().queue_by_ids(["123"])["123"].status == "UNKNOWN"

    def test_not_found_is_not_terminal_for_array_parent(self) -> None:
        with self._patch(recorded={"123"}):
            assert LocalClient().queue_by_ids(["123"])["123"].status == "UNKNOWN"

    def test_non_array_id_not_found_is_still_omitted(self) -> None:
        with self._patch():
            assert LocalClient().queue_by_ids(["123"]) == {}

    def test_non_array_id_keeps_exact_result(self) -> None:
        with self._patch(squeue="123|RUNNING|2026-01-01T00:00:00|0:10|n1\n"):
            assert LocalClient().queue_by_ids(["123"])["123"].status == "RUNNING"

    def test_cut_range_row_makes_parent_unknown(self) -> None:
        """#284: a 64-byte-cut range row must not leave the parent COMPLETED."""
        with self._patch(
            squeue=f"{SQUEUE_CUT}|PENDING|N/A|0:00|\n",
            sacct="123_1|COMPLETED|N/A|N/A|0:10|n1\n"
            f"{SACCT_CUT}|PENDING|N/A|N/A|0:00|\n",
        ):
            assert LocalClient().queue_by_ids(["123"])["123"].status == "UNKNOWN"

    def test_cut_range_row_in_accounting_only_makes_parent_unknown(self) -> None:
        with self._patch(
            sacct="123_1|COMPLETED|N/A|N/A|0:10|n1\n"
            f"{SACCT_CUT}|PENDING|N/A|N/A|0:00|\n",
        ):
            assert LocalClient().queue_by_ids(["123"])["123"].status == "UNKNOWN"

    def test_squeue_and_sacct_print_full_array_expressions(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("SLURM_BITSTR_LEN", raising=False)
        envs: dict[str, object] = {}

        def fake(cmd: list[str], **kw: object) -> MagicMock:
            envs[cmd[0]] = kw.get("env")
            return _completed("")

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            LocalClient().queue_by_ids(["123"])

        assert set(envs) == {"squeue", "sacct", "scontrol"}
        for env in envs.values():
            assert isinstance(env, dict)
            assert env["SLURM_BITSTR_LEN"] == "0"
            assert env["PATH"] == os.environ["PATH"]
        assert "SLURM_BITSTR_LEN" not in os.environ

    def test_inherited_squeue_and_sacct_variables_are_dropped(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``SQUEUE_STATES=PENDING`` would hide a running task and make its
        array look pending; ``SACCT_FEDERATION`` adds other clusters' rows."""
        monkeypatch.setenv("SQUEUE_STATES", "PENDING")
        monkeypatch.setenv("SACCT_FEDERATION", "1")
        monkeypatch.setenv("SLURM_CONF", "/etc/slurm/slurm.conf")
        envs: dict[str, object] = {}

        def fake(cmd: list[str], **kw: object) -> MagicMock:
            envs[cmd[0]] = kw.get("env")
            return _completed("")

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            LocalClient().queue_by_ids(["123"])

        assert set(envs) == {"squeue", "sacct", "scontrol"}
        for env in envs.values():
            assert isinstance(env, dict)
            assert not [k for k in env if k.startswith(("SQUEUE_", "SACCT_"))]
            assert env["SLURM_CONF"] == "/etc/slurm/slurm.conf"
        assert os.environ["SQUEUE_STATES"] == "PENDING"


# Long array rows without ``SLURM_BITSTR_LEN`` (#284): any cut row must stay
# unparseable (real squeue cuts ``%i`` at 31 bytes, sacct at 64 with ``...``).
SQUEUE_CUT = "123_[2-3,5,7,9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,41,4"
SACCT_CUT = "123_[2-3,5,7,9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,...]"


class TestAccountingBehind:
    """#297: squeue lists every unfinished job, so a job it did not list has
    ended. When sacct still calls it unfinished, accounting has not recorded
    the end yet: the id is answered ``UNKNOWN``, which the poller skips."""

    @staticmethod
    def _run(
        *,
        squeue: str = "",
        squeue_rc: int = 0,
        squeue_err: str = "",
        squeue_missing: bool = False,
        sacct: str = "",
        ids: list[str],
    ):
        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            if cmd[0] == "squeue":
                if squeue_missing:
                    raise FileNotFoundError(2, "No such file or directory", "squeue")
                return _completed(squeue, returncode=squeue_rc, stderr=squeue_err)
            return _completed(sacct)

        with (
            patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake),
            patch(
                "srunx.observability.storage.cli_helpers.recorded_array_ids",
                side_effect=lambda _ids, *, scheduler_key: set(),
            ),
        ):
            return LocalClient().queue_by_ids(ids)

    @pytest.mark.parametrize("lagging", ["PENDING", "RUNNING"])
    def test_unfinished_in_sacct_but_gone_from_squeue_is_unknown(
        self, lagging: str
    ) -> None:
        result = self._run(
            squeue="8|RUNNING|2026-01-01T00:00:00|0:10|n1\n",
            sacct=f"7|{lagging}|N/A|N/A|0:10|n1\n",
            ids=["7", "8"],
        )
        assert result["7"].status == "UNKNOWN"
        assert result["8"].status == "RUNNING"

    def test_single_id_invalid_job_id_is_a_complete_answer(self) -> None:
        result = self._run(
            squeue_rc=1,
            squeue_err="slurm_load_jobs error: Invalid job id specified",
            sacct="7|RUNNING|N/A|N/A|0:10|n1\n",
            ids=["7"],
        )
        assert result["7"].status == "UNKNOWN"

    def test_finished_in_sacct_stands(self) -> None:
        result = self._run(sacct="7|COMPLETED|N/A|N/A|0:10|n1\n", ids=["7"])
        assert result["7"].status == "COMPLETED"

    @pytest.mark.parametrize(
        ("squeue_rc", "squeue_err", "squeue_missing"),
        [
            (1, "slurm_load_jobs error: Unable to contact slurm controller", False),
            # Several ids: squeue omits unknown ids and exits 0, so this error
            # does not say which jobs left the queue.
            (1, "slurm_load_jobs error: Invalid job id specified", False),
            (0, "", True),
        ],
    )
    def test_without_a_squeue_answer_sacct_stands(
        self, squeue_rc: int, squeue_err: str, squeue_missing: bool
    ) -> None:
        result = self._run(
            squeue_rc=squeue_rc,
            squeue_err=squeue_err,
            squeue_missing=squeue_missing,
            sacct="7|RUNNING|N/A|N/A|0:10|n1\n8|PENDING|N/A|N/A|0:00|\n",
            ids=["7", "8"],
        )
        assert result["7"].status == "RUNNING"
        assert result["8"].status == "PENDING"

    def test_array_parent_unfinished_only_in_sacct_is_unknown(self) -> None:
        result = self._run(
            sacct="123_1|COMPLETED|N/A|N/A|0:10|n1\n123_2|RUNNING|N/A|N/A|0:10|n1\n",
            ids=["123"],
        )
        assert result["123"].status == "UNKNOWN"

    def test_task_id_unfinished_only_in_sacct_is_unknown(self) -> None:
        result = self._run(
            squeue="123_[5-6]|PENDING|N/A|0:00|\n",
            sacct="123_4|RUNNING|N/A|N/A|0:10|n1\n",
            ids=["123_4"],
        )
        assert result["123_4"].status == "UNKNOWN"


class TestLocalStatusArrayParent:
    """``status("123")`` for an array uses the same aggregation as SSH."""

    @staticmethod
    def _run(squeue: str = "", sacct_jobs: str = "", *, sacct_ok: bool = True):
        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            if cmd[0] == "squeue":
                return _completed(squeue)
            assert cmd[0] == "sacct" and "--jobs" in cmd, cmd
            if not sacct_ok:
                return _completed("", returncode=1)
            return _completed(sacct_jobs)

        return fake

    def _status(self, fake, recorded: set[str] | None = None):
        with (
            patch("subprocess.run", side_effect=fake),
            patch(
                "srunx.observability.storage.cli_helpers.recorded_array_ids",
                side_effect=lambda ids, *, scheduler_key: (
                    set(ids) & (recorded or set())
                ),
            ),
        ):
            return LocalClient().status("123")

    def test_mixed_failure_array_parent_is_failed(self) -> None:
        job = self._status(
            self._run(
                sacct_jobs="123_1|COMPLETED|N/A|N/A|0:10|n1\n"
                "123_2|FAILED|N/A|N/A|0:10|n1\n",
            )
        )
        assert job.job_id == "123"
        assert job._status.value == "FAILED"

    def test_running_child_array_parent_is_running(self) -> None:
        job = self._status(
            self._run(squeue="123_1|RUNNING|2026-01-01T00:00:00|0:10|n1\n")
        )
        assert job._status.value == "RUNNING"

    def test_accounting_unavailable_recorded_array_is_unknown(self) -> None:
        job = self._status(self._run(sacct_ok=False), recorded={"123"})
        assert job._status.value == "UNKNOWN"

    def test_plain_job_keeps_its_sacct_row(self) -> None:
        job = self._status(
            self._run(sacct_jobs="123|COMPLETED|N/A|N/A|0:10|n1|0:0|train\n")
        )
        assert job.name == "train"
        assert job._status.value == "COMPLETED"


class TestLocalStatusAsksSqueueFirst:
    """#304: local ``status()`` asks ``squeue`` first, through
    ``queue_by_ids``, as the SSH client does."""

    @staticmethod
    def _status(
        *,
        squeue: str = "",
        squeue_rc: int = 0,
        squeue_err: str = "",
        squeue_missing: bool = False,
        sacct: str = "",
        sacct_rc: int = 0,
        scontrol: str = "",
        job_id: str = "7",
    ):
        calls: list[str] = []

        def fake(cmd: list[str], **_kw: object) -> MagicMock:
            calls.append(cmd[0])
            if cmd[0] == "squeue":
                if squeue_missing:
                    raise FileNotFoundError(2, "No such file or directory", "squeue")
                return _completed(squeue, returncode=squeue_rc, stderr=squeue_err)
            if cmd[0] == "scontrol":
                return _completed(scontrol, returncode=0 if scontrol else 1)
            assert cmd[0] == "sacct", cmd
            return _completed(sacct, returncode=sacct_rc)

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            return LocalClient().status(job_id), calls

    def test_queued_job_is_answered_by_squeue(self) -> None:
        job, calls = self._status(
            squeue="7|RUNNING|2026-01-01T00:00:00|0:10|n1|None|train\n",
            sacct="7|PENDING|N/A|N/A|0:00||0:0|train\n",
        )
        assert job._status.value == "RUNNING"
        assert job.name == "train"
        assert job.nodelist == "n1"
        assert calls == ["squeue"]

    @pytest.mark.parametrize("lagging", ["PENDING", "RUNNING"])
    def test_lagging_accounting_is_unknown(self, lagging: str) -> None:
        """The job left the queue; sacct has not recorded its end yet."""
        job, _calls = self._status(sacct=f"7|{lagging}|N/A|N/A|0:10|n1|0:0|train\n")
        assert job._status.value == "UNKNOWN"

    def test_cancelled_by_a_user_is_cancelled(self) -> None:
        job, _calls = self._status(sacct="7|CANCELLED by 1000|N/A|N/A|0:10|n1|0:0|x\n")
        assert job._status.value == "CANCELLED"

    def test_status_is_not_refreshed_from_sacct_later(self) -> None:
        job, _calls = self._status(squeue="7|RUNNING|N/A|0:10|n1|None|train\n")
        with patch("srunx.domain.jobs.BaseJob.refresh") as refresh:
            assert job.status.value == "RUNNING"
        refresh.assert_not_called()

    def test_unknown_job_is_not_found(self) -> None:
        from srunx.common.exceptions import JobNotFoundError

        with pytest.raises(JobNotFoundError):
            self._status(
                squeue_rc=1, squeue_err="slurm_load_jobs error: Invalid job id"
            )

    def test_scontrol_answers_while_accounting_is_down(self) -> None:
        """Review of #299: the controller keeps a finished job's record for
        ``MinJobAge``, as the SSH client already asks."""
        job, calls = self._status(
            squeue_rc=1,
            squeue_err="slurm_load_jobs error: Invalid job id",
            sacct_rc=1,
            scontrol="JobId=7 JobName=train JobState=COMPLETED ExitCode=0:0\n",
        )
        assert job._status.value == "COMPLETED"
        assert calls == ["squeue", "sacct", "scontrol"]

    def test_unreachable_scheduler_is_unavailable_not_not_found(self) -> None:
        from srunx.common.exceptions import SchedulerUnavailableError

        with pytest.raises(SchedulerUnavailableError):
            self._status(squeue_missing=True, sacct_rc=1)


class _LocalCluster:
    """``subprocess.run`` fake for the local monitor: every ``squeue`` call
    starts the next poll of *polls* (the last one repeats); ``sacct`` answers
    with that poll's rows."""

    def __init__(self, *polls: dict[str, Any]) -> None:
        self.polls = list(polls)
        self.index = -1
        self.calls: list[list[str]] = []

    @property
    def squeue_calls(self) -> list[list[str]]:
        return [c for c in self.calls if c[0] == "squeue"]

    def __call__(self, cmd: list[str], **_kw: object) -> MagicMock:
        self.calls.append(list(cmd))
        if cmd[0] == "squeue":
            self.index = min(self.index + 1, len(self.polls) - 1)
            poll = self.polls[self.index]
            if poll.get("squeue_missing"):
                raise FileNotFoundError(2, "No such file or directory", "squeue")
            if poll.get("squeue_denied"):
                raise PermissionError(13, "Permission denied", "/usr/bin/squeue")
            return _completed(
                poll.get("squeue", ""),
                returncode=poll.get("squeue_rc", 0),
                stderr=poll.get("squeue_err", ""),
            )
        poll = self.polls[self.index]
        if cmd[0] == "scontrol":
            record = poll.get("scontrol")
            return _completed(record or "", returncode=0 if record else 1)
        assert cmd[0] == "sacct", cmd
        if poll.get("sacct_denied"):
            raise PermissionError(13, "Permission denied", "/usr/bin/sacct")
        return _completed(
            poll.get("sacct", ""),
            returncode=poll.get("sacct_rc", 0),
            stderr=poll.get("sacct_err", ""),
        )


def _queued(state: str, job_id: str = "7") -> dict[str, str]:
    return {"squeue": f"{job_id}|{state}|N/A|0:10|n1|None|train\n"}


def _ended(state: str, job_id: str = "7") -> dict[str, str]:
    return {"sacct": f"{job_id}|{state}|N/A|N/A|0:10|n1|0:0|train\n"}


class TestLocalMonitor:
    """#294 / #299: the local workflow monitor asks ``squeue`` first and ends
    for every SLURM end state, never for a job the controller still lists."""

    @staticmethod
    def _monitor(cluster: _LocalCluster, job_id: str = "7"):
        from srunx.domain import BaseJob

        sink = MagicMock()
        job = BaseJob(name="train", job_id=job_id)
        client = LocalClient(sink=sink)
        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=cluster):
            try:
                result = client.monitor(job, poll_interval=0)
            except Exception as exc:  # noqa: BLE001 — asserted by the caller
                return job, sink, exc
        assert result is job
        return job, sink, None

    def test_completed_job_returns(self) -> None:
        cluster = _LocalCluster(_queued("RUNNING"), _ended("COMPLETED"))
        job, sink, error = self._monitor(cluster)
        assert error is None
        assert job.status.value == "COMPLETED"
        sink.on_terminal.assert_called_once_with(job)

    @pytest.mark.parametrize(
        "state", ["NODE_FAIL", "OUT_OF_MEMORY", "PREEMPTED", "BOOT_FAIL", "DEADLINE"]
    )
    def test_failure_states_end_it_as_failed(self, state: str) -> None:
        """#294: these used to keep the old status, polling forever."""
        cluster = _LocalCluster(_queued("RUNNING"), _ended(state))
        job, sink, error = self._monitor(cluster)
        assert isinstance(error, RuntimeError)
        assert job.status.value == "FAILED"
        sink.on_terminal.assert_called_once_with(job)

    def test_cancelled_by_a_user_ends_it_as_cancelled(self) -> None:
        cluster = _LocalCluster(_queued("RUNNING"), _ended("CANCELLED by 1000"))
        job, _sink, error = self._monitor(cluster)
        assert isinstance(error, RuntimeError)
        assert job.status.value == "CANCELLED"

    def test_requeued_job_keeps_polling(self) -> None:
        """Slurm requeued the job after NODE_FAIL: sacct still shows the
        failed run while the controller lists the job again."""
        cluster = _LocalCluster(
            {**_queued("PENDING"), **_ended("NODE_FAIL")},
            {**_queued("RUNNING"), **_ended("NODE_FAIL")},
            _ended("COMPLETED"),
        )
        job, _sink, error = self._monitor(cluster)
        assert error is None
        assert job.status.value == "COMPLETED"
        assert len(cluster.squeue_calls) == 3

    def test_without_squeue_an_accounting_end_is_not_an_end(self) -> None:
        cluster = _LocalCluster(
            {"squeue_missing": True, **_ended("FAILED")},
            {
                "squeue_rc": 1,
                "squeue_err": "slurm_load_jobs error: Socket timed out",
                **_ended("PREEMPTED"),
            },
            _ended("COMPLETED"),
        )
        job, _sink, error = self._monitor(cluster)
        assert error is None
        assert job.status.value == "COMPLETED"

    def test_array_with_a_failed_first_task_keeps_polling(self) -> None:
        cluster = _LocalCluster(
            {
                "squeue": "123_1|RUNNING|N/A|0:10|n1|None|arr\n",
                "sacct": "123_0|FAILED|N/A|N/A|0:10|n1|1:0|arr\n",
            },
            {
                "sacct": "123_0|FAILED|N/A|N/A|0:10|n1|1:0|arr\n"
                "123_1|COMPLETED|N/A|N/A|0:10|n1|0:0|arr\n"
            },
        )
        job, _sink, error = self._monitor(cluster, job_id="123")
        assert isinstance(error, RuntimeError)
        assert job.status.value == "FAILED"
        assert len(cluster.squeue_calls) == 2

    def test_squeue_is_asked_for_this_cluster_only(self) -> None:
        cluster = _LocalCluster(_ended("COMPLETED"))
        self._monitor(cluster)
        assert cluster.squeue_calls[0][:2] == ["squeue", "--local"]

    @pytest.mark.parametrize(
        "rejection",
        [
            "squeue: unrecognized option '--local'",
            "squeue: unrecognized option: local",
        ],
    )
    def test_squeue_without_local_is_asked_again_without_it(
        self, rejection: str
    ) -> None:
        def answer(cmd: list[str], **_kw: object) -> MagicMock:
            if cmd[0] == "squeue" and "--local" in cmd:
                return _completed("", returncode=1, stderr=rejection)
            if cmd[0] == "squeue":
                return _completed("")
            return _completed("7|COMPLETED|N/A|N/A|0:10|n1|0:0|train\n")

        seen: list[list[str]] = []

        def fake(cmd: list[str], **kw: object) -> MagicMock:
            seen.append(list(cmd))
            return answer(cmd, **kw)

        client = LocalClient()
        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake):
            first = client.query_states(["7"], own_cluster=True)
            second = client.query_states(["7"], own_cluster=True)

        assert first.squeue_answered and second.squeue_answered
        squeues = [c for c in seen if c[0] == "squeue"]
        assert ["--local" in c for c in squeues] == [True, False, False]

    @pytest.mark.parametrize("clusters", ["a,b", "all"])
    def test_several_slurm_clusters_end_it_as_outcome_unknown(
        self, monkeypatch: pytest.MonkeyPatch, clusters: str
    ) -> None:
        from srunx.common.exceptions import JobOutcomeUnknownError

        monkeypatch.setenv("SLURM_CLUSTERS", clusters)
        cluster = _LocalCluster(_queued("RUNNING"))
        job, sink, error = self._monitor(cluster)
        assert isinstance(error, JobOutcomeUnknownError)
        assert error.job_id == "7"
        assert error.cluster is None
        assert "SLURM_CLUSTERS" in str(error)
        assert cluster.squeue_calls == []
        sink.on_terminal.assert_not_called()

    def test_one_slurm_cluster_is_fine(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("SLURM_CLUSTERS", "gpu")
        _job, _sink, error = self._monitor(_LocalCluster(_ended("COMPLETED")))
        assert error is None

    def test_accounting_outage_does_not_end_it_as_not_found(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Review of #299: with slurmdbd down a finished job has no state
        anywhere but scontrol's; that is no "not found" (recorded UNKNOWN, a
        failure never retried)."""
        monkeypatch.setattr("srunx.slurm.monitor.NOT_FOUND_AFTER", 0.0)
        down = {
            "sacct_rc": 1,
            "sacct_err": "sacct: error: slurmdbd: Connection refused",
        }
        cluster = _LocalCluster(_queued("RUNNING"), down, down, _ended("FAILED"))
        job, _sink, error = self._monitor(cluster)
        assert isinstance(error, RuntimeError)
        assert job.status.value == "FAILED"
        assert len(cluster.squeue_calls) == 4

    def test_sacct_that_cannot_start_is_an_accounting_failure(self) -> None:
        """Codex re-review of #299: a PermissionError starting sacct used to
        escape, so scontrol was never asked and the monitor stopped."""
        cluster = _LocalCluster(
            _queued("RUNNING"),
            {
                "sacct_denied": True,
                "scontrol": "JobId=7 JobName=train JobState=FAILED ExitCode=1:0\n",
            },
        )
        job, _sink, error = self._monitor(cluster)
        assert isinstance(error, RuntimeError)
        assert job.status.value == "FAILED"

    def test_sacct_that_cannot_start_is_reported(self) -> None:
        cluster = _LocalCluster({"sacct_denied": True})
        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=cluster):
            answer = LocalClient().query_states(["7"])
        assert answer.squeue_answered
        assert answer.accounting_error is not None
        assert "Permission denied" in answer.accounting_error
        assert [c[0] for c in cluster.calls] == ["squeue", "sacct", "scontrol"]

    def test_disabled_accounting_ends_a_lost_job_as_not_found(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Re-review of #299: ``Slurm accounting storage is disabled`` never
        changes, so the wait for a job no command knows runs as usual."""
        monkeypatch.setattr("srunx.slurm.monitor.NOT_FOUND_AFTER", 0.0)
        disabled = {
            "sacct_rc": 1,
            "sacct_err": "Slurm accounting storage is disabled",
        }
        cluster = _LocalCluster(_queued("RUNNING"), disabled)
        job, _sink, error = self._monitor(cluster)
        assert error is None
        assert job.status.value == "UNKNOWN"

    ENDED_ARRAY = (
        "JobId=124 ArrayJobId=123 ArrayTaskId=1 JobName=a\n   JobState=COMPLETED "
        "Reason=None\n\nJobId=123 ArrayJobId=123 ArrayTaskId=0 JobName=a\n"
        "   JobState=FAILED Reason=None\n\n"
    )

    @pytest.mark.parametrize(
        "sacct_err",
        [
            "Slurm accounting storage is disabled",
            "sacct: error: Problem talking to the database: Connection refused",
        ],
    )
    def test_status_of_an_ended_array_known_to_scontrol_is_unknown(
        self, monkeypatch: pytest.MonkeyPatch, sacct_err: str
    ) -> None:
        """Final review of #299: scontrol still knows the array, so status()
        is UNKNOWN, not JobNotFoundError (MCP: not_found)."""
        monkeypatch.setattr(
            "srunx.observability.storage.cli_helpers.recorded_array_ids",
            lambda ids, *, scheduler_key: set(),
        )
        cluster = _LocalCluster(
            {"sacct_rc": 1, "sacct_err": sacct_err, "scontrol": self.ENDED_ARRAY}
        )
        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=cluster):
            client = LocalClient(sink=MagicMock())
            assert client.queue_by_ids(["123"])["123"].status == "UNKNOWN"
            assert client.status("123").status.value == "UNKNOWN"
            assert client.query_states(["123"]).unseen == {"123"}

    def test_ended_array_without_accounting_ends_as_not_found(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr("srunx.slurm.monitor.NOT_FOUND_AFTER", 0.0)
        cluster = _LocalCluster(
            _queued("RUNNING", "123"),
            {
                "sacct_rc": 1,
                "sacct_err": "Slurm accounting storage is disabled",
                "scontrol": self.ENDED_ARRAY,
            },
        )
        job, _sink, error = self._monitor(cluster, "123")
        assert error is None
        assert job.status.value == "UNKNOWN"

    def test_scontrol_answers_while_accounting_is_down(self) -> None:
        cluster = _LocalCluster(
            _queued("RUNNING"),
            {
                "sacct_rc": 1,
                "sacct_err": "sacct: error: slurmdbd: Connection refused",
                "scontrol": "JobId=7 JobName=train JobState=FAILED ExitCode=1:0\n",
            },
        )
        job, _sink, error = self._monitor(cluster)
        assert isinstance(error, RuntimeError)
        assert job.status.value == "FAILED"

    def test_recorded_array_nobody_knows_ends_as_not_found(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Codex review of #299: the resolver answers it UNKNOWN every poll;
        the monitor must still count it missing."""
        monkeypatch.setattr("srunx.slurm.monitor.NOT_FOUND_AFTER", 0.0)
        monkeypatch.setattr(
            "srunx.observability.storage.cli_helpers.recorded_array_ids",
            lambda ids, *, scheduler_key: {"123"} & set(ids),
        )
        cluster = _LocalCluster({})
        job, sink, error = self._monitor(cluster, job_id="123")
        assert error is None
        assert job.status.value == "UNKNOWN"
        sink.on_terminal.assert_called_once_with(job)

    @pytest.mark.parametrize(
        "poll",
        [
            {"squeue_denied": True},
            {"squeue_rc": 126, "squeue_err": "/usr/bin/squeue: Permission denied"},
        ],
        ids=["not-executable", "site-wrapper"],
    )
    def test_denied_squeue_ends_it_as_outcome_unknown(
        self, poll: dict[str, Any]
    ) -> None:
        """Review of #299: squeue denied to the user never answers; the
        monitor stops at once instead of polling forever, and the job is
        not retried."""
        from srunx.common.exceptions import (
            JobOutcomeUnknownError,
            SchedulerCommandDeniedError,
        )

        cluster = _LocalCluster(_queued("RUNNING"), {**poll, **_ended("FAILED")})
        job, sink, error = self._monitor(cluster)
        assert isinstance(error, JobOutcomeUnknownError)
        assert error.job_id == "7"
        assert "'squeue' is denied" in str(error)
        assert isinstance(error.__cause__, SchedulerCommandDeniedError)
        sink.on_terminal.assert_not_called()

    def test_hetjob_runs_until_its_components_end(self) -> None:
        """Review of #299: squeue lists a running heterogeneous job only as
        its components; before, the monitor called it NOT_FOUND after 5
        minutes and the workflow failed while it ran."""
        cluster = _LocalCluster(
            {
                "squeue": "7+0|RUNNING|N/A|0:10|n1|None|het\n7+1|RUNNING|N/A|0:10|n2|None|het\n"
            },
            {
                "sacct": "7+0|COMPLETED|N/A|N/A|0:10|n1|0:0|het\n"
                "7+1|COMPLETED|N/A|N/A|0:10|n2|0:0|het\n"
            },
        )
        job, sink, error = self._monitor(cluster)
        assert error is None
        assert job.status.value == "COMPLETED"
        assert len(cluster.squeue_calls) == 2

    def test_monitor_by_id_asks_squeue_first(self) -> None:
        cluster = _LocalCluster(_queued("RUNNING"), _ended("COMPLETED"))
        client = LocalClient()
        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=cluster):
            job = client.monitor("7", poll_interval=0)
        assert job.status.value == "COMPLETED"
        assert cluster.calls[0][0] == "squeue"


class TestRunControlInExecutor:
    """``LocalClient.run(..., control=...)`` submits under the control."""

    @staticmethod
    def _control():
        from srunx.runtime.workflow.control import RunControl

        return RunControl(kind="workflow", run_id=999_999, db_poll_seconds=3600)

    @staticmethod
    def _job() -> Job:
        return Job(name="j", command=["echo", "hi"], log_dir="", work_dir="")

    def test_submitted_id_recorded_under_the_control(self, client) -> None:
        import threading

        from srunx.domain import JobStatus

        control = self._control()
        held: list[bool] = []

        def fake_run(cmd, *_a, **_k):
            if cmd[0] == "squeue":
                return _completed("")
            if cmd[0] == "sacct":
                return _completed("321|COMPLETED|N/A|N/A|0:10|n1|0:0|j\n")
            result: list[bool] = []
            t = threading.Thread(
                target=lambda: result.append(
                    control._submission_lock.acquire(blocking=False)  # noqa: SLF001
                )
            )
            t.start()
            t.join()
            if result[0]:
                control._submission_lock.release()  # noqa: SLF001
            held.append(not result[0])
            return _fake_run_result("321")

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake_run):
            job = client.run(self._job(), control=control)

        assert job.job_id == "321"
        assert job.status == JobStatus.COMPLETED
        assert held == [True]
        assert control.submitted_ids == ("321",)

    def test_cancelled_before_submit_submits_nothing(self, client) -> None:
        from srunx.runtime.workflow.control import WorkflowCancelled

        control = self._control()
        control.request_cancel()
        with patch("srunx.slurm.clients.local.subprocess.run") as run:
            with pytest.raises(WorkflowCancelled):
                client.run(self._job(), control=control)
        run.assert_not_called()

    def test_monitor_stops_within_one_poll_of_a_cancel(self, client) -> None:
        import threading

        from srunx.runtime.workflow.control import WorkflowCancelled

        control = self._control()
        polled = threading.Event()

        def fake_run(cmd, *_a, **_k):
            if cmd[0] == "squeue":
                polled.set()
                return _completed("7|RUNNING|N/A|0:10|n1|None|j\n")
            return _fake_run_result("7")

        outcome: list[BaseException | None] = []

        def worker() -> None:
            try:
                client.run(self._job(), control=control, poll_interval=60)
                outcome.append(None)
            except BaseException as exc:  # noqa: BLE001
                outcome.append(exc)

        with patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake_run):
            t = threading.Thread(target=worker, daemon=True)
            t.start()
            assert polled.wait(5)
            control.request_cancel()
            t.join(5)
        assert not t.is_alive()
        assert len(outcome) == 1 and isinstance(outcome[0], WorkflowCancelled)


# --- job logs (#272) ------------------------------------------------------


class _LocalSlurm:
    """Stands in for ``run_local_argv``: SLURM answers are canned, the rest runs."""

    def __init__(self, slurm=None) -> None:
        self.slurm = slurm or (lambda argv: None)
        self.calls: list[list[str]] = []
        self.unset: dict[str, tuple[str, ...]] = {}

    def __call__(self, argv, *, unset_env_prefixes=()):
        import subprocess

        self.calls.append(list(argv))
        self.unset[argv[0]] = tuple(unset_env_prefixes)
        if argv[0] in {"scontrol", "squeue", "sacct"}:
            return self.slurm(argv) or ("", "", 1)
        p = subprocess.Popen(
            list(argv), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
        )
        out, err = p.communicate()
        return out, err, p.returncode


def _searches(calls: list[list[str]]) -> list[list[str]]:
    """The file searches (srunx's ``find`` script) among *calls*."""
    from srunx.slurm.logs import _FIND_SCRIPT

    return [c for c in calls if c[:3] == ["sh", "-c", _FIND_SCRIPT]]


@pytest.fixture
def local_slurm(monkeypatch):
    """Install a :class:`_LocalSlurm` as the local client's argv runner."""
    monkeypatch.delenv("SLURM_LOG_DIR", raising=False)

    def install(slurm=None) -> _LocalSlurm:
        fake = _LocalSlurm(slurm)
        monkeypatch.setattr("srunx.slurm.clients.local.run_local_argv", fake)
        return fake

    return install


def _scontrol_answer(stdout: str, stderr: str | None = None, workdir: str = "/w"):
    text = (
        f"JobId=55 JobName=train\n   UserId=alice(1000)\n   WorkDir={workdir}\n"
        f"   StdErr={stderr or stdout}\n   StdOut={stdout}\n"
    )
    return lambda argv: (text, "", 0) if argv[0] == "scontrol" else None


class TestLocalJobLogs:
    def test_output_elsewhere_found_through_scontrol(
        self, client, local_slurm, tmp_path, monkeypatch
    ):
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        out, err = elsewhere / "o.out", elsewhere / "o.err"
        out.write_text("hello\n")
        err.write_text("warn\n")
        local_slurm(_scontrol_answer(str(out), str(err)))
        monkeypatch.chdir(tmp_path)
        chunk = client.tail_log_incremental("55")
        assert (chunk.stdout, chunk.stderr) == ("hello\n", "warn\n")
        assert (chunk.stdout_offset, chunk.stderr_offset) == (6, 5)
        with out.open("a") as f:
            f.write("more\n")
        chunk = client.tail_log_incremental("55", 6, 5)
        assert (chunk.stdout, chunk.stderr, chunk.stdout_offset) == ("more\n", "", 11)

    def test_array_task_log(self, client, local_slurm, tmp_path):
        (tmp_path / "slurm-123_4.out").write_text("task four\n")

        def slurm(argv):
            if argv[0] == "scontrol" and argv[-1] == "123_4":
                return (
                    "JobId=124 ArrayJobId=123 ArrayTaskId=4 JobName=arr\n"
                    f"   WorkDir={tmp_path}\n   StdOut={tmp_path}/slurm-%A_%a.out\n",
                    "",
                    0,
                )
            return None

        local_slurm(slurm)
        chunk = client.tail_log_incremental("123_4", last_n=10)
        assert chunk.stdout == "task four\n"

    def test_finished_job_from_another_directory(
        self, client, local_slurm, tmp_path, monkeypatch
    ):
        proj = tmp_path / "proj"
        (proj / "logs").mkdir(parents=True)
        (proj / "logs" / "train_77.out").write_text("done\n")

        def slurm(argv):
            if argv[0] == "sacct" and "StdOut" in argv[-1]:
                return f"77|77|logs/%x_%j.out||{proj}|train|alice\n", "", 0
            return None

        local_slurm(slurm)
        monkeypatch.chdir(tmp_path)
        assert client.tail_log_incremental("77").stdout == "done\n"

    def test_workdir_search(self, client, local_slurm, tmp_path):
        (tmp_path / "out").mkdir()
        (tmp_path / "out" / "run_88.log").write_text("from workdir\n")

        def slurm(argv):
            if argv[0] == "sacct" and "StdOut" not in argv[-1]:
                return f"88|88|{tmp_path}|run|alice\n", "", 0
            return None

        local_slurm(slurm)
        assert client.tail_log_incremental("88").stdout == "from workdir\n"

    def test_cwd_and_slurm_log_dir_fallback(
        self, client, local_slurm, tmp_path, monkeypatch
    ):
        logs, cwd = tmp_path / "logs", tmp_path / "cwd"
        logs.mkdir()
        cwd.mkdir()
        (cwd / "slurm-55.out").write_text("in cwd\n")
        monkeypatch.setenv("SLURM_LOG_DIR", str(logs))
        monkeypatch.chdir(cwd)
        fake = local_slurm()
        assert client.tail_log_incremental("55").stdout == "in cwd\n"
        assert [c[5] for c in _searches(fake.calls)] == [str(logs), str(cwd)]

    def test_job_name_reaches_the_pattern_search(
        self, client, local_slurm, tmp_path, monkeypatch
    ):
        (tmp_path / "train_55.log").write_text("named\n")
        monkeypatch.chdir(tmp_path)
        fake = local_slurm()
        assert client.tail_log_incremental("55", job_name="train").stdout == "named\n"
        (find,) = _searches(fake.calls)
        assert "train_55.log" in find

    def test_no_log_raises_not_found(self, client, local_slurm, tmp_path, monkeypatch):
        from srunx.slurm.logs import LogNotFoundError

        monkeypatch.chdir(tmp_path)
        local_slurm()
        with pytest.raises(LogNotFoundError) as info:
            client.tail_log_incremental("55")
        assert info.value.tried[-1] == f"pattern: no match in {os.getcwd()}"

    def test_known_but_missing_file_is_unreadable(self, client, local_slurm, tmp_path):
        from srunx.slurm.logs import LogUnreadableError

        local_slurm(_scontrol_answer(str(tmp_path / "pending.out")))
        with pytest.raises(LogUnreadableError):
            client.tail_log_incremental("55")

    def test_symlink_refused(self, client, local_slurm, tmp_path):
        from srunx.slurm.logs import LogUnreadableError

        secret = tmp_path / "secret"
        secret.write_text("secret")
        link = tmp_path / "job_55.log"
        link.symlink_to(secret)
        local_slurm(_scontrol_answer(str(link)))
        with pytest.raises(LogUnreadableError, match="symlink"):
            client.tail_log_incremental("55")

    def test_detailed_output_for_the_workflow_runner(
        self, client, local_slurm, tmp_path
    ):
        out = tmp_path / "o.out"
        out.write_text("all\n")
        local_slurm(_scontrol_answer(str(out)))
        info = client.get_job_output_detailed("55", "train")
        assert info["found_files"] == [str(out)]
        assert info["primary_log"] == str(out)
        assert (info["output"], info["error"]) == ("all\n", "")

    def test_detailed_output_when_nothing_is_found(
        self, client, local_slurm, tmp_path, monkeypatch
    ):
        monkeypatch.chdir(tmp_path)
        local_slurm()
        info = client.get_job_output_detailed("55")
        assert info["found_files"] == [] and info["primary_log"] is None
        assert info["searched_dirs"][-1] == f"pattern: no match in {os.getcwd()}"

    def test_scheduler_lookups_drop_inherited_query_variables(
        self, client, local_slurm, tmp_path, monkeypatch
    ):
        """``SQUEUE_*`` / ``SACCT_*`` in the environment could hide the job's
        record from srunx's own lookup (#296)."""
        from srunx.common.slurm_env import QUERY_ENV_PREFIXES

        monkeypatch.chdir(tmp_path)
        fake = local_slurm()
        client.get_job_output_detailed("55")
        assert fake.unset["scontrol"] == QUERY_ENV_PREFIXES
        assert fake.unset["squeue"] == QUERY_ENV_PREFIXES
        assert fake.unset["sacct"] == QUERY_ENV_PREFIXES

    def test_squeue_partition_in_the_environment_cannot_hide_the_log(
        self, client, tmp_path, monkeypatch
    ):
        """Real ``run_local_argv``: squeue / sacct / scontrol shims on PATH."""
        out = tmp_path / "train-7.out"
        out.write_text("hi\n")
        bin_ = tmp_path / "bin"
        bin_.mkdir()
        shims = {
            "scontrol": "exit 1\n",
            "sacct": "exit 0\n",
            # Like squeue -p: a partition filter hides job 7 (partition gpu).
            "squeue": (
                'case ",${SQUEUE_PARTITION:-gpu}," in *,gpu,*) ;; *) exit 0 ;; esac\n'
                f"printf '7|srunx|7|srunx|N/A|srunx|R|srunx|alice|srunx|train"
                f"|srunx|{tmp_path}|srunx|{out}|srunx|{out}|srunx|\\n'\n"
            ),
        }
        for name, body in shims.items():
            (bin_ / name).write_text("#!/bin/sh\n" + body)
            (bin_ / name).chmod(0o755)
        monkeypatch.setenv("PATH", f"{bin_}{os.pathsep}{os.environ['PATH']}")
        monkeypatch.setenv("SQUEUE_PARTITION", "cpu")
        monkeypatch.delenv("SLURM_LOG_DIR", raising=False)
        monkeypatch.chdir(tmp_path)

        info = client.get_job_output_detailed("7", skip_content=True)

        assert info["primary_log"] == str(out)


class TestRunLocalArgv:
    def test_runs_without_a_shell(self, tmp_path):
        from srunx.slurm.clients.local import run_local_argv

        f = tmp_path / "a b; $(touch pwned).txt"
        f.write_text("hi")
        assert run_local_argv(["cat", str(f)])[::2] == ("hi", 0)
        assert not (tmp_path / "pwned").exists()

    def test_missing_binary_is_exit_127(self):
        from srunx.slurm.clients.local import run_local_argv

        _, err, rc = run_local_argv(["definitely-not-a-binary-xyz"])
        assert rc == 127 and err

    def test_unset_env_prefixes_drop_the_variables_from_the_child_only(
        self, monkeypatch
    ):
        from srunx.slurm.clients.local import run_local_argv

        monkeypatch.setenv("SQUEUE_PARTITION", "cpu")
        monkeypatch.setenv("SACCT_LOCAL", "1")
        monkeypatch.setenv("SQUEUEX", "kept")
        out, _, rc = run_local_argv(["env"], unset_env_prefixes=("SQUEUE_", "SACCT_"))
        names = {line.split("=", 1)[0] for line in out.splitlines()}
        assert rc == 0
        assert not {"SQUEUE_PARTITION", "SACCT_LOCAL"} & names
        assert "SQUEUEX" in names
        assert os.environ["SQUEUE_PARTITION"] == "cpu"
        out, _, _ = run_local_argv(["env"])
        assert "SQUEUE_PARTITION=cpu" in out.splitlines()


_TIMED_OUT = (
    "sbatch: error: Batch job submission failed: Socket timed out on send/recv "
    "operation"
)
_RETRYING = (
    "sbatch: error: Slurm temporarily unable to accept job, sleeping and retrying."
)
_INVALID_PARTITION = (
    "sbatch: error: Batch job submission failed: Invalid partition name specified"
)
_CONNECT_FAILURE = (
    "sbatch: error: Batch job submission failed: Unable to contact slurm "
    "controller (connect failure)"
)


def _sbatch_answers(
    stdout: str = "", stderr: str = "", returncode: int = 0
) -> tuple[list[list[str]], Any]:
    """A ``subprocess.run`` stand-in whose ``sbatch`` answers as given.

    Returns the list of sbatch argvs it was called with and the fake.
    """
    calls: list[list[str]] = []

    def fake(argv: list[str], *_a: Any, **_kw: Any) -> MagicMock:
        calls.append(list(argv))
        return _completed(stdout, returncode, stderr)

    return calls, fake


def _submit_local(stdout: str, stderr: str, returncode: int, *, shell: bool = False):
    job: Any
    if shell:
        job = ShellJob(name="s", script_path="/tmp/run.sh")
        render = "srunx.slurm.clients.local.render_shell_job_script"
    else:
        job = Job(name="t", command=["echo"], log_dir="", work_dir="")
        render = "srunx.slurm.clients.local.render_job_script"
    _calls, fake = _sbatch_answers(stdout, stderr, returncode)
    with (
        patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake),
        patch(render, return_value="/tmp/s"),
    ):
        return LocalClient().submit(job)


class TestLocalSbatchAnswerRule:
    """#292: the local route judges sbatch's answer like the SSH paths.

    ``--parsable`` prints ``<id>`` or ``<id>;<cluster>``; a whole stdout line
    of that form means the job exists. Without one, exit 1-127 is a refusal
    (``CalledProcessError``, a caller may retry) unless the last ``sbatch:
    error:`` line is a communication failure after the request may have
    reached slurmctld. That, a signal, exit 128+ or exit 0 without an id may
    hide a queued job: ``SbatchIndeterminateError``.
    """

    @pytest.mark.parametrize("shell", [False, True], ids=["job", "shell-job"])
    @pytest.mark.parametrize(
        ("out", "err", "rc"),
        [
            ("123\n", "", 0),
            ("123;east\n", "", 0),
            ("123\r\n", "", 0),
            ("123\n", "", 1),
            ("123;east\n", _TIMED_OUT, 1),
            ("123\n", "", 137),
            ("123\n", "", -9),
            ("123\n123;east\n", "", 0),
        ],
        ids=[
            "ok",
            "federation",
            "crlf",
            "exit-1",
            "federation-timed-out",
            "killed-after-accept",
            "signal-after-accept",
            "same-id-twice",
        ],
    )
    def test_a_whole_job_id_line_means_the_job_exists(self, shell, out, err, rc):
        with patch("srunx.slurm.clients.local.logger") as log:
            job = _submit_local(out, err, rc, shell=shell)

        assert job.job_id == "123"
        if rc:
            warning = str(log.warning.call_args)
            assert str(rc) in warning and "123" in warning

    @pytest.mark.parametrize("shell", [False, True], ids=["job", "shell-job"])
    @pytest.mark.parametrize(
        ("out", "err", "rc"),
        [
            ("", _TIMED_OUT, 1),
            ("", f"{_RETRYING}\n{_TIMED_OUT}", 1),
            (
                "",
                "sbatch: error: Batch job submission failed: Zero Bytes were "
                "transmitted or received",
                1,
            ),
            (
                "",
                "sbatch: error: Batch job submission failed: Unable to contact "
                "slurm controller (receive failure)",
                1,
            ),
            ("", "", -9),
            ("", "Killed", 137),
            ("", "", 0),
            ("Submitted batch job 123\n", "", 0),
            ("job 123\n", "", 0),
            # a site wrapper printed another number: which line is the job?
            ("50\n123\n", "", 0),
            ("50\n123;east\n", "", 1),
            ("123\n50\n", _INVALID_PARTITION, 1),
        ],
        ids=[
            "timed-out",
            "retrying-then-timed-out",
            "zero-bytes",
            "receive-failure",
            "signal",
            "killed",
            "exit-0-empty",
            "exit-0-not-parsable",
            "exit-0-id-not-a-whole-line",
            "two-ids",
            "two-ids-exit-1",
            "two-ids-rejected",
        ],
    )
    def test_a_job_may_exist(self, shell, out, err, rc):
        from srunx.common.exceptions import SbatchIndeterminateError

        with pytest.raises(SbatchIndeterminateError, match="a job may exist"):
            _submit_local(out, err, rc, shell=shell)

    @pytest.mark.parametrize("shell", [False, True], ids=["job", "shell-job"])
    @pytest.mark.parametrize(
        ("out", "err", "rc"),
        [
            ("", _INVALID_PARTITION, 1),
            ("", f"{_TIMED_OUT}\n{_INVALID_PARTITION}", 1),
            ("", _CONNECT_FAILURE, 1),
            (
                "",
                "sbatch: error: Batch job submission failed: Communication "
                "connection failure",
                1,
            ),
            ("", "123", 1),  # stderr, not stdout
            ("job 123\n", "", 1),
            ("", "", 1),
        ],
        ids=[
            "invalid-partition",
            "timed-out-then-rejected",
            "connect-failure",
            "connection-failure",
            "id-on-stderr",
            "id-not-a-whole-line",
            "bare-exit-1",
        ],
    )
    def test_a_refusal_is_a_called_process_error(self, shell, out, err, rc):
        with pytest.raises(subprocess.CalledProcessError) as info:
            _submit_local(out, err, rc, shell=shell)

        assert info.value.returncode == rc
        assert info.value.stderr == err
        assert info.value.cmd[:2] == ["sbatch", "--parsable"]

    @pytest.mark.parametrize("env_vars", [{}, {"FOO": "bar"}], ids=["plain", "env"])
    def test_sbatch_that_cannot_start_submitted_nothing(self, env_vars):
        from srunx.common.exceptions import SbatchIndeterminateError

        job = Job(
            name="t",
            command=["echo"],
            environment=JobEnvironment(env_vars=env_vars),
            log_dir="",
            work_dir="",
        )
        missing = FileNotFoundError(2, "No such file or directory", "sbatch")
        with (
            patch("srunx.slurm.clients.local.subprocess.run", side_effect=missing),
            patch("srunx.slurm.clients.local.render_job_script", return_value="/s"),
            pytest.raises(FileNotFoundError) as info,
        ):
            LocalClient().submit(job)

        assert not isinstance(info.value, SbatchIndeterminateError)

    def test_failed_submission_is_not_recorded(self):
        from srunx.common.exceptions import SbatchIndeterminateError

        sink = MagicMock()
        job = Job(name="t", command=["echo"], log_dir="", work_dir="")
        _calls, fake = _sbatch_answers("", _TIMED_OUT, 1)
        with (
            patch("srunx.slurm.clients.local.subprocess.run", side_effect=fake),
            patch("srunx.slurm.clients.local.render_job_script", return_value="/s"),
            pytest.raises(SbatchIndeterminateError),
        ):
            LocalClient(sink=sink).submit(job)

        sink.on_submit.assert_not_called()
