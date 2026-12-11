"""Phase 3 A-1: scontrol fallback for SLURM status on pyxis clusters.

Exercises the ``scontrol show job`` parser behind the last fallback of the
SSH client's ``query_states`` (squeue, then sacct, then scontrol), used
when slurmdbd is unreachable and jobs drop off squeue.
"""

from __future__ import annotations

from srunx.ssh.core.utils import parse_scontrol_job_state

# ── Pure parser ──────────────────────────────────────────────────────


class TestParseScontrolStatus:
    def test_parses_running(self) -> None:
        out = "JobId=123 JobName=foo JobState=RUNNING Reason=None ExitCode=0:0"
        assert parse_scontrol_job_state(out) == "RUNNING"

    def test_parses_pending(self) -> None:
        out = "JobId=1 JobState=PENDING Reason=Resources ExitCode=0:0"
        assert parse_scontrol_job_state(out) == "PENDING"

    def test_completed_with_clean_exit_is_completed(self) -> None:
        out = "JobId=1 JobState=COMPLETED Reason=None ExitCode=0:0"
        assert parse_scontrol_job_state(out) == "COMPLETED"

    def test_completed_with_nonzero_exit_downgrades_to_failed(self) -> None:
        out = "JobId=1 JobState=COMPLETED Reason=None ExitCode=1:0"
        assert parse_scontrol_job_state(out) == "FAILED"

    def test_completed_with_signal_downgrades_to_failed(self) -> None:
        out = "JobId=1 JobState=COMPLETED Reason=None ExitCode=0:9"
        assert parse_scontrol_job_state(out) == "FAILED"

    def test_failed_state_passes_through(self) -> None:
        out = "JobId=1 JobState=FAILED Reason=NonZeroExit ExitCode=1:0"
        assert parse_scontrol_job_state(out) == "FAILED"

    def test_cancelled_state_passes_through(self) -> None:
        out = "JobId=1 JobState=CANCELLED Reason=None ExitCode=0:15"
        assert parse_scontrol_job_state(out) == "CANCELLED"

    def test_empty_input_returns_none(self) -> None:
        assert parse_scontrol_job_state("") is None

    def test_whitespace_only_returns_none(self) -> None:
        assert parse_scontrol_job_state("   \n  \t  \n") is None

    def test_missing_jobstate_returns_none(self) -> None:
        out = "JobId=1 JobName=foo Reason=None"
        assert parse_scontrol_job_state(out) is None

    def test_multiline_output(self) -> None:
        out = (
            "JobId=42 JobName=train\n"
            "   UserId=u(1000) GroupId=g(1000)\n"
            "   Priority=1 JobState=COMPLETED Reason=None ExitCode=0:0\n"
            "   RunTime=00:05:12 TimeLimit=01:00:00\n"
        )
        assert parse_scontrol_job_state(out) == "COMPLETED"
