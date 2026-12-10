"""Tests for srunx.slurm.monitor: when a monitored job has ended (#299).

The workflow monitors (SSH, pooled SSH, local) poll a submitted job until it
ends; the runner then records the end and may retry a failed job, which runs
it again. So only the controller (``squeue``) may say a job is gone, and
``sacct`` only names the end state of a job the controller no longer lists.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from srunx.common.exceptions import (
    AmbiguousQueryClustersError,
    JobOutcomeUnknownError,
    QueryEnvironmentError,
    SchedulerCommandDeniedError,
    SSHConnectError,
)
from srunx.domain import JobStatus
from srunx.slurm import monitor
from srunx.slurm.monitor import (
    END_STATES,
    FAILED_END_STATES,
    EndWatch,
    end_status,
    poll_until_terminal,
)
from srunx.slurm.protocols import JobSnapshot, QueueAnswer


def _answer(
    states: dict[str, str] | None = None,
    *,
    answered: bool = True,
    error: Exception | None = None,
    from_accounting: tuple[str, ...] = (),
    behind: tuple[str, ...] = (),
    unseen: tuple[str, ...] = (),
    accounting_error: str | None = None,
) -> QueueAnswer:
    return QueueAnswer(
        states={jid: JobSnapshot(status=s) for jid, s in (states or {}).items()},
        squeue_answered=answered,
        squeue_error=error,
        from_accounting=frozenset(from_accounting),
        behind=frozenset(behind),
        unseen=frozenset(unseen),
        accounting_error=accounting_error,
    )


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def log(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    logger = MagicMock()
    monkeypatch.setattr(monitor, "logger", logger)
    return logger


def _warnings(log: MagicMock) -> list[str]:
    return [c.args[0].format(*c.args[1:]) for c in log.warning.call_args_list]


class TestSqueueDidNotAnswer:
    """A ``sacct`` end state without a ``squeue`` answer is never an end: a
    requeued job's accounting record can still show the finished run."""

    @pytest.mark.parametrize(
        "state", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL", "FAILED", "COMPLETED"]
    )
    def test_accounting_end_state_is_not_an_end(self, log, state: str) -> None:
        watch = EndWatch("7")
        answer = _answer(
            {"7": state},
            answered=False,
            error=RuntimeError("squeue exit 1: Socket timed out"),
            from_accounting=("7",),
        )

        assert watch.judge(answer) not in END_STATES

    def test_warns_naming_the_job_and_why(self, log) -> None:
        EndWatch("7").judge(
            _answer(answered=False, error=RuntimeError("Unable to contact slurm"))
        )

        (warning,) = _warnings(log)
        assert "7" in warning
        assert "Unable to contact slurm" in warning
        assert "not resubmitted" in warning

    def test_warns_at_most_every_five_minutes(self, log) -> None:
        clock = _Clock()
        watch = EndWatch("7", clock=clock)
        unanswered = _answer(answered=False, error=RuntimeError("down"))

        for _ in range(4):
            watch.judge(unanswered)
            clock.now += 60
        assert len(_warnings(log)) == 1

        clock.now += 60  # 300 s after the first warning
        watch.judge(unanswered)
        assert len(_warnings(log)) == 2

    def test_each_job_gets_its_own_warning(self, log) -> None:
        unanswered = _answer(answered=False, error=RuntimeError("down"))

        EndWatch("7").judge(unanswered)
        EndWatch("8").judge(unanswered)

        assert len(_warnings(log)) == 2

    def test_read_only_query_variable_raises(self) -> None:
        """No query can run in that environment; polling again cannot help."""
        error = QueryEnvironmentError("SQUEUE_STATES")

        with pytest.raises(QueryEnvironmentError) as info:
            EndWatch("7").judge(_answer(answered=False, error=error))
        assert info.value is error

    def test_denied_squeue_raises(self) -> None:
        """Review of #299: the cluster refuses squeue to the user (exit 126,
        ``Permission denied``); no later poll can answer either."""
        error = SchedulerCommandDeniedError(
            "squeue", cluster="gpu", detail="/usr/bin/squeue: Permission denied"
        )

        with pytest.raises(SchedulerCommandDeniedError) as info:
            EndWatch("7").judge(_answer(answered=False, error=error))
        assert info.value is error

    @pytest.mark.parametrize("value", ["a,b", "all"])
    def test_several_clusters_raise(self, value: str) -> None:
        """squeue's rows cannot be told apart by cluster, and the variable
        does not change while the job runs."""
        error = AmbiguousQueryClustersError(value)

        with pytest.raises(AmbiguousQueryClustersError) as info:
            EndWatch("7").judge(_answer(answered=False, error=error))
        assert "SLURM_CLUSTERS" in str(info.value)


class TestSqueueAnswered:
    @pytest.mark.parametrize(
        "state",
        [
            "PENDING",
            "RUNNING",
            "COMPLETING",
            "CONFIGURING",
            "SUSPENDED",
            "STAGE_OUT",
            "REQUEUED",
            "REQUEUE_HOLD",
            "REQUEUE_FED",
            "SPECIAL_EXIT",
            "REVOKED",
            "RESV_DEL_HOLD",
        ],
    )
    def test_controller_state_keeps_polling(self, state: str) -> None:
        """A job squeue lists can still run, including a requeued one
        whose accounting record shows the finished run."""
        assert EndWatch("7").judge(_answer({"7": state})) not in END_STATES

    @pytest.mark.parametrize("state", sorted(END_STATES - {"NOT_FOUND"}))
    def test_end_state_ends(self, state: str) -> None:
        answer = _answer({"7": state}, from_accounting=("7",))

        assert EndWatch("7").judge(answer) == state

    def test_lagging_accounting_keeps_polling_and_warns(self, log) -> None:
        """#297: squeue no longer lists the job, sacct still calls it
        unfinished; the end is not known yet."""
        answer = _answer({"7": "UNKNOWN"}, from_accounting=("7",), behind=("7",))

        assert EndWatch("7").judge(answer) not in END_STATES
        (warning,) = _warnings(log)
        assert "accounting" in warning

    def test_unreadable_state_keeps_polling_and_warns(self, log) -> None:
        """An array row that could not be read, or an array scontrol record."""
        answer = _answer({"123": "UNKNOWN"}, from_accounting=("123",))

        assert EndWatch("123").judge(answer) not in END_STATES
        assert len(_warnings(log)) == 1

    def test_no_state_waits_five_minutes_then_not_found(self) -> None:
        clock = _Clock()
        watch = EndWatch("7", clock=clock)

        assert watch.judge(_answer()) is None
        clock.now += 299
        assert watch.judge(_answer()) is None
        clock.now += 1
        assert watch.judge(_answer()) == "NOT_FOUND"

    def test_no_state_wait_restarts_once_the_job_is_seen(self) -> None:
        clock = _Clock()
        watch = EndWatch("7", clock=clock)

        watch.judge(_answer())
        clock.now += 200
        watch.judge(_answer({"7": "RUNNING"}))
        clock.now += 200
        assert watch.judge(_answer()) is None
        clock.now += 300
        assert watch.judge(_answer()) == "NOT_FOUND"

    def test_recorded_array_no_command_knows_waits_then_not_found(self) -> None:
        """Codex review of #299: the resolver answers an id srunx recorded as
        an array ``UNKNOWN`` when no command has a row for it; the monitor
        must still count it missing, or it polls forever."""
        clock = _Clock()
        watch = EndWatch("123", clock=clock)
        answer = _answer({"123": "UNKNOWN"}, unseen=("123",))

        assert watch.judge(answer) is None
        clock.now += 299
        assert watch.judge(answer) is None
        clock.now += 1
        assert watch.judge(answer) == "NOT_FOUND"

    def test_accounting_failure_keeps_the_not_found_clock_stopped(self, log) -> None:
        """Review of #299: with ``sacct`` down a finished job has no state
        anywhere; that is not "no command knows the job"."""
        clock = _Clock()
        watch = EndWatch("7", clock=clock)
        down = _answer(accounting_error="sacct exit 1: slurmdbd unreachable")

        for _ in range(3):
            assert watch.judge(down) is None
            clock.now += 140
        (warning,) = _warnings(log)  # one per 5 minutes
        assert "7" in warning
        assert "slurmdbd unreachable" in warning

        # Accounting answers again (with no row): the wait starts now.
        assert watch.judge(_answer()) is None
        clock.now += 299
        assert watch.judge(_answer()) is None
        clock.now += 1
        assert watch.judge(_answer()) == "NOT_FOUND"

    def test_accounting_failure_stops_the_clock_of_a_recorded_array(self) -> None:
        clock = _Clock()
        watch = EndWatch("123", clock=clock)
        answer = _answer(
            {"123": "UNKNOWN"}, unseen=("123",), accounting_error="sacct exit 1"
        )

        watch.judge(answer)
        clock.now += 1000
        assert watch.judge(answer) is None

    def test_accounting_failure_pauses_the_wait_for_an_hour_at_most(self, log) -> None:
        """Re-review of #299: where sacct keeps failing, a job scontrol has
        also forgotten used to be monitored forever."""
        clock = _Clock()
        watch = EndWatch("7", clock=clock)
        down = _answer(accounting_error="sacct exit 1: slurmdbd: Connection refused")

        assert watch.judge(down) is None
        clock.now += 3599
        assert watch.judge(down) is None
        clock.now += 1
        assert watch.judge(down) == "NOT_FOUND"
        assert any("60 minutes" in w for w in _warnings(log))

    def test_the_hour_counts_from_the_first_missing_poll(self) -> None:
        """Accounting answering now and then does not restart the bound."""
        clock = _Clock()
        watch = EndWatch("7", clock=clock)
        down = _answer(accounting_error="sacct exit 1: slurmdbd: Connection refused")

        for _ in range(12):
            assert watch.judge(down) is None
            clock.now += 150
            assert watch.judge(_answer()) is None
            clock.now += 150
        assert watch.judge(down) == "NOT_FOUND"

    @pytest.mark.parametrize(
        "error",
        [
            "sacct exit 1: Slurm accounting storage is disabled",
            "Remote command failed (1): Slurm accounting storage is disabled",
        ],
    )
    def test_disabled_accounting_does_not_pause_the_wait(self, error: str) -> None:
        """Re-review of #299: ``Slurm accounting storage is disabled`` (sacct,
        AccountingStorageType unset) never changes, so waiting for sacct
        cannot help."""
        clock = _Clock()
        watch = EndWatch("7", clock=clock)
        answer = _answer(accounting_error=error)

        assert watch.judge(answer) is None
        clock.now += 300
        assert watch.judge(answer) == "NOT_FOUND"

    def test_unanswered_poll_does_not_end_the_wait(self, log) -> None:
        clock = _Clock()
        watch = EndWatch("7", clock=clock)

        watch.judge(_answer())
        clock.now += 400
        assert watch.judge(_answer(answered=False, error=RuntimeError("x"))) is None
        assert watch.judge(_answer()) == "NOT_FOUND"


class TestEndStatus:
    @pytest.mark.parametrize("state", sorted(FAILED_END_STATES))
    def test_failure_states_are_recorded_failed(self, state: str) -> None:
        assert end_status(state, job_id="7") == JobStatus.FAILED

    @pytest.mark.parametrize(
        ("state", "status"),
        [
            ("COMPLETED", JobStatus.COMPLETED),
            ("FAILED", JobStatus.FAILED),
            ("CANCELLED", JobStatus.CANCELLED),
            ("TIMEOUT", JobStatus.TIMEOUT),
        ],
    )
    def test_own_statuses(self, state: str, status: JobStatus) -> None:
        assert end_status(state, job_id="7") == status

    def test_not_found_is_unknown_with_a_warning(self, log) -> None:
        assert end_status("NOT_FOUND", job_id="7") == JobStatus.UNKNOWN
        assert len(_warnings(log)) == 1

    def test_failure_states(self) -> None:
        assert FAILED_END_STATES == {
            "NODE_FAIL",
            "OUT_OF_MEMORY",
            "PREEMPTED",
            "BOOT_FAIL",
            "DEADLINE",
        }


def _states(*answers: str | BaseException | None):
    """A ``get_status`` that returns (or raises) *answers* in order."""
    pending = list(answers)

    def status(_job_id: str) -> str | None:
        answer = pending.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer

    return status


class TestPollUntilTerminal:
    def test_returns_the_end_state(self) -> None:
        status = _states("PENDING", "RUNNING", "COMPLETED")

        assert poll_until_terminal("7", status, poll_interval=0) == "COMPLETED"

    @pytest.mark.parametrize("state", sorted(FAILED_END_STATES))
    def test_failure_states_stop_the_monitor(self, state: str) -> None:
        status = _states("RUNNING", state)

        assert poll_until_terminal("7", status, poll_interval=0, timeout=None) == state

    @pytest.mark.parametrize("state", ["SPECIAL_EXIT", "REVOKED", "REQUEUED", None])
    def test_states_a_job_can_leave_keep_polling(self, state: str | None) -> None:
        status = _states(state, "COMPLETED")

        assert poll_until_terminal("7", status, poll_interval=0, timeout=None) == (
            "COMPLETED"
        )

    def test_transport_failure_is_a_missed_poll(self, log) -> None:
        status = _states(SSHConnectError("down"), SSHConnectError("down"), "COMPLETED")

        assert poll_until_terminal("7", status, poll_interval=0) == "COMPLETED"
        assert log.warning.call_count == 1  # rate limited
        assert "7" in str(log.warning.call_args)

    def test_other_errors_end_the_monitor_as_outcome_unknown(self) -> None:
        with pytest.raises(JobOutcomeUnknownError, match="bug") as info:
            poll_until_terminal("7", _states(ValueError("bug")), poll_interval=0)
        assert info.value.job_id == "7"
        assert isinstance(info.value.__cause__, ValueError)

    def test_read_only_variable_ends_the_monitor_naming_it(self) -> None:
        watch = EndWatch("7")
        answer = _answer(answered=False, error=QueryEnvironmentError("SQUEUE_STATES"))

        with pytest.raises(JobOutcomeUnknownError) as info:
            poll_until_terminal(
                "7", lambda _j: watch.judge(answer), poll_interval=0, cluster="gpu"
            )
        assert (info.value.job_id, info.value.cluster) == ("7", "gpu")
        assert "SQUEUE_STATES" in str(info.value)

    def test_denied_squeue_ends_the_monitor_saying_so(self) -> None:
        watch = EndWatch("7")
        error = SchedulerCommandDeniedError("squeue", cluster="gpu", detail="x")
        answer = _answer(answered=False, error=error)

        with pytest.raises(JobOutcomeUnknownError) as info:
            poll_until_terminal(
                "7", lambda _j: watch.judge(answer), poll_interval=0, cluster="gpu"
            )
        assert (info.value.job_id, info.value.cluster) == ("7", "gpu")
        assert "'squeue' is denied" in str(info.value)
        assert info.value.__cause__ is error

    def test_several_clusters_end_the_monitor_naming_the_variable(self) -> None:
        watch = EndWatch("7")
        answer = _answer(answered=False, error=AmbiguousQueryClustersError("a,b"))

        with pytest.raises(JobOutcomeUnknownError) as info:
            poll_until_terminal(
                "7", lambda _j: watch.judge(answer), poll_interval=0, cluster="gpu"
            )
        assert (info.value.job_id, info.value.cluster) == ("7", "gpu")
        assert "SLURM_CLUSTERS" in str(info.value)

    def test_terminal_sacct_state_without_squeue_never_ends_it(self, log) -> None:
        """Only the timeout ends it: the outcome stays unknown, never an end
        a retry would act on."""
        watch = EndWatch("7")
        answer = _answer(
            {"7": "PREEMPTED"},
            answered=False,
            error=RuntimeError("squeue exit 1"),
            from_accounting=("7",),
        )

        with pytest.raises(JobOutcomeUnknownError):
            poll_until_terminal(
                "7", lambda _j: watch.judge(answer), poll_interval=0, timeout=0.05
            )
