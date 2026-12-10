"""Tests for srunx.slurm.waits (bounded, non-blocking wait for a job)."""

from __future__ import annotations

import anyio
import pytest

from srunx.slurm.protocols import JobSnapshot
from srunx.slurm.waits import MAX_WAIT_SECONDS, wait_for_terminal


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _run(query, *, timeout=60.0, interval=10.0, fake=None, job_id="7"):
    fake = fake or FakeClock()

    async def main():
        return await wait_for_terminal(
            query,
            job_id,
            timeout=timeout,
            interval=interval,
            sleep=fake.sleep,
            clock=fake.clock,
        )

    return anyio.run(main), fake


def _seq(*statuses):
    it = iter(statuses)
    last = {"v": None}

    def query():
        try:
            last["v"] = next(it)
        except StopIteration:
            pass
        v = last["v"]
        return None if v is None else JobSnapshot(status=v)

    return query


class TestWaitForTerminal:
    def test_returns_at_terminal_state(self):
        outcome, fake = _run(_seq("PENDING", "RUNNING", "COMPLETED"))
        assert (outcome.status, outcome.terminal, outcome.timed_out) == (
            "COMPLETED",
            True,
            False,
        )
        assert outcome.elapsed_seconds == 20.0
        assert fake.sleeps == [10.0, 10.0]

    def test_timeout_returns_last_observed_state(self):
        outcome, _ = _run(_seq("RUNNING"), timeout=25, interval=10)
        assert outcome.timed_out is True
        assert outcome.terminal is False
        assert outcome.status == "RUNNING"
        assert outcome.elapsed_seconds == 25.0

    def test_last_sleep_is_clipped_to_remaining_time(self):
        _, fake = _run(_seq("RUNNING"), timeout=25, interval=10)
        assert fake.sleeps == [10.0, 10.0, 5.0]

    @pytest.mark.parametrize("end_state", ["BOOT_FAIL", "DEADLINE"])
    def test_returns_at_every_end_state(self, end_state):
        """MCP ``wait_for_job`` used to wait out its timeout on these (#298)."""
        outcome, _fake = _run(_seq("RUNNING", end_state))
        assert (outcome.status, outcome.terminal) == (end_state, True)

    @pytest.mark.parametrize("held", ["SPECIAL_EXIT", "REQUEUED", "REVOKED"])
    def test_a_job_that_may_run_again_is_not_terminal(self, held):
        outcome, _fake = _run(_seq(held), timeout=20.0)
        assert (outcome.status, outcome.terminal, outcome.timed_out) == (
            held,
            False,
            True,
        )

    def test_unknown_is_not_terminal(self):
        outcome, _ = _run(_seq("UNKNOWN"), timeout=20, interval=10)
        assert outcome.timed_out is True
        assert outcome.status == "UNKNOWN"

    def test_missing_job_is_not_terminal(self):
        outcome, _ = _run(lambda: None, timeout=10, interval=5)
        assert outcome.timed_out is True
        assert outcome.status is None

    def test_zero_timeout_polls_once(self):
        outcome, fake = _run(_seq("RUNNING"), timeout=0)
        assert outcome.timed_out is True
        assert fake.sleeps == []

    def test_zero_timeout_still_reports_terminal(self):
        outcome, _ = _run(_seq("FAILED"), timeout=0)
        assert outcome.terminal is True
        assert outcome.timed_out is False

    def test_first_poll_error_propagates(self):
        def boom():
            raise RuntimeError("no transport")

        with pytest.raises(RuntimeError, match="no transport"):
            _run(boom)

    def test_later_poll_error_is_tolerated(self):
        calls = {"n": 0}

        def query():
            calls["n"] += 1
            if calls["n"] == 2:
                raise RuntimeError("ssh hiccup")
            return JobSnapshot(status="COMPLETED" if calls["n"] == 3 else "RUNNING")

        outcome, _ = _run(query)
        assert outcome.status == "COMPLETED"

    def test_later_denied_command_ends_the_wait(self):
        """A denied command is not a hiccup: retrying cannot succeed (#256)."""
        from srunx.common.exceptions import SchedulerCommandDeniedError

        calls = {"n": 0}

        def query():
            calls["n"] += 1
            if calls["n"] == 2:
                raise SchedulerCommandDeniedError("sinfo", cluster="c")
            return JobSnapshot(status="RUNNING")

        with pytest.raises(SchedulerCommandDeniedError):
            _run(query)
        assert calls["n"] == 2

    def test_timeout_above_cap_rejected(self):
        with pytest.raises(ValueError, match="timeout"):
            _run(_seq("RUNNING"), timeout=MAX_WAIT_SECONDS + 1)

    def test_negative_timeout_and_bad_interval_rejected(self):
        with pytest.raises(ValueError):
            _run(_seq("RUNNING"), timeout=-1)
        with pytest.raises(ValueError):
            _run(_seq("RUNNING"), interval=0)

    def test_no_signal_handler_installed(self, monkeypatch):
        import signal

        def forbidden(*a, **k):
            raise AssertionError("signal handler installed")

        fake = FakeClock()

        async def main():
            # Patched inside the loop: anyio.run installs its own SIGINT hook.
            with monkeypatch.context() as m:
                m.setattr(signal, "signal", forbidden)
                return await wait_for_terminal(
                    _seq("RUNNING", "COMPLETED"),
                    "7",
                    timeout=60,
                    interval=1,
                    sleep=fake.sleep,
                    clock=fake.clock,
                )

        assert anyio.run(main).terminal
