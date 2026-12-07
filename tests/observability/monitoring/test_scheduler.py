"""Tests for ScheduledReporter._get_historical_counts (L9).

Coverage split:

- ``TestHistoricalCountsDbFirst`` — new P2-6 path: state DB via
  ``JobRepository.count_by_status_in_range``; user-less calls prefer
  this over the sacct shell-out.
- ``TestHistoricalCountsSacctFallback`` — legacy sacct parsing, still
  active when ``user`` is given or the DB call fails. Each test here
  stubs ``_db_historical_counts`` to ``None`` so the fallback runs.
- ``TestParseTimeframeToDelta`` — the new timeframe parser the DB
  path relies on.
"""

from datetime import timedelta
from unittest.mock import MagicMock, patch

import pytest

from srunx.observability.monitoring.scheduler import ScheduledReporter
from srunx.observability.monitoring.types import ReportConfig


def _make_reporter(timeframe: str = "24h") -> ScheduledReporter:
    config = ReportConfig(schedule="1h", timeframe=timeframe)
    return ScheduledReporter(
        client=MagicMock(),
        callback=MagicMock(),
        config=config,
    )


class TestHistoricalCountsDbFirst:
    """Preferred DB path introduced in P2-6 #C."""

    def test_db_path_returns_counts_when_rows_exist(self, tmp_srunx_db, monkeypatch):
        from datetime import UTC, datetime, timedelta

        from srunx.observability.storage.repositories.jobs import JobRepository

        conn, _db_path = tmp_srunx_db
        repo = JobRepository(conn)

        # Seed with completed_at one minute ago so the reporter's
        # half-open ``[from_at, now)`` range picks them up regardless
        # of how fast the test runs.
        ts = (
            (datetime.now(UTC) - timedelta(minutes=1))
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )
        for i, status in enumerate(["COMPLETED", "COMPLETED", "FAILED"], start=1000):
            repo.record_submission(
                job_id=i,
                name=f"job_{i}",
                status=status,
                submission_source="cli",
                submitted_at=ts,
            )
            repo.update_status(i, status, completed_at=ts, scheduler_key="local")
        # One CANCELLED row, also finished in-window.
        repo.record_submission(
            job_id=2000,
            name="cancelled_job",
            status="CANCELLED",
            submission_source="cli",
            submitted_at=ts,
        )
        repo.update_status(2000, "CANCELLED", completed_at=ts, scheduler_key="local")

        reporter = _make_reporter()
        assert reporter._get_historical_counts() == (2, 1, 1)

    def test_db_path_excludes_rows_outside_timeframe(self, tmp_srunx_db, monkeypatch):
        from datetime import UTC, datetime, timedelta

        from srunx.observability.storage.repositories.jobs import JobRepository

        conn, _db_path = tmp_srunx_db
        repo = JobRepository(conn)

        # Row that *completed* 30 hours ago — outside the 24h window.
        stale = (
            (datetime.now(UTC) - timedelta(hours=30))
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )
        repo.record_submission(
            job_id=3000,
            name="stale",
            status="COMPLETED",
            submission_source="cli",
            submitted_at=stale,
        )
        repo.update_status(3000, "COMPLETED", completed_at=stale, scheduler_key="local")

        reporter = _make_reporter(timeframe="24h")
        assert reporter._get_historical_counts() == (0, 0, 0)

    def test_db_path_counts_jobs_completed_in_window_regardless_of_submit(
        self, tmp_srunx_db
    ):
        """Regression guard: jobs submitted *before* the window but
        completed *inside* it must still count.

        This is the difference between ``submitted_at`` and
        ``completed_at`` semantics — the scheduler now uses
        ``completed_at`` to match ``sacct --starttime`` intent.
        """
        from datetime import UTC, datetime, timedelta

        from srunx.observability.storage.repositories.jobs import JobRepository

        conn, _db_path = tmp_srunx_db
        repo = JobRepository(conn)

        stale_submit = (
            (datetime.now(UTC) - timedelta(hours=30))
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )
        # completed_at one minute ago — definitively inside the 24h
        # window, but also < now so the half-open range ``[from_at, to_at)``
        # picks it up (the scheduler recomputes ``to_at = now_iso()``
        # at query time; using exactly ``now`` here would race the
        # upper-bound comparison).
        recent_complete = (
            (datetime.now(UTC) - timedelta(minutes=1))
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )
        repo.record_submission(
            job_id=4000,
            name="long_running",
            status="COMPLETED",
            submission_source="cli",
            submitted_at=stale_submit,  # outside the 24h window
        )
        repo.update_status(
            4000,
            "COMPLETED",
            completed_at=recent_complete,
            scheduler_key="local",
        )

        reporter = _make_reporter(timeframe="24h")
        assert reporter._get_historical_counts() == (1, 0, 0)

    def test_db_path_skipped_when_user_given(self, tmp_srunx_db):
        """``user`` forces sacct — the state DB has no user column."""
        reporter = _make_reporter()

        # _db_historical_counts should NOT be consulted for user-scoped
        # calls. Make it explode if it is.
        reporter._db_historical_counts = MagicMock(  # type: ignore[method-assign]
            side_effect=AssertionError("DB path must not run for user-scoped call")
        )

        with patch(
            "subprocess.run",
            return_value=MagicMock(returncode=0, stdout="COMPLETED\n"),
        ):
            reporter._get_historical_counts(user="alice")


class TestHistoricalCountsSacctFallback:
    """Legacy sacct path — still active when ``user`` is set or DB fails."""

    def _stub_db_path_to_miss(self, reporter: ScheduledReporter) -> None:
        reporter._db_historical_counts = MagicMock(return_value=None)  # type: ignore[method-assign]

    @patch("subprocess.run")
    def test_parses_completed_failed_cancelled(self, mock_run):
        mock_run.return_value = MagicMock(
            returncode=0,
            stdout="COMPLETED\nCOMPLETED\nFAILED\nCANCELLED by 1000\nCOMPLETED\n",
        )
        reporter = _make_reporter()
        self._stub_db_path_to_miss(reporter)
        c, f, ca = reporter._get_historical_counts()
        assert c == 3
        assert f == 1
        assert ca == 1

    @patch("subprocess.run")
    def test_handles_empty_output(self, mock_run):
        mock_run.return_value = MagicMock(returncode=0, stdout="")
        reporter = _make_reporter()
        self._stub_db_path_to_miss(reporter)
        assert reporter._get_historical_counts() == (0, 0, 0)

    @patch("subprocess.run")
    def test_handles_sacct_failure(self, mock_run):
        mock_run.return_value = MagicMock(returncode=1, stdout="")
        reporter = _make_reporter()
        self._stub_db_path_to_miss(reporter)
        assert reporter._get_historical_counts() == (0, 0, 0)

    @patch("subprocess.run", side_effect=FileNotFoundError)
    def test_handles_sacct_not_found(self, _mock_run):
        reporter = _make_reporter()
        self._stub_db_path_to_miss(reporter)
        assert reporter._get_historical_counts() == (0, 0, 0)

    @patch("subprocess.run")
    def test_passes_user_filter(self, mock_run):
        mock_run.return_value = MagicMock(returncode=0, stdout="COMPLETED\n")
        reporter = _make_reporter()
        # user-scoped calls always hit sacct — no stub needed.
        reporter._get_historical_counts(user="testuser")
        cmd = mock_run.call_args[0][0]
        assert "--user" in cmd
        assert "testuser" in cmd

    @patch("subprocess.run")
    def test_uses_config_timeframe(self, mock_run):
        mock_run.return_value = MagicMock(returncode=0, stdout="")
        reporter = _make_reporter(timeframe="48h")
        self._stub_db_path_to_miss(reporter)
        reporter._get_historical_counts()
        cmd = mock_run.call_args[0][0]
        assert "now-48h" in cmd


class TestParseTimeframeToDelta:
    """Parser backing the DB path's timeframe→timedelta conversion."""

    def test_hours(self):
        assert ScheduledReporter._parse_timeframe_to_delta("24h") == timedelta(hours=24)

    def test_minutes(self):
        assert ScheduledReporter._parse_timeframe_to_delta("30m") == timedelta(
            minutes=30
        )

    def test_days(self):
        assert ScheduledReporter._parse_timeframe_to_delta("7d") == timedelta(days=7)

    def test_seconds(self):
        assert ScheduledReporter._parse_timeframe_to_delta("90s") == timedelta(
            seconds=90
        )

    @pytest.mark.parametrize("bad", ["", "24", "h24", "24x", "1.5h", "--1h"])
    def test_rejects_invalid(self, bad):
        with pytest.raises(ValueError):
            ScheduledReporter._parse_timeframe_to_delta(bad)


class TestResourcesSectionSinfoDenied:
    """#256: the resources section on a cluster that denies sinfo."""

    @staticmethod
    def _reporter(source=None) -> ScheduledReporter:
        config = ReportConfig(schedule="1h", include=["resources"])
        return ScheduledReporter(
            client=MagicMock(),
            callback=MagicMock(),
            config=config,
            resource_source=source,
        )

    @staticmethod
    def _denied_source() -> MagicMock:
        from srunx.common.exceptions import SchedulerCommandDeniedError

        source = MagicMock()
        source.get_snapshot.side_effect = SchedulerCommandDeniedError(
            "sinfo", cluster="prod"
        )
        return source

    def test_resource_source_is_used(self) -> None:
        from srunx.observability.monitoring.types import ResourceSnapshot

        source = MagicMock()
        source.get_snapshot.return_value = ResourceSnapshot(
            partition=None,
            total_gpus=8,
            gpus_in_use=2,
            gpus_available=6,
            jobs_running=1,
            nodes_total=2,
            nodes_idle=1,
            nodes_down=0,
        )
        with patch("subprocess.run", side_effect=AssertionError("no local sinfo")):
            stats = self._reporter(source)._get_resource_stats()
        assert stats.gpus_available == 6
        source.get_snapshot.assert_called_once_with(None)

    def test_scheduled_report_logs_and_continues(self) -> None:
        reporter = self._reporter(self._denied_source())
        assert reporter._generate_and_send_report() is False
        reporter.callback.on_scheduled_report.assert_not_called()  # type: ignore[attr-defined]

    def test_initial_report_raises_before_scheduling(self) -> None:
        from srunx.common.exceptions import SchedulerCommandDeniedError

        reporter = self._reporter(self._denied_source())
        reporter.scheduler = MagicMock()
        with pytest.raises(SchedulerCommandDeniedError):
            reporter.run()
        reporter.scheduler.start.assert_not_called()

    @pytest.mark.parametrize(
        "method", ["_get_job_stats", "_get_user_stats", "_get_running_jobs"]
    )
    def test_denied_queue_is_not_reported_as_zero_jobs(self, method) -> None:
        """A denied command must not turn into an empty / zero section."""
        from srunx.common.exceptions import SchedulerCommandDeniedError

        reporter = self._reporter()
        reporter.config.user = "alice"
        reporter.client.queue.side_effect = SchedulerCommandDeniedError(  # type: ignore[attr-defined]
            "squeue", cluster="prod"
        )
        with pytest.raises(SchedulerCommandDeniedError):
            getattr(reporter, method)()
