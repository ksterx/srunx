"""Tests for srunx.observability.history_refresh (``srunx history`` refresh, #257)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from srunx.common.exceptions import SchedulerUnavailableError
from srunx.domain import Job, JobEnvironment, JobResource
from srunx.observability.history_refresh import (
    cluster_for_scheduler_key,
    refresh_history_rows,
)
from srunx.observability.storage.cli_helpers import (
    list_recent_jobs,
    record_submission_from_job,
)
from srunx.observability.storage.connection import initialized_connection
from srunx.observability.storage.repositories.job_state_transitions import (
    JobStateTransitionRepository,
)
from srunx.observability.storage.repositories.jobs import JobRepository
from srunx.observability.storage.repositories.watches import WatchRepository
from srunx.slurm.protocols import JobSnapshot

T0 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=UTC)
T1 = datetime(2026, 12, 1, 10, 1, 30, tzinfo=UTC)


def _record(job_id: str, *, cluster: str | None = None) -> None:
    job = Job(
        name=f"job{job_id}",
        command=["true"],
        resources=JobResource(),
        environment=JobEnvironment(),
        job_id=job_id,
    )
    if cluster is None:
        record_submission_from_job(job)
    else:
        record_submission_from_job(
            job,
            transport_type="ssh",
            profile_name=cluster,
            scheduler_key=f"ssh:{cluster}",
        )


def _set_status(job_id: str, status: str, scheduler_key: str = "local") -> None:
    with initialized_connection() as conn:
        JobRepository(conn).update_status(job_id, status, scheduler_key=scheduler_key)


class _FakeQuery:
    """Records every call; answers from a per-scheduler-key table."""

    def __init__(
        self,
        answers: dict[str, dict[str, JobSnapshot] | Exception],
    ) -> None:
        self.answers = answers
        self.calls: list[tuple[str, list[str]]] = []

    def __call__(
        self, scheduler_key: str, job_ids: list[str]
    ) -> dict[str, JobSnapshot]:
        self.calls.append((scheduler_key, list(job_ids)))
        answer = self.answers[scheduler_key]
        if isinstance(answer, Exception):
            raise answer
        return answer


def _by_id(rows: list[dict]) -> dict[str, dict]:
    return {r["job_id"]: r for r in rows}


class TestRefreshHistoryRows:
    def test_one_query_per_cluster_for_non_terminal_rows_only(self) -> None:
        _record("1")
        _record("2")
        _record("3")
        _set_status("3", "COMPLETED")
        _record("7", cluster="dgx")
        query = _FakeQuery(
            {
                "local": {
                    "1": JobSnapshot(status="RUNNING"),
                    "2": JobSnapshot(status="PENDING"),
                },
                "ssh:dgx": {"7": JobSnapshot(status="PENDING")},
            }
        )

        refresh_history_rows(list_recent_jobs(), query)

        calls = {key: sorted(ids) for key, ids in query.calls}
        assert len(query.calls) == 2
        assert calls == {"local": ["1", "2"], "ssh:dgx": ["7"]}

    def test_refreshed_values_are_shown_and_stored(self) -> None:
        _record("1")
        query = _FakeQuery(
            {
                "local": {
                    "1": JobSnapshot(
                        status="COMPLETED",
                        started_at=T0,
                        completed_at=T1,
                        duration_secs=90,
                    )
                }
            }
        )

        result = refresh_history_rows(list_recent_jobs(), query)

        row = _by_id(result.rows)["1"]
        assert row["status"] == "COMPLETED"
        assert row["state_source"] == "sacct"
        assert row["duration_seconds"] == 90
        assert result.warnings == []

        # A later plain DB read (next run / Web UI) sees the new values.
        stored = _by_id(list_recent_jobs())["1"]
        assert stored["status"] == "COMPLETED"
        assert stored["duration_seconds"] == 90
        assert stored["completed_at"].startswith("2026-12-01T10:01:30")
        with initialized_connection() as conn:
            job = JobRepository(conn).get("1", scheduler_key="local")
            latest = JobStateTransitionRepository(conn).latest_for_job(
                "1", scheduler_key="local"
            )
        assert job is not None and job.started_at is not None
        assert latest is not None
        assert (latest.from_status, latest.to_status) == ("PENDING", "COMPLETED")
        assert latest.source == "cli_monitor"

    def test_terminal_rows_keep_the_recorded_values(self) -> None:
        _record("3")
        _set_status("3", "FAILED")
        query = _FakeQuery({})

        result = refresh_history_rows(list_recent_jobs(), query)

        assert query.calls == []
        row = _by_id(result.rows)["3"]
        assert row["status"] == "FAILED"
        assert row["state_source"] == "history"

    def test_unreachable_cluster_shows_unknown_and_warns_once(self) -> None:
        _record("1")
        _record("2")
        _record("7", cluster="dgx")
        query = _FakeQuery(
            {
                "local": SchedulerUnavailableError(
                    "SLURM accounting (sacct) is unavailable",
                    detail="slurmdbd down",
                ),
                "ssh:dgx": {"7": JobSnapshot(status="RUNNING")},
            }
        )

        result = refresh_history_rows(list_recent_jobs(), query)

        rows = _by_id(result.rows)
        for jid in ("1", "2"):
            assert rows[jid]["status"] == "UNKNOWN"
            assert rows[jid]["state_source"] == "unavailable"
        assert rows["7"]["status"] == "RUNNING"
        assert len(result.warnings) == 1
        assert "local" in result.warnings[0]
        assert "slurmdbd down" in result.warnings[0]
        # UNKNOWN is display only: the DB keeps the recorded status.
        assert _by_id(list_recent_jobs())["1"]["status"] == "PENDING"

    def test_any_exception_is_contained_to_its_cluster(self) -> None:
        _record("7", cluster="gone")
        query = _FakeQuery({"ssh:gone": RuntimeError("Unknown cluster 'gone'")})

        result = refresh_history_rows(list_recent_jobs(), query)

        assert _by_id(result.rows)["7"]["status"] == "UNKNOWN"
        assert "gone" in result.warnings[0]
        assert "Unknown cluster" in result.warnings[0]

    def test_job_sacct_does_not_report_is_unknown_and_not_written(self) -> None:
        _record("1")
        _record("2")
        query = _FakeQuery({"local": {"1": JobSnapshot(status="RUNNING")}})

        result = refresh_history_rows(list_recent_jobs(), query)

        row = _by_id(result.rows)["2"]
        assert row["status"] == "UNKNOWN"
        assert row["state_source"] == "not_found"
        assert len(result.warnings) == 1
        assert "2" in result.warnings[0]
        assert _by_id(list_recent_jobs())["2"]["status"] == "PENDING"

    def test_unknown_snapshot_is_never_written(self) -> None:
        _record("50")
        query = _FakeQuery({"local": {"50": JobSnapshot(status="UNKNOWN")}})

        result = refresh_history_rows(list_recent_jobs(), query)

        assert _by_id(result.rows)["50"]["status"] == "UNKNOWN"
        assert _by_id(list_recent_jobs())["50"]["status"] == "PENDING"

    def test_watched_job_leaves_the_transition_to_the_poller(self) -> None:
        """A transition row would stop the poller from notifying the watch."""
        _record("1")
        with initialized_connection() as conn:
            WatchRepository(conn).create(kind="job", target_ref="job:local:1")
        query = _FakeQuery({"local": {"1": JobSnapshot(status="COMPLETED")}})

        refresh_history_rows(list_recent_jobs(), query)

        with initialized_connection() as conn:
            latest = JobStateTransitionRepository(conn).latest_for_job(
                "1", scheduler_key="local"
            )
        assert latest is not None and latest.to_status == "PENDING"
        assert _by_id(list_recent_jobs())["1"]["status"] == "COMPLETED"

    def test_persist_false_writes_nothing(self) -> None:
        _record("1")
        query = _FakeQuery({"local": {"1": JobSnapshot(status="COMPLETED")}})

        result = refresh_history_rows(list_recent_jobs(), query, persist=False)

        assert _by_id(result.rows)["1"]["status"] == "COMPLETED"
        assert _by_id(list_recent_jobs())["1"]["status"] == "PENDING"


class TestClusterForSchedulerKey:
    def test_ssh_key_names_the_cluster(self) -> None:
        assert cluster_for_scheduler_key("ssh:dgx") == "dgx"

    def test_local_key_is_the_configured_local_cluster(self) -> None:
        # conftest configures a single ``local`` cluster.
        assert cluster_for_scheduler_key("local") == "local"

    def test_local_key_without_local_cluster_raises(self, monkeypatch) -> None:
        import os

        import srunx.common.config as cfg

        path = os.path.join(os.environ["XDG_CONFIG_HOME"], "srunx", "config.toml")
        with open(path, "w") as fh:
            fh.write('[clusters.dgx]\ntransport = "ssh"\nhost = "dgx"\n')
        cfg.clear_settings_cache()
        with pytest.raises(LookupError, match="transport = 'local'"):
            cluster_for_scheduler_key("local")


class TestQueryStatesBySchedulerKey:
    def test_local_cluster_runs_one_sacct(self, monkeypatch) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        calls: list[list[str]] = []

        def fake_runner_for(rt):
            assert rt.scheduler_key == "local"

            def run(argv):
                calls.append(list(argv))
                return "1|COMPLETED|1765000000|1765000090|00:01:30\n", "", 0

            return run

        monkeypatch.setattr("srunx.transport.slurm_runner_for", fake_runner_for)
        result = query_states_by_scheduler_key("local", ["1", "2"])

        assert len(calls) == 1
        assert result["1"].status == "COMPLETED"
        assert "2" not in result

    def test_unknown_cluster_raises(self) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        with pytest.raises(Exception, match="gone"):
            query_states_by_scheduler_key("ssh:gone", ["1"])
