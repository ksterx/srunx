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
from srunx.slurm.state_query import JobStates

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
        answers: dict[str, dict[str, JobSnapshot] | JobStates | Exception],
    ) -> None:
        self.answers = answers
        self.calls: list[tuple[str, list[str]]] = []

    def __call__(self, scheduler_key: str, job_ids: list[str]) -> JobStates:
        self.calls.append((scheduler_key, list(job_ids)))
        answer = self.answers[scheduler_key]
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, JobStates):
            return answer
        # A plain mapping: every job answered by ``sacct``.
        return JobStates(answer)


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
        assert stored["completed_at"] == "2026-12-01T10:01:30.000Z"
        with initialized_connection() as conn:
            job = JobRepository(conn).get("1", scheduler_key="local")
            latest = JobStateTransitionRepository(conn).latest_for_job(
                "1", scheduler_key="local"
            )
        assert job is not None and job.started_at is not None
        assert latest is not None
        assert (latest.from_status, latest.to_status) == ("PENDING", "COMPLETED")
        assert latest.source == "poller"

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
        assert "could not be read" in result.warnings[0]
        assert _by_id(list_recent_jobs())["2"]["status"] == "PENDING"

    def test_unknown_snapshot_is_never_written(self) -> None:
        _record("50")
        query = _FakeQuery({"local": {"50": JobSnapshot(status="UNKNOWN")}})

        result = refresh_history_rows(list_recent_jobs(), query)

        assert _by_id(result.rows)["50"]["status"] == "UNKNOWN"
        assert _by_id(list_recent_jobs())["50"]["status"] == "PENDING"

    def test_watched_job_is_shown_refreshed_but_left_to_the_poller(self) -> None:
        """The poller owns watched rows: history displays, never writes them."""
        _record("1")
        with initialized_connection() as conn:
            WatchRepository(conn).create(kind="job", target_ref="job:local:1")
        query = _FakeQuery({"local": {"1": JobSnapshot(status="COMPLETED")}})

        result = refresh_history_rows(list_recent_jobs(), query)

        row = _by_id(result.rows)["1"]
        assert (row["status"], row["state_source"]) == ("COMPLETED", "sacct")
        with initialized_connection() as conn:
            latest = JobStateTransitionRepository(conn).latest_for_job(
                "1", scheduler_key="local"
            )
        assert latest is not None and latest.to_status == "PENDING"
        assert _by_id(list_recent_jobs())["1"]["status"] == "PENDING"

    def test_persist_false_writes_nothing(self) -> None:
        _record("1")
        query = _FakeQuery({"local": {"1": JobSnapshot(status="COMPLETED")}})

        result = refresh_history_rows(list_recent_jobs(), query, persist=False)

        assert _by_id(result.rows)["1"]["status"] == "COMPLETED"
        assert _by_id(list_recent_jobs())["1"]["status"] == "PENDING"

    def test_row_changed_during_query_shows_the_stored_value(self) -> None:
        """The poller wrote COMPLETED while the cluster answered (older) RUNNING."""
        _record("1")

        def query(scheduler_key: str, job_ids: list[str]) -> JobStates:
            with initialized_connection() as conn:
                JobRepository(conn).update_status(
                    "1",
                    "COMPLETED",
                    scheduler_key="local",
                    completed_at="2026-12-01T10:05:00.000Z",
                    duration_secs=300,
                )
            return JobStates({"1": JobSnapshot(status="RUNNING", duration_secs=120)})

        result = refresh_history_rows(list_recent_jobs(), query)

        row = _by_id(result.rows)["1"]
        assert (row["status"], row["state_source"]) == ("COMPLETED", "history")
        # The stored end and duration are shown with the stored status.
        assert row["completed_at"] == "2026-12-01T10:05:00.000Z"
        assert row["duration_seconds"] == 300
        assert _by_id(list_recent_jobs())["1"]["status"] == "COMPLETED"
        with initialized_connection() as conn:
            latest = JobStateTransitionRepository(conn).latest_for_job(
                "1", scheduler_key="local"
            )
        assert latest is not None and latest.to_status == "PENDING"

    def test_query_runs_in_the_callers_thread(self) -> None:
        """The SSH layer bounds connect and command time (#282), so there is no
        deadline thread that would keep running after the call returns."""
        import threading

        _record("1")
        seen: list[threading.Thread] = []

        def query(scheduler_key: str, job_ids: list[str]) -> JobStates:
            seen.append(threading.current_thread())
            return JobStates({"1": JobSnapshot(status="RUNNING")})

        refresh_history_rows(list_recent_jobs(), query)

        assert seen == [threading.current_thread()]

    def test_ssh_timeout_marks_the_cluster_unavailable(self) -> None:
        from srunx.common.exceptions import TransportTimeoutError

        _record("1", cluster="dgx")
        query = _FakeQuery(
            {
                "ssh:dgx": TransportTimeoutError(
                    "SSH command on dgx.example.com timed out after 60 s"
                )
            }
        )

        result = refresh_history_rows(list_recent_jobs(), query)

        row = _by_id(result.rows)["1"]
        assert (row["status"], row["state_source"]) == ("UNKNOWN", "unavailable")
        assert "timed out after 60 s" in result.warnings[0]
        assert _by_id(list_recent_jobs())["1"]["status"] == "PENDING"


class _Cluster:
    """A fake cluster behind :func:`query_states_by_scheduler_key`.

    Answers ``squeue`` and ``sacct`` argv separately, so the real query,
    parsers and resolver run; records the commands it was asked.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        squeue: str | Exception = "",
        sacct: str = "",
        squeue_rc: int = 0,
        squeue_err: str = "",
        sacct_rc: int = 0,
        sacct_err: str = "",
    ) -> None:
        self.squeue = squeue
        self.sacct = sacct
        self.squeue_rc = squeue_rc
        self.squeue_err = squeue_err
        self.sacct_rc = sacct_rc
        self.sacct_err = sacct_err
        self.commands: list[str] = []
        monkeypatch.setattr("srunx.transport.slurm_runner_for", lambda rt: self.run)

    def run(self, argv) -> tuple[str, str, int]:
        command = "squeue" if "squeue" in argv else "sacct"
        assert command in argv
        self.commands.append(command)
        if command == "sacct":
            return self.sacct, self.sacct_err, self.sacct_rc
        if isinstance(self.squeue, Exception):
            raise self.squeue
        return self.squeue, self.squeue_err, self.squeue_rc


def _store_running_from_squeue(job_id: str) -> None:
    """What the CLI job monitor records when squeue shows the job running."""
    with initialized_connection() as conn:
        JobStateTransitionRepository(conn).insert(
            job_id=job_id,
            from_status="PENDING",
            to_status="RUNNING",
            source="cli_monitor",
            scheduler_key="local",
        )
        JobRepository(conn).update_status(job_id, "RUNNING", scheduler_key="local")


def _transitions(job_id: str) -> list[tuple[str | None, str]]:
    with initialized_connection() as conn:
        history = JobStateTransitionRepository(conn).history_for_job(
            job_id, scheduler_key="local"
        )
    return [(t.from_status, t.to_status) for t in history]


EPOCH = 1765000000


class TestSqueueFirst:
    """squeue answers before sacct: accounting may lag the controller (#285)."""

    def test_lagging_sacct_cannot_move_a_running_job_back_to_pending(
        self, monkeypatch
    ) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("1")
        _store_running_from_squeue("1")
        before = _transitions("1")
        _Cluster(
            monkeypatch,
            squeue=f"1|RUNNING|{EPOCH}|5:00|n1|None|job1\n",
            sacct="1|PENDING|Unknown|Unknown|00:00:00\n",
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        row = _by_id(result.rows)["1"]
        assert (row["status"], row["state_source"]) == ("RUNNING", "squeue")
        assert result.warnings == []
        assert _by_id(list_recent_jobs())["1"]["status"] == "RUNNING"
        # No RUNNING -> PENDING -> RUNNING pair in the transition log.
        assert _transitions("1") == before

    def test_job_sacct_does_not_list_yet_is_pending_from_squeue(
        self, monkeypatch
    ) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("2")
        cluster = _Cluster(monkeypatch, squeue="2|PENDING|N/A|0:00||Priority|job2\n")

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        row = _by_id(result.rows)["2"]
        assert (row["status"], row["state_source"]) == ("PENDING", "squeue")
        assert result.warnings == []
        assert cluster.commands == ["squeue"]

    def test_running_job_stores_its_start_and_elapsed_so_far(self, monkeypatch) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("3")
        _Cluster(monkeypatch, squeue=f"3|RUNNING|{EPOCH}|1:30|n1|None|job3\n")

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        assert _by_id(result.rows)["3"]["duration_seconds"] == 90
        with initialized_connection() as conn:
            job = JobRepository(conn).get("3", scheduler_key="local")
        assert job is not None and job.started_at is not None
        assert int(job.started_at.timestamp()) == EPOCH
        assert job.duration_secs == 90
        assert _transitions("3")[-1] == ("PENDING", "RUNNING")
        assert _by_id(list_recent_jobs())["3"]["completed_at"] is None

    def test_elapsed_from_squeue_never_shrinks_a_stored_duration(
        self, monkeypatch
    ) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("4")
        with initialized_connection() as conn:
            JobRepository(conn).update_status(
                "4", "RUNNING", scheduler_key="local", duration_secs=600
            )
        _Cluster(monkeypatch, squeue=f"4|RUNNING|{EPOCH}|1:00|n1|None|job4\n")

        refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        assert _by_id(list_recent_jobs())["4"]["duration_seconds"] == 600

    def test_job_squeue_no_longer_lists_falls_back_to_sacct(self, monkeypatch) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("5")
        _store_running_from_squeue("5")
        cluster = _Cluster(
            monkeypatch,
            squeue_rc=1,
            squeue_err="slurm_load_jobs error: Invalid job id specified\n",
            sacct=f"5|COMPLETED|{EPOCH}|{EPOCH + 90}|00:01:30\n",
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        assert cluster.commands == ["squeue", "sacct"]
        row = _by_id(result.rows)["5"]
        assert (row["status"], row["state_source"]) == ("COMPLETED", "sacct")
        stored = _by_id(list_recent_jobs())["5"]
        assert stored["status"] == "COMPLETED"
        assert stored["duration_seconds"] == 90
        assert stored["completed_at"] == "2025-12-06T05:48:10.000Z"
        with initialized_connection() as conn:
            latest = JobStateTransitionRepository(conn).latest_for_job(
                "5", scheduler_key="local"
            )
        assert latest is not None
        assert (latest.from_status, latest.to_status, latest.source) == (
            "RUNNING",
            "COMPLETED",
            "poller",
        )

    def test_completing_job_is_stored_from_squeue(self, monkeypatch) -> None:
        """COMPLETING (epilog running) is in squeue's default filter."""
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("6")
        _store_running_from_squeue("6")
        _Cluster(monkeypatch, squeue=f"6|COMPLETING|{EPOCH}|1:30|n1|None|job6\n")

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        row = _by_id(result.rows)["6"]
        assert (row["status"], row["state_source"]) == ("COMPLETING", "squeue")
        assert _by_id(list_recent_jobs())["6"]["status"] == "COMPLETING"

    @pytest.mark.parametrize(
        ("stored", "lagging"),
        [("RUNNING", "PENDING"), ("COMPLETING", "RUNNING")],
    )
    def test_job_gone_from_squeue_that_sacct_calls_unfinished_is_not_stored(
        self, monkeypatch, stored: str, lagging: str
    ) -> None:
        """squeue lists every unfinished job, so sacct is behind: the job
        ended, accounting has not recorded it yet. Storing sacct's answer
        would move the job backwards."""
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("12")
        _record("13")
        with initialized_connection() as conn:
            JobRepository(conn).update_status("12", stored, scheduler_key="local")
        before = _transitions("12")
        _Cluster(
            monkeypatch,
            squeue=f"13|RUNNING|{EPOCH}|0:30|n1|None|job13\n",
            sacct=f"12|{lagging}|{EPOCH}|Unknown|00:05:00\n",
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        row = _by_id(result.rows)["12"]
        assert (row["status"], row["state_source"]) == ("UNKNOWN", "accounting_behind")
        assert _by_id(result.rows)["13"]["status"] == "RUNNING"
        assert _by_id(list_recent_jobs())["12"]["status"] == stored
        assert _transitions("12") == before
        assert len(result.warnings) == 1
        assert "12" in result.warnings[0]
        assert "not recorded their end" in result.warnings[0]

    def test_sacct_failure_keeps_squeue_answers(self, monkeypatch) -> None:
        """Only the jobs that needed sacct are unavailable (no slurmdbd)."""
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("14")
        _record("15")
        TestArrayAndTaskIds._record_array("16")
        _Cluster(
            monkeypatch,
            squeue=f"14|RUNNING|{EPOCH}|0:30|n1|None|job14\n",
            sacct_rc=1,
            sacct_err="sacct: error: Problem talking to the database",
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        rows = _by_id(result.rows)
        assert (rows["14"]["status"], rows["14"]["state_source"]) == (
            "RUNNING",
            "squeue",
        )
        for jid in ("15", "16"):
            assert (rows[jid]["status"], rows[jid]["state_source"]) == (
                "UNKNOWN",
                "unavailable",
            )
            assert _by_id(list_recent_jobs())[jid]["status"] == "PENDING"
        assert _by_id(list_recent_jobs())["14"]["status"] == "RUNNING"
        assert len(result.warnings) == 1
        assert "Problem talking to the database" in result.warnings[0]
        assert "15" in result.warnings[0] and "16" in result.warnings[0]

    def test_invalid_job_id_for_several_ids_is_unavailable(self, monkeypatch) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("17")
        _record("18")
        cluster = _Cluster(
            monkeypatch,
            squeue_rc=1,
            squeue_err="slurm_load_jobs error: Invalid job id specified\n",
            sacct="17|PENDING|Unknown|Unknown|00:00:00\n",
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        rows = _by_id(result.rows)
        for jid in ("17", "18"):
            assert rows[jid]["state_source"] == "unavailable"
        assert cluster.commands == ["squeue"]
        assert len(result.warnings) == 1

    @pytest.mark.parametrize(
        ("squeue_rc", "squeue_err"),
        [
            (1, "slurm_load_jobs error: Unable to contact slurm controller"),
            (124, ""),
        ],
    )
    def test_squeue_failure_is_unavailable_never_not_found(
        self, monkeypatch, squeue_rc: int, squeue_err: str
    ) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("7")
        _record("8")
        _store_running_from_squeue("8")
        cluster = _Cluster(
            monkeypatch,
            squeue_rc=squeue_rc,
            squeue_err=squeue_err,
            # Would answer, but is not trusted without squeue.
            sacct="7|PENDING|Unknown|Unknown|00:00:00\n",
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        rows = _by_id(result.rows)
        for jid in ("7", "8"):
            assert (rows[jid]["status"], rows[jid]["state_source"]) == (
                "UNKNOWN",
                "unavailable",
            )
        assert len(result.warnings) == 1
        assert "squeue" in result.warnings[0]
        assert "local" in result.warnings[0]
        assert cluster.commands == ["squeue"]
        assert _by_id(list_recent_jobs())["8"]["status"] == "RUNNING"

    def test_transport_error_during_squeue_is_unavailable(self, monkeypatch) -> None:
        from srunx.common.exceptions import TransportTimeoutError
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("9")
        _Cluster(
            monkeypatch,
            squeue=TransportTimeoutError("SSH command timed out after 60 s"),
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        row = _by_id(result.rows)["9"]
        assert (row["status"], row["state_source"]) == ("UNKNOWN", "unavailable")
        assert len(result.warnings) == 1
        assert "timed out after 60 s" in result.warnings[0]

    def test_job_listed_by_neither_is_not_found(self, monkeypatch) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("11")
        _Cluster(monkeypatch)

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        row = _by_id(result.rows)["11"]
        assert (row["status"], row["state_source"]) == ("UNKNOWN", "not_found")
        assert len(result.warnings) == 1
        assert "11" in result.warnings[0]
        assert _by_id(list_recent_jobs())["11"]["status"] == "PENDING"


class TestArrayAndTaskIds:
    """Array parents and task ids go through the shared resolver (#284, #285)."""

    @staticmethod
    def _record_array(job_id: str) -> None:
        job = Job(
            name="arr",
            command=["true"],
            resources=JobResource(),
            environment=JobEnvironment(),
            job_id=job_id,
        )
        record_submission_from_job(job, metadata={"array": True})

    def test_parent_with_a_running_task_is_running_from_squeue(
        self, monkeypatch
    ) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        self._record_array("50")
        cluster = _Cluster(
            monkeypatch,
            squeue=(
                f"50_1|RUNNING|{EPOCH}|5:00|n1|None|arr\n"
                "50_[2-5]|PENDING|N/A|0:00||JobArrayTaskLimit|arr\n"
            ),
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        row = _by_id(result.rows)["50"]
        assert (row["status"], row["state_source"]) == ("RUNNING", "squeue")
        assert cluster.commands == ["squeue"]

    def test_parent_whose_tasks_left_the_queue_is_folded_from_sacct(
        self, monkeypatch
    ) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        self._record_array("51")
        _Cluster(
            monkeypatch,
            sacct=(
                f"51_1|COMPLETED|{EPOCH}|{EPOCH + 10}|00:00:10\n"
                f"51_2|FAILED|{EPOCH}|{EPOCH + 20}|00:00:20\n"
            ),
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        row = _by_id(result.rows)["51"]
        assert (row["status"], row["state_source"]) == ("FAILED", "sacct")
        assert row["duration_seconds"] == 20

    def test_task_id_is_answered_by_its_own_squeue_row(self, monkeypatch) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("52_1")
        _Cluster(monkeypatch, squeue=f"52_1|RUNNING|{EPOCH}|5:00|n1|None|arr\n")

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        row = _by_id(result.rows)["52_1"]
        assert (row["status"], row["state_source"]) == ("RUNNING", "squeue")

    def test_cut_off_squeue_row_makes_the_parent_unknown(self, monkeypatch) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        self._record_array("53")
        cut = "53_[2-3,5,7,9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,41,4"
        _Cluster(
            monkeypatch,
            squeue=(
                f"53_1|RUNNING|{EPOCH}|5:00|n1|None|arr\n"
                f"{cut}|PENDING|N/A|0:00||Priority|arr\n"
            ),
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)

        row = _by_id(result.rows)["53"]
        assert (row["status"], row["state_source"]) == ("UNKNOWN", "not_found")
        assert _by_id(list_recent_jobs())["53"]["status"] == "PENDING"

    def test_recorded_array_parent_not_reported_is_not_found(self, monkeypatch) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        self._record_array("123")
        _Cluster(monkeypatch)

        answer = query_states_by_scheduler_key("local", ["123"])
        assert answer.states["123"].status == "UNKNOWN"

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)
        row = _by_id(result.rows)["123"]
        assert (row["status"], row["state_source"]) == ("UNKNOWN", "not_found")
        assert _by_id(list_recent_jobs())["123"]["status"] == "PENDING"

    def test_task_id_is_not_answered_by_a_range_row(self, monkeypatch) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        _record("123_4")
        _Cluster(
            monkeypatch,
            squeue="123_[4-9]|PENDING|N/A|0:00||Priority|arr\n",
            sacct="123_[4-9]|PENDING|Unknown|Unknown|00:00:00\n",
        )

        result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)
        row = _by_id(result.rows)["123_4"]
        assert (row["status"], row["state_source"]) == ("UNKNOWN", "not_found")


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
    def test_local_cluster_runs_squeue_then_sacct_for_the_rest(
        self, monkeypatch
    ) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        calls: list[list[str]] = []

        def fake_runner_for(rt):
            assert rt.scheduler_key == "local"

            def run(argv):
                calls.append(list(argv))
                if "squeue" in argv:
                    return f"2|RUNNING|{EPOCH}|0:30|n1|None|two\n", "", 0
                return "1|COMPLETED|1765000000|1765000090|00:01:30\n", "", 0

            return run

        monkeypatch.setattr("srunx.transport.slurm_runner_for", fake_runner_for)
        result = query_states_by_scheduler_key("local", ["1", "2", "3"])

        assert ["squeue" in c for c in calls] == [True, False]
        assert calls[1][calls[1].index("--jobs") + 1] == "1,3"
        assert result.states["1"].status == "COMPLETED"
        assert result.states["2"].status == "RUNNING"
        assert result.queued == frozenset({"2"})
        assert "3" not in result.states

    def test_unknown_cluster_raises(self) -> None:
        from srunx.observability.history_refresh import query_states_by_scheduler_key

        with pytest.raises(Exception, match="gone"):
            query_states_by_scheduler_key("ssh:gone", ["1"])
