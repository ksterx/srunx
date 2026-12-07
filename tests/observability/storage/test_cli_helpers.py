"""Tests for ``srunx.observability.storage.cli_helpers`` — the CLI-side state-DB bridge.

Focused on the ``scheduler_key`` push-down that ``srunx history``
relies on: CLI history queries must scope to the resolved transport
so cross-cluster jobs don't bleed into each other's listings.
"""

from __future__ import annotations

import pytest

from srunx.domain import Job, JobEnvironment, JobResource
from srunx.observability.storage.cli_helpers import (
    create_cli_workflow_run,
    list_recent_jobs,
    record_job_metadata,
    record_submission_from_job,
    recorded_array_ids,
)


def _record_ssh_job(
    job: Job,
    *,
    profile: str,
    workflow_run_id: int | None = None,
) -> None:
    """Record a job under the SSH transport triple.

    JobRepository validates ``(transport_type, profile_name,
    scheduler_key)`` together so callers can't drift one without the
    others — this helper bundles the trio for SSH-tagged tests.
    """
    record_submission_from_job(
        job,
        transport_type="ssh",
        profile_name=profile,
        scheduler_key=f"ssh:{profile}",
        workflow_run_id=workflow_run_id,
    )


class TestSchedulerKeyFilter:
    """SSH-parity for ``srunx history``: scheduler_key push-down.

    The CLI passes ``scheduler_key="ssh:<profile>"`` (or ``"local"``)
    into the helpers; the SQL ``WHERE`` filter must scope rows to that
    transport so cross-cluster jobs don't bleed into each other's
    history. ``scheduler_key=None`` keeps the legacy behaviour (every
    transport).
    """

    def test_list_recent_jobs_filters_by_scheduler_key(self, _isolated_db):
        record_submission_from_job(_make_job("local_job", 10, gpus=2))
        _record_ssh_job(_make_job("dgx_job", 11, gpus=4), profile="dgx")
        _record_ssh_job(_make_job("aws_job", 12, gpus=8), profile="aws")

        local_jobs = list_recent_jobs(scheduler_key="local")
        assert {j["job_name"] for j in local_jobs} == {"local_job"}

        dgx_jobs = list_recent_jobs(scheduler_key="ssh:dgx")
        assert {j["job_name"] for j in dgx_jobs} == {"dgx_job"}

        # No filter → every transport surfaces (legacy Web UI behaviour).
        all_jobs = list_recent_jobs()
        assert {j["job_name"] for j in all_jobs} == {
            "local_job",
            "dgx_job",
            "aws_job",
        }

    def test_list_recent_jobs_id_filter_respects_scheduler_key(self, _isolated_db):
        """``-j <id>`` push-down still scopes to the requested transport.

        Without the AND-clause, ``srunx history -j 100 --profile dgx``
        would happily return a local job that happens to share the
        SLURM ``job_id`` (different clusters reuse the int counter).
        """
        record_submission_from_job(_make_job("local_100", 100))
        _record_ssh_job(_make_job("dgx_100", 100), profile="dgx")

        # No scope — both rows surface (composite uniqueness on
        # (scheduler_key, job_id) means both can coexist).
        both = list_recent_jobs(job_ids=[100])
        assert {j["job_name"] for j in both} == {"local_100", "dgx_100"}

        only_ssh = list_recent_jobs(job_ids=[100], scheduler_key="ssh:dgx")
        assert {j["job_name"] for j in only_ssh} == {"dgx_100"}


class TestRecordSubmissionMetadata:
    def test_metadata_round_trips_through_job_repository(self, _isolated_db):
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.jobs import JobRepository

        meta = {"snapshot": {"repo_id": "r-abc", "sha": "a" * 40, "path": "/s"}}
        record_submission_from_job(
            _make_job("snap", 77),
            transport_type="ssh",
            profile_name="dgx",
            scheduler_key="ssh:dgx",
            metadata=meta,
        )

        with initialized_connection() as conn:
            row = JobRepository(conn).get(77, scheduler_key="ssh:dgx")
        assert row is not None
        assert row.metadata == meta

    def test_metadata_defaults_to_none(self, _isolated_db):
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.jobs import JobRepository

        record_submission_from_job(_make_job("plain", 78))
        with initialized_connection() as conn:
            row = JobRepository(conn).get(78, scheduler_key="local")
        assert row is not None
        assert row.metadata is None


@pytest.fixture
def _isolated_db(tmp_path, monkeypatch):
    """Redirect the state DB to a per-test tmp dir."""
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path))
    # Clear any cached config so the fresh XDG_CONFIG_HOME applies.
    import srunx.common.config

    srunx.common.config._config = None
    yield
    srunx.common.config._config = None


def _make_job(name: str, job_id: int | str, gpus: int = 0) -> Job:
    return Job(
        name=name,
        command=["echo", name],
        resources=JobResource(nodes=1, gpus_per_node=gpus),
        environment=JobEnvironment(),
        job_id=job_id,
    )


class TestCreateCliWorkflowRun:
    def test_returns_new_id(self, _isolated_db):
        run_id = create_cli_workflow_run(workflow_name="pipeline")
        assert isinstance(run_id, int)
        assert run_id > 0

    def test_returns_none_on_db_failure(self, _isolated_db, monkeypatch):
        """Best-effort contract — any DB error returns None, not raises."""
        import srunx.observability.storage.cli_helpers as cli_helpers

        def boom(*a, **kw):
            raise RuntimeError("disk full")

        monkeypatch.setattr(cli_helpers, "init_db", boom, raising=False)
        # The import-time binding is inside the function body, so we
        # patch the concrete symbol the function imports.
        import srunx.observability.storage.connection as connection_mod

        monkeypatch.setattr(connection_mod, "init_db", boom)
        assert create_cli_workflow_run(workflow_name="pipeline") is None


class TestTriggeredBy:
    @staticmethod
    def _triggered_by(run_id: int) -> str:
        from srunx.observability.storage.connection import initialized_connection

        with initialized_connection() as conn:
            row = conn.execute(
                "SELECT triggered_by FROM workflow_runs WHERE id = ?", (run_id,)
            ).fetchone()
        return row[0]

    def test_default_is_cli(self, _isolated_db):
        run_id = create_cli_workflow_run(workflow_name="pipeline")
        assert run_id is not None
        assert self._triggered_by(run_id) == "cli"

    def test_mcp_is_recorded(self, _isolated_db):
        run_id = create_cli_workflow_run(workflow_name="pipeline", triggered_by="mcp")
        assert run_id is not None
        assert self._triggered_by(run_id) == "mcp"


class TestStringJobIds:
    """Array task ids (``123_4``) survive recording and queries (REQ-F1)."""

    def test_list_recent_jobs_filters_by_array_task_id(self, _isolated_db):
        record_submission_from_job(_make_job("task", "123_4"))
        record_submission_from_job(_make_job("mangled", 1234))

        jobs = list_recent_jobs(job_ids=["123_4"])
        assert [j["job_id"] for j in jobs] == ["123_4"]
        assert [j["job_name"] for j in jobs] == ["task"]

    def test_record_completion_by_string_id(self, _isolated_db):
        from srunx.domain import JobStatus
        from srunx.observability.storage.cli_helpers import record_completion

        record_submission_from_job(_make_job("task", "123_4"))
        record_completion("123_4", JobStatus.COMPLETED)

        jobs = list_recent_jobs(job_ids=["123_4"])
        assert jobs[0]["status"] == "COMPLETED"


class TestRecordedArrayIds:
    def test_reads_metadata_array_flag(self, _isolated_db):
        from srunx.observability.storage.cli_helpers import recorded_array_ids

        record_submission_from_job(_make_job("arr", "123"), metadata={"array": True})
        record_submission_from_job(_make_job("plain", "124"))

        assert recorded_array_ids(["123", "124", "125"], scheduler_key="local") == {
            "123"
        }
        assert recorded_array_ids(["123"], scheduler_key="ssh:dgx") == set()


class TestRecordJobMetadata:
    def test_array_flag_is_read_back(self) -> None:
        job = Job(name="a", command=["x"], environment=JobEnvironment(conda="c"))
        job.job_id = "123"
        _record_ssh_job(job, profile="gold")
        record_job_metadata("123", {"array": True}, scheduler_key="ssh:gold")
        assert recorded_array_ids(["123"], scheduler_key="ssh:gold") == {"123"}
        assert recorded_array_ids(["123"], scheduler_key="local") == set()

    def test_failure_is_swallowed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        def boom(*_a: object, **_k: object) -> None:
            raise RuntimeError("db down")

        monkeypatch.setattr(
            "srunx.observability.storage.connection.initialized_connection", boom
        )
        record_job_metadata("1", {"array": True}, scheduler_key="local")  # no raise


class TestRecordRefreshedStates:
    """``srunx history`` refresh write-back (#257)."""

    @staticmethod
    def _latest(job_id: str):
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.job_state_transitions import (
            JobStateTransitionRepository,
        )

        with initialized_connection() as conn:
            return JobStateTransitionRepository(conn).latest_for_job(
                job_id, scheduler_key="local"
            )

    def test_updates_row_and_appends_poller_transition(self, _isolated_db):
        from datetime import UTC, datetime

        from srunx.observability.storage.cli_helpers import record_refreshed_states
        from srunx.slurm.protocols import JobSnapshot

        record_submission_from_job(_make_job("a", 5))
        end = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
        changed = record_refreshed_states(
            "local",
            {
                "5": (
                    "PENDING",
                    JobSnapshot(status="FAILED", completed_at=end, duration_secs=42),
                )
            },
        )
        assert changed == {}

        row = list_recent_jobs(job_ids=["5"])[0]
        assert row["status"] == "FAILED"
        assert row["duration_seconds"] == 42
        assert row["completed_at"] == "2026-12-01T10:00:00.000Z"
        latest = self._latest("5")
        assert latest is not None
        # A one-shot scheduler poll: same source as the ActiveWatchPoller.
        assert (latest.to_status, latest.source) == ("FAILED", "poller")

    def test_unknown_and_unrecorded_ids_are_ignored(self, _isolated_db):
        from srunx.observability.storage.cli_helpers import record_refreshed_states
        from srunx.slurm.protocols import JobSnapshot

        record_submission_from_job(_make_job("a", 6))
        record_refreshed_states(
            "local",
            {
                "6": ("PENDING", JobSnapshot(status="UNKNOWN")),
                "999": ("PENDING", JobSnapshot(status="RUNNING")),
            },
        )
        assert list_recent_jobs(job_ids=["6"])[0]["status"] == "PENDING"
        assert list_recent_jobs(job_ids=["999"]) == []

    def test_open_watch_row_is_left_to_the_poller(self, _isolated_db):
        """No write at all: a status without a transition would be reverted by
        the poller's older observation (and a transition would suppress its
        notification)."""
        from srunx.observability.storage.cli_helpers import record_refreshed_states
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.watches import WatchRepository
        from srunx.slurm.protocols import JobSnapshot

        record_submission_from_job(_make_job("a", 7))
        with initialized_connection() as conn:
            WatchRepository(conn).create(kind="job", target_ref="job:local:7")
        record_refreshed_states(
            "local", {"7": ("PENDING", JobSnapshot(status="COMPLETED"))}
        )

        assert list_recent_jobs(job_ids=["7"])[0]["status"] == "PENDING"
        latest = self._latest("7")
        assert latest is not None and latest.to_status == "PENDING"

    @pytest.mark.parametrize("newer", ["COMPLETED", "RUNNING"])
    def test_row_changed_since_read_is_not_overwritten(self, _isolated_db, newer):
        """Compare-and-set: another observer wrote after history read the row."""
        from srunx.observability.storage.cli_helpers import record_refreshed_states
        from srunx.observability.storage.connection import (
            initialized_connection,
            transaction,
        )
        from srunx.observability.storage.repositories.job_state_transitions import (
            JobStateTransitionRepository,
        )
        from srunx.observability.storage.repositories.jobs import JobRepository
        from srunx.slurm.protocols import JobSnapshot

        record_submission_from_job(_make_job("a", 900))
        with initialized_connection() as conn, transaction(conn, "IMMEDIATE"):
            JobStateTransitionRepository(conn).insert(
                job_id="900",
                from_status="PENDING",
                to_status=newer,
                source="poller",
                scheduler_key="local",
            )
            JobRepository(conn).update_status(
                "900",
                newer,
                scheduler_key="local",
                completed_at=(
                    "2026-12-01T10:00:00.000Z" if newer == "COMPLETED" else None
                ),
                duration_secs=60,
            )

        # Read as PENDING; the lagging sacct answer is older than the poller's.
        stale = "RUNNING" if newer == "COMPLETED" else "PENDING"
        changed = record_refreshed_states(
            "local", {"900": ("PENDING", JobSnapshot(status=stale))}
        )

        # The stored row comes back whole, so the display stays consistent.
        assert changed == {
            "900": {
                "status": newer,
                "completed_at": (
                    "2026-12-01T10:00:00.000Z" if newer == "COMPLETED" else None
                ),
                "duration_seconds": 60,
            }
        }
        assert list_recent_jobs(job_ids=["900"])[0]["status"] == newer
        latest = self._latest("900")
        assert latest is not None and latest.to_status == newer

    def test_same_status_never_moves_duration_backwards(self, _isolated_db):
        """Two refreshes both read RUNNING; the stale one writes last."""
        from srunx.observability.storage.cli_helpers import record_refreshed_states
        from srunx.slurm.protocols import JobSnapshot

        record_submission_from_job(_make_job("a", 902))
        record_refreshed_states(
            "local", {"902": ("PENDING", JobSnapshot(status="RUNNING"))}
        )
        record_refreshed_states(
            "local",
            {"902": ("RUNNING", JobSnapshot(status="RUNNING", duration_secs=300))},
        )
        record_refreshed_states(
            "local",
            {"902": ("RUNNING", JobSnapshot(status="RUNNING", duration_secs=120))},
        )

        row = list_recent_jobs(job_ids=["902"])[0]
        assert (row["status"], row["duration_seconds"]) == ("RUNNING", 300)

    def test_status_change_still_writes_its_duration(self, _isolated_db):
        """A new status (e.g. requeued and running again) is a new observation."""
        from srunx.observability.storage.cli_helpers import record_refreshed_states
        from srunx.slurm.protocols import JobSnapshot

        record_submission_from_job(_make_job("a", 903))
        record_refreshed_states(
            "local",
            {"903": ("PENDING", JobSnapshot(status="RUNNING", duration_secs=300))},
        )
        record_refreshed_states(
            "local",
            {"903": ("RUNNING", JobSnapshot(status="REQUEUED", duration_secs=0))},
        )

        row = list_recent_jobs(job_ids=["903"])[0]
        assert (row["status"], row["duration_seconds"]) == ("REQUEUED", 0)

    def test_terminal_row_is_never_overwritten(self, _isolated_db):
        from srunx.observability.storage.cli_helpers import record_refreshed_states
        from srunx.observability.storage.connection import initialized_connection
        from srunx.observability.storage.repositories.jobs import JobRepository
        from srunx.slurm.protocols import JobSnapshot

        record_submission_from_job(_make_job("a", 901))
        with initialized_connection() as conn:
            JobRepository(conn).update_status("901", "FAILED", scheduler_key="local")

        changed = record_refreshed_states(
            "local", {"901": ("FAILED", JobSnapshot(status="RUNNING"))}
        )
        assert changed["901"]["status"] == "FAILED"
        assert list_recent_jobs(job_ids=["901"])[0]["status"] == "FAILED"
