"""Integration-style tests for :class:`srunx.observability.monitoring.pollers.active_watch_poller.ActiveWatchPoller`.

These tests drive the poller end-to-end against a real (file-backed)
srunx DB. The SLURM side is faked by a tiny stub that satisfies
:class:`srunx.slurm.protocols.Client` and returns a
pre-canned ``dict[int, JobSnapshot]`` per test.
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import anyio
import pytest

from srunx.domain import JobStatus
from srunx.observability.monitoring.pollers.active_watch_poller import ActiveWatchPoller
from srunx.observability.storage.repositories.deliveries import DeliveryRepository
from srunx.observability.storage.repositories.endpoints import EndpointRepository
from srunx.observability.storage.repositories.events import EventRepository
from srunx.observability.storage.repositories.job_state_transitions import (
    JobStateTransitionRepository,
)
from srunx.observability.storage.repositories.jobs import JobRepository
from srunx.observability.storage.repositories.subscriptions import (
    SubscriptionRepository,
)
from srunx.observability.storage.repositories.watches import WatchRepository
from srunx.observability.storage.repositories.workflow_run_jobs import (
    WorkflowRunJobRepository,
)
from srunx.observability.storage.repositories.workflow_runs import WorkflowRunRepository
from srunx.slurm.array_state import TERMINAL_STATES
from srunx.slurm.protocols import JobSnapshot

# ---------------------------------------------------------------------------
# Test helpers
# ---------------------------------------------------------------------------


class StubSlurmClient:
    """Minimal ``Client`` stub returning pre-canned status."""

    def __init__(self, responses: dict[int | str, JobSnapshot]) -> None:
        self.responses = {str(k): v for k, v in responses.items()}
        self.calls: list[list[str]] = []

    def queue_by_ids(self, job_ids: list[str]) -> dict[str, JobSnapshot]:
        self.calls.append(list(job_ids))
        return {jid: self.responses[jid] for jid in job_ids if jid in self.responses}


def _seed_job(conn: sqlite3.Connection, job_id: str, *, status: str = "PENDING") -> int:
    repo = JobRepository(conn)
    return repo.record_submission(
        job_id=job_id,
        name=f"job_{job_id}",
        status=status,
        submission_source="web",
    )


def _seed_open_job_watch(conn: sqlite3.Connection, job_id: str) -> int:
    # V5+ grammar: ``job:<scheduler_key>:<id>``. Local SLURM jobs always
    # use ``scheduler_key='local'``.
    return WatchRepository(conn).create(kind="job", target_ref=f"job:local:{job_id}")


def _seed_pending_transition(conn: sqlite3.Connection, job_id: str, status: str) -> int:
    return JobStateTransitionRepository(conn).insert(
        job_id=job_id,
        from_status=None,
        to_status=status,
        source="poller",
        scheduler_key="local",
    )


def _run_once(poller: ActiveWatchPoller) -> None:
    """Drive one ``run_cycle`` to completion."""
    anyio.run(poller.run_cycle)


# ---------------------------------------------------------------------------
# Job branch tests
# ---------------------------------------------------------------------------


class TestJobTransitions:
    """Exercise the job watch → transition → event → delivery pipeline."""

    def test_transition_detected_and_event_emitted(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        conn, db_path = tmp_srunx_db

        job_id = "4242"
        _seed_job(conn, job_id, status="PENDING")
        watch_id = _seed_open_job_watch(conn, job_id)

        endpoint_id = EndpointRepository(conn).create(
            "slack_webhook", "primary", {"webhook_url": "https://example/hook"}
        )
        SubscriptionRepository(conn).create(
            watch_id=watch_id, endpoint_id=endpoint_id, preset="running_and_terminal"
        )

        _seed_pending_transition(conn, job_id, "PENDING")

        stub = StubSlurmClient(
            {
                job_id: JobSnapshot(
                    status="RUNNING",
                    started_at=datetime(2026, 4, 18, 10, 0, 0, tzinfo=UTC),
                    nodelist="node01",
                ),
            }
        )
        poller = ActiveWatchPoller(stub, db_path=db_path)
        _run_once(poller)

        transitions = JobStateTransitionRepository(conn).history_for_job(
            job_id,
            scheduler_key="local",
        )
        assert len(transitions) == 2
        assert transitions[0].to_status == "PENDING"
        assert transitions[1].from_status == "PENDING"
        assert transitions[1].to_status == "RUNNING"
        assert transitions[1].source == "poller"

        recent_events = EventRepository(conn).list_recent(limit=10)
        status_events = [e for e in recent_events if e.kind == "job.status_changed"]
        assert len(status_events) == 1
        event = status_events[0]
        # V5 grammar: ``job:<scheduler_key>:<id>``; local SLURM jobs use
        # ``scheduler_key='local'``.
        assert event.source_ref == f"job:local:{job_id}"
        assert event.payload.get("from_status") == "PENDING"
        assert event.payload.get("to_status") == "RUNNING"
        # Payload is enriched with job_id + job_name so adapters do not
        # have to re-query the DB or parse source_ref.
        assert event.payload.get("job_id") == str(job_id)
        assert event.payload.get("job_name") == f"job_{job_id}"

        job_row = JobRepository(conn).get(job_id, scheduler_key="local")
        assert job_row is not None
        assert job_row.status == "RUNNING"
        assert job_row.nodelist == "node01"

        deliveries = DeliveryRepository(conn).list_by_subscription(
            subscription_id=1, status="pending"
        )
        assert len(deliveries) == 1
        assert deliveries[0].endpoint_id == endpoint_id

        # Stub was called once with the single job id we seeded.
        assert stub.calls == [[str(job_id)]]

    def test_no_subscription_means_no_delivery(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        conn, db_path = tmp_srunx_db

        job_id = "77"
        _seed_job(conn, job_id, status="PENDING")
        _seed_open_job_watch(conn, job_id)
        _seed_pending_transition(conn, job_id, "PENDING")

        stub = StubSlurmClient({job_id: JobSnapshot(status="RUNNING")})
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        # Transition + event present…
        transitions = JobStateTransitionRepository(conn).history_for_job(
            job_id,
            scheduler_key="local",
        )
        assert any(t.to_status == "RUNNING" for t in transitions)
        events = EventRepository(conn).list_recent()
        assert any(e.kind == "job.status_changed" for e in events)

        # …but no deliveries.
        deliveries_rows = conn.execute(
            "SELECT COUNT(*) AS c FROM deliveries"
        ).fetchone()
        assert deliveries_rows["c"] == 0

    def test_terminal_transition_closes_watch(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        conn, db_path = tmp_srunx_db

        job_id = "1001"
        _seed_job(conn, job_id, status="RUNNING")
        watch_id = _seed_open_job_watch(conn, job_id)
        _seed_pending_transition(conn, job_id, "RUNNING")

        stub = StubSlurmClient(
            {
                job_id: JobSnapshot(
                    status="COMPLETED",
                    started_at=datetime(2026, 4, 18, 10, 0, 0, tzinfo=UTC),
                    completed_at=datetime(2026, 4, 18, 11, 0, 0, tzinfo=UTC),
                    duration_secs=3600,
                ),
            }
        )
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None
        assert watch.closed_at is not None

        job_row = JobRepository(conn).get(job_id, scheduler_key="local")
        assert job_row is not None
        assert job_row.status == "COMPLETED"
        assert job_row.duration_secs == 3600

    def test_unchanged_status_is_noop(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        conn, db_path = tmp_srunx_db

        job_id = "9000"
        _seed_job(conn, job_id, status="RUNNING")
        watch_id = _seed_open_job_watch(conn, job_id)
        _seed_pending_transition(conn, job_id, "RUNNING")

        stub = StubSlurmClient({job_id: JobSnapshot(status="RUNNING")})
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        transitions = JobStateTransitionRepository(conn).history_for_job(
            job_id,
            scheduler_key="local",
        )
        # Only the seed transition — the poller should not insert a duplicate.
        assert len(transitions) == 1

        events = EventRepository(conn).list_recent()
        assert [e for e in events if e.kind == "job.status_changed"] == []
        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None and watch.closed_at is None

    @pytest.mark.parametrize("end_state", ["BOOT_FAIL", "DEADLINE", "COMPLETED"])
    def test_recorded_end_state_closes_the_watch_without_a_new_event(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        end_state: str,
    ) -> None:
        """#298: a poller that did not count BOOT_FAIL / DEADLINE as end
        states recorded the transition but left the watch open. Seeing the
        same end state again closes it, with no second notification."""
        conn, db_path = tmp_srunx_db

        job_id = "9010"
        _seed_job(conn, job_id, status=end_state)
        watch_id = _seed_open_job_watch(conn, job_id)
        _seed_pending_transition(conn, job_id, end_state)
        endpoint_id = EndpointRepository(conn).create(
            "slack_webhook", "primary", {"webhook_url": "https://example/hook"}
        )
        subscription_id = SubscriptionRepository(conn).create(
            watch_id=watch_id, endpoint_id=endpoint_id, preset="terminal"
        )

        stub = StubSlurmClient({job_id: JobSnapshot(status=end_state)})
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None and watch.closed_at is not None
        history = JobStateTransitionRepository(conn).history_for_job(
            job_id, scheduler_key="local"
        )
        assert [t.to_status for t in history] == [end_state]
        assert EventRepository(conn).list_recent() == []
        assert (
            DeliveryRepository(conn).list_by_subscription(
                subscription_id=subscription_id
            )
            == []
        )

    def test_missing_from_queue_result_is_skipped(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        conn, db_path = tmp_srunx_db

        job_id = "5555"
        _seed_job(conn, job_id, status="PENDING")
        _seed_open_job_watch(conn, job_id)
        _seed_pending_transition(conn, job_id, "PENDING")

        # Stub has no response for this job (empty dict return).
        stub = StubSlurmClient({})
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        transitions = JobStateTransitionRepository(conn).history_for_job(
            job_id,
            scheduler_key="local",
        )
        assert len(transitions) == 1  # still only the seed row

        events = EventRepository(conn).list_recent()
        assert [e for e in events if e.kind == "job.status_changed"] == []

    def test_first_observation_without_seed_transition_is_skipped(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        """Watches created mid-lifecycle must not fire an event on first observation.

        Per the task spec, the poller only emits on transitions; if
        ``latest_for_job`` is ``None``, the poller waits for the next
        actual change before emitting anything.
        """
        conn, db_path = tmp_srunx_db

        job_id = "1234"
        _seed_job(conn, job_id, status="PENDING")
        _seed_open_job_watch(conn, job_id)
        # No seed transition — poller sees this job for the first time.

        stub = StubSlurmClient({job_id: JobSnapshot(status="RUNNING")})
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        transitions = JobStateTransitionRepository(conn).history_for_job(
            job_id,
            scheduler_key="local",
        )
        assert transitions == []

        events = EventRepository(conn).list_recent()
        assert [e for e in events if e.kind == "job.status_changed"] == []


# ---------------------------------------------------------------------------
# Workflow-run branch tests
# ---------------------------------------------------------------------------


class TestWorkflowAggregation:
    """Exercise the workflow_run watch → aggregation → event pipeline."""

    def test_all_completed_marks_run_completed(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        conn, db_path = tmp_srunx_db

        run_id = WorkflowRunRepository(conn).create(
            workflow_name="pipeline",
            yaml_path=None,
            args=None,
            triggered_by="web",
        )
        WorkflowRunRepository(conn).update_status(run_id, "running")

        job_a = "11"
        job_b = "22"
        _seed_job(conn, job_a, status="COMPLETED")
        _seed_job(conn, job_b, status="COMPLETED")
        WorkflowRunJobRepository(conn).create(
            workflow_run_id=run_id,
            job_name="train",
            job_id=job_a,
        )
        WorkflowRunJobRepository(conn).create(
            workflow_run_id=run_id,
            job_name="eval",
            job_id=job_b,
        )

        watch_id = WatchRepository(conn).create(
            kind="workflow_run", target_ref=f"workflow_run:{run_id}"
        )
        endpoint_id = EndpointRepository(conn).create(
            "slack_webhook", "primary", {"webhook_url": "https://example/hook"}
        )
        SubscriptionRepository(conn).create(
            watch_id=watch_id, endpoint_id=endpoint_id, preset="terminal"
        )

        stub = StubSlurmClient({})  # no job watches
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None
        assert run.status == "completed"
        assert run.completed_at is not None

        events = EventRepository(conn).list_recent()
        wf_events = [e for e in events if e.kind == "workflow_run.status_changed"]
        assert len(wf_events) == 1
        assert wf_events[0].payload.get("to_status") == "completed"
        assert wf_events[0].payload.get("from_status") == "running"
        # Payload is enriched with workflow_run_id + workflow_name.
        assert wf_events[0].payload.get("workflow_run_id") == run_id
        assert wf_events[0].payload.get("workflow_name") == "pipeline"

        # Delivery row should exist (preset=terminal + terminal status).
        deliveries = DeliveryRepository(conn).list_by_subscription(
            subscription_id=1, status="pending"
        )
        assert len(deliveries) == 1

        # Terminal workflow_run → watch closed.
        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None
        assert watch.closed_at is not None

    def test_any_cancelled_marks_run_cancelled(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        conn, db_path = tmp_srunx_db

        run_id = WorkflowRunRepository(conn).create(
            workflow_name="pipeline",
            yaml_path=None,
            args=None,
            triggered_by="cli",
        )
        WorkflowRunRepository(conn).update_status(run_id, "running")

        _seed_job(conn, "101", status="COMPLETED")
        _seed_job(conn, "102", status="CANCELLED")
        WorkflowRunJobRepository(conn).create(
            workflow_run_id=run_id,
            job_name="train",
            job_id="101",
        )
        WorkflowRunJobRepository(conn).create(
            workflow_run_id=run_id,
            job_name="eval",
            job_id="102",
        )
        watch_id = WatchRepository(conn).create(
            kind="workflow_run", target_ref=f"workflow_run:{run_id}"
        )

        _run_once(ActiveWatchPoller(StubSlurmClient({}), db_path=db_path))

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None
        assert run.status == "cancelled"

        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None
        assert watch.closed_at is not None

    def test_pending_run_with_all_pending_children_is_quiet(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        """Regression: P1-1 (#E).

        A just-submitted workflow run sits at ``status='pending'`` with
        every child job at ``PENDING``. Rule 5 (Otherwise → pending) of
        the aggregator should match the current status and emit
        nothing. Pre-P1-1 the router wrote ``running`` eagerly here, so
        this cycle emitted a spurious ``running → pending`` transition.
        """
        conn, db_path = tmp_srunx_db

        run_id = WorkflowRunRepository(conn).create(
            workflow_name="pipeline",
            yaml_path=None,
            args=None,
            triggered_by="web",
        )
        # Leave the run at its default 'pending' — exactly what the
        # fixed /run endpoint yields now.
        _seed_job(conn, "601", status="PENDING")
        _seed_job(conn, "602", status="PENDING")
        WorkflowRunJobRepository(conn).create(
            workflow_run_id=run_id,
            job_name="a",
            job_id="601",
        )
        WorkflowRunJobRepository(conn).create(
            workflow_run_id=run_id,
            job_name="b",
            job_id="602",
        )
        WatchRepository(conn).create(
            kind="workflow_run", target_ref=f"workflow_run:{run_id}"
        )

        _run_once(ActiveWatchPoller(StubSlurmClient({}), db_path=db_path))

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None
        assert run.status == "pending"
        wf_events = [
            e
            for e in EventRepository(conn).list_recent()
            if e.kind == "workflow_run.status_changed"
        ]
        assert wf_events == []

    def test_running_child_leaves_run_running_no_event(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        """A run already in ``running`` should not re-emit an event."""
        conn, db_path = tmp_srunx_db

        run_id = WorkflowRunRepository(conn).create(
            workflow_name="pipeline",
            yaml_path=None,
            args=None,
            triggered_by="web",
        )
        WorkflowRunRepository(conn).update_status(run_id, "running")

        _seed_job(conn, "501", status="RUNNING")
        _seed_job(conn, "502", status="PENDING")
        WorkflowRunJobRepository(conn).create(
            workflow_run_id=run_id,
            job_name="a",
            job_id="501",
        )
        WorkflowRunJobRepository(conn).create(
            workflow_run_id=run_id,
            job_name="b",
            job_id="502",
        )
        WatchRepository(conn).create(
            kind="workflow_run", target_ref=f"workflow_run:{run_id}"
        )

        _run_once(ActiveWatchPoller(StubSlurmClient({}), db_path=db_path))

        events = EventRepository(conn).list_recent()
        assert [e for e in events if e.kind == "workflow_run.status_changed"] == []

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None
        assert run.status == "running"

    @pytest.mark.parametrize(
        "started", ["COMPLETING", "CONFIGURING", "SUSPENDED", "STAGE_OUT"]
    )
    def test_started_unfinished_child_keeps_run_running(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        started: str,
    ) -> None:
        """squeue's in-between states are stored by a history refresh (#285);
        a child in one has started and is not finished: the run is running."""
        conn, db_path = tmp_srunx_db

        run_id = WorkflowRunRepository(conn).create(
            workflow_name="pipeline",
            yaml_path=None,
            args=None,
            triggered_by="web",
        )
        WorkflowRunRepository(conn).update_status(run_id, "running")
        _seed_job(conn, "701", status=started)
        _seed_job(conn, "702", status="PENDING")
        for name, job_id in (("a", "701"), ("b", "702")):
            WorkflowRunJobRepository(conn).create(
                workflow_run_id=run_id, job_name=name, job_id=job_id
            )
        WatchRepository(conn).create(
            kind="workflow_run", target_ref=f"workflow_run:{run_id}"
        )

        _run_once(ActiveWatchPoller(StubSlurmClient({}), db_path=db_path))

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None
        assert run.status == "running"
        assert [
            e
            for e in EventRepository(conn).list_recent()
            if e.kind == "workflow_run.status_changed"
        ] == []

    @pytest.mark.parametrize(
        "waiting",
        [
            "PENDING",
            "REQUEUED",
            "REQUEUE_HOLD",
            "REQUEUE_FED",
            # Held jobs that wait to be released (#298).
            "SPECIAL_EXIT",
            "RESV_DEL_HOLD",
        ],
    )
    def test_waiting_children_keep_run_pending(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        waiting: str,
    ) -> None:
        conn, db_path = tmp_srunx_db

        run_id = WorkflowRunRepository(conn).create(
            workflow_name="pipeline",
            yaml_path=None,
            args=None,
            triggered_by="web",
        )
        _seed_job(conn, "711", status=waiting)
        _seed_job(conn, "712", status="COMPLETED")
        for name, job_id in (("a", "711"), ("b", "712")):
            WorkflowRunJobRepository(conn).create(
                workflow_run_id=run_id, job_name=name, job_id=job_id
            )
        WatchRepository(conn).create(
            kind="workflow_run", target_ref=f"workflow_run:{run_id}"
        )

        _run_once(ActiveWatchPoller(StubSlurmClient({}), db_path=db_path))

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None
        assert run.status == "pending"

    @pytest.mark.parametrize(
        "end_state",
        [
            "FAILED",
            "TIMEOUT",
            "NODE_FAIL",
            "OUT_OF_MEMORY",
            "PREEMPTED",
            "BOOT_FAIL",
            "DEADLINE",
        ],
    )
    def test_failed_end_state_fails_the_run(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        end_state: str,
    ) -> None:
        """Every end state but COMPLETED / CANCELLED is a failure (#298), also
        while a sibling still waits."""
        conn, db_path = tmp_srunx_db
        run_id = _seed_run(conn, {"801": end_state, "802": "PENDING"})

        _run_once(ActiveWatchPoller(StubSlurmClient({}), db_path=db_path))

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None
        assert run.status == "failed"
        assert run.completed_at is not None

    @pytest.mark.parametrize("end_state", sorted(TERMINAL_STATES))
    def test_every_end_state_srunx_knows_ends_the_run(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        end_state: str,
    ) -> None:
        """An end state added to ``SEVERITY`` / ``SLURM_TERMINAL_JOB_STATES``
        later is classified too: a run never stays pending on one."""
        conn, db_path = tmp_srunx_db
        run_id = _seed_run(conn, {"811": end_state, "812": "COMPLETED"})

        _run_once(ActiveWatchPoller(StubSlurmClient({}), db_path=db_path))

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None
        expected = {"COMPLETED": "completed", "CANCELLED": "cancelled"}
        assert run.status == expected.get(end_state, "failed")

    @pytest.mark.parametrize("status", list(JobStatus))
    def test_every_job_status_is_classified(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        status: JobStatus,
    ) -> None:
        """The values the workflow runner and the CLI monitor store. A
        JobStatus added later fails here until it is given a run status."""
        expected = {
            JobStatus.UNKNOWN: "pending",
            JobStatus.PENDING: "pending",
            JobStatus.RUNNING: "running",
            JobStatus.COMPLETED: "completed",
            JobStatus.FAILED: "failed",
            JobStatus.CANCELLED: "cancelled",
            JobStatus.TIMEOUT: "failed",
        }[status]
        conn, db_path = tmp_srunx_db
        run_id = _seed_run(conn, {"821": status.value, "822": "COMPLETED"})

        _run_once(ActiveWatchPoller(StubSlurmClient({}), db_path=db_path))

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None
        assert run.status == expected

    @pytest.mark.parametrize(
        "unfinished",
        [
            "UNKNOWN",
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
            "RESV_DEL_HOLD",
            # A federation sibling runs the job on another cluster.
            "REVOKED",
        ],
    )
    def test_unfinished_child_never_ends_the_run(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        unfinished: str,
    ) -> None:
        """States in which the job may still run (again) are no failure."""
        conn, db_path = tmp_srunx_db
        run_id = _seed_run(conn, {"831": unfinished, "832": "COMPLETED"})

        _run_once(ActiveWatchPoller(StubSlurmClient({}), db_path=db_path))

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None
        assert run.status in {"pending", "running"}
        assert run.completed_at is None

    @pytest.mark.parametrize("end_state", ["BOOT_FAIL", "DEADLINE"])
    def test_child_end_closes_its_watch_notifies_and_fails_the_run(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        end_state: str,
    ) -> None:
        """#298: one cycle stores the child's end, closes its job watch,
        delivers its ``terminal`` notification and fails the run."""
        conn, db_path = tmp_srunx_db
        run_id = _seed_run(conn, {"841": "RUNNING"})
        job_watch = _seed_open_job_watch(conn, "841")
        _seed_pending_transition(conn, "841", "RUNNING")
        endpoint_id = EndpointRepository(conn).create(
            "slack_webhook", "primary", {"webhook_url": "https://example/hook"}
        )
        subscription_id = SubscriptionRepository(conn).create(
            watch_id=job_watch, endpoint_id=endpoint_id, preset="terminal"
        )

        stub = StubSlurmClient({"841": JobSnapshot(status=end_state)})
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        job_row = JobRepository(conn).get("841", scheduler_key="local")
        assert job_row is not None and job_row.status == end_state
        watch = WatchRepository(conn).get(job_watch)
        assert watch is not None and watch.closed_at is not None
        assert (
            len(
                DeliveryRepository(conn).list_by_subscription(
                    subscription_id=subscription_id, status="pending"
                )
            )
            == 1
        )
        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None and run.status == "failed"

    @pytest.mark.parametrize(
        ("run_status", "child", "closed"),
        [
            # Finalized by its owner (which sent the event): same status.
            ("failed", "BOOT_FAIL", True),
            ("completed", "COMPLETED", True),
            # The state service refuses terminal -> non-terminal, so the
            # watch used to be read again every cycle.
            ("completed", "RUNNING", True),
            ("failed", "PENDING", True),
            # An unfinished run keeps its watch.
            ("running", "RUNNING", False),
        ],
    )
    def test_finished_run_closes_its_watch_without_a_new_event(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        run_status: str,
        child: str,
        closed: bool,
    ) -> None:
        conn, db_path = tmp_srunx_db
        run_id = _seed_run(conn, {"851": child})
        WorkflowRunRepository(conn).update_status(run_id, run_status)

        _run_once(ActiveWatchPoller(StubSlurmClient({}), db_path=db_path))

        run = WorkflowRunRepository(conn).get(run_id)
        assert run is not None and run.status == run_status
        open_watches = WatchRepository(conn).list_by_target(
            kind="workflow_run", target_ref=f"workflow_run:{run_id}", only_open=True
        )
        assert (open_watches == []) is closed
        assert [
            e
            for e in EventRepository(conn).list_recent()
            if e.kind == "workflow_run.status_changed"
        ] == []


def _seed_run(conn: sqlite3.Connection, children: dict[str, str]) -> int:
    """A pending web run with a watch, its children stored with the given
    statuses (job id -> status)."""
    run_id = WorkflowRunRepository(conn).create(
        workflow_name="pipeline",
        yaml_path=None,
        args=None,
        triggered_by="web",
    )
    for job_id, status in children.items():
        _seed_job(conn, job_id, status=status)
        WorkflowRunJobRepository(conn).create(
            workflow_run_id=run_id, job_name=f"job_{job_id}", job_id=job_id
        )
    WatchRepository(conn).create(
        kind="workflow_run", target_ref=f"workflow_run:{run_id}"
    )
    return run_id


# ---------------------------------------------------------------------------
# Logging sanity
# ---------------------------------------------------------------------------


class TestObservability:
    def test_empty_cycle_runs_without_error(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
    ) -> None:
        """No open watches → one no-op cycle with no SLURM calls."""
        _conn, db_path = tmp_srunx_db
        stub = StubSlurmClient({})
        _run_once(ActiveWatchPoller(stub, db_path=db_path))
        # Never queried SLURM because there were no job watches.
        assert stub.calls == []


class TestStringJobIds:
    """Array task ids (``123_4``) are tracked end to end (REQ-F1)."""

    def _setup(
        self, conn: sqlite3.Connection, job_id: str, status: str = "PENDING"
    ) -> int:
        _seed_job(conn, job_id, status=status)
        watch_id = _seed_open_job_watch(conn, job_id)
        _seed_pending_transition(conn, job_id, status)
        return watch_id

    def test_array_task_transition_is_recorded(
        self, tmp_srunx_db: tuple[sqlite3.Connection, Path]
    ) -> None:
        conn, db_path = tmp_srunx_db
        self._setup(conn, "123_4")
        stub = StubSlurmClient({"123_4": JobSnapshot(status="RUNNING")})
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        assert stub.calls == [["123_4"]]
        history = JobStateTransitionRepository(conn).history_for_job(
            "123_4",
            scheduler_key="local",
        )
        assert [t.to_status for t in history] == ["PENDING", "RUNNING"]
        events = [
            e
            for e in EventRepository(conn).list_recent(limit=10)
            if e.kind == "job.status_changed"
        ]
        assert [e.source_ref for e in events] == ["job:local:123_4"]

    def test_array_task_terminal_closes_watch(
        self, tmp_srunx_db: tuple[sqlite3.Connection, Path]
    ) -> None:
        conn, db_path = tmp_srunx_db
        watch_id = self._setup(conn, "123_4", status="RUNNING")
        stub = StubSlurmClient({"123_4": JobSnapshot(status="COMPLETED")})
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None and watch.closed_at is not None

    def test_unknown_is_non_terminal_and_quiet(
        self, tmp_srunx_db: tuple[sqlite3.Connection, Path]
    ) -> None:
        conn, db_path = tmp_srunx_db
        watch_id = self._setup(conn, "123", status="RUNNING")
        stub = StubSlurmClient({"123": JobSnapshot(status="UNKNOWN")})
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None and watch.closed_at is None
        history = JobStateTransitionRepository(conn).history_for_job(
            "123",
            scheduler_key="local",
        )
        assert [t.to_status for t in history] == ["RUNNING"]
        assert not [
            e
            for e in EventRepository(conn).list_recent(limit=10)
            if e.kind == "job.status_changed"
        ]


class StubQueueAnswerClient(StubSlurmClient):
    """A client with ``query_states``: the poller reads which answers are
    ``sacct``'s and whether ``squeue`` answered (#299)."""

    def __init__(
        self,
        responses: dict[int | str, JobSnapshot],
        *,
        squeue_answered: bool,
        from_accounting: tuple[str, ...] = (),
        squeue_error: Exception | None = None,
    ) -> None:
        super().__init__(responses)
        self.squeue_answered = squeue_answered
        self.from_accounting = frozenset(from_accounting)
        self.squeue_error = squeue_error

    def queue_by_ids(self, job_ids: list[str]) -> dict[str, JobSnapshot]:
        raise AssertionError("the poller must ask query_states")

    def query_states(self, job_ids: list[str]):
        from srunx.slurm.protocols import QueueAnswer

        self.calls.append(list(job_ids))
        states = {jid: self.responses[jid] for jid in job_ids if jid in self.responses}
        return QueueAnswer(
            states=states,
            squeue_answered=self.squeue_answered,
            squeue_error=(
                None
                if self.squeue_answered
                else self.squeue_error or RuntimeError("down")
            ),
            from_accounting=self.from_accounting,
        )


class TestSqueueUnanswered:
    """#299: in a cycle where ``squeue`` did not answer, ``sacct``'s answers
    are skipped, terminal ones too: a requeued job's accounting record can
    still show the finished run."""

    def _setup(self, conn: sqlite3.Connection, job_id: str, status: str) -> int:
        _seed_job(conn, job_id, status=status)
        watch_id = _seed_open_job_watch(conn, job_id)
        _seed_pending_transition(conn, job_id, status)
        return watch_id

    @pytest.mark.parametrize("state", ["PREEMPTED", "COMPLETED", "PENDING"])
    def test_accounting_answer_is_skipped(
        self, tmp_srunx_db: tuple[sqlite3.Connection, Path], state: str
    ) -> None:
        conn, db_path = tmp_srunx_db
        watch_id = self._setup(conn, "7", "RUNNING")
        stub = StubQueueAnswerClient(
            {"7": JobSnapshot(status=state)},
            squeue_answered=False,
            from_accounting=("7",),
        )
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None and watch.closed_at is None
        history = JobStateTransitionRepository(conn).history_for_job(
            "7", scheduler_key="local"
        )
        assert [t.to_status for t in history] == ["RUNNING"]
        job_row = JobRepository(conn).get("7", scheduler_key="local")
        assert job_row is not None and job_row.status == "RUNNING"

    def test_scontrol_answer_still_counts(
        self, tmp_srunx_db: tuple[sqlite3.Connection, Path]
    ) -> None:
        """Only ``sacct``'s answers are skipped; ``scontrol`` asks the
        controller itself."""
        conn, db_path = tmp_srunx_db
        watch_id = self._setup(conn, "7", "RUNNING")
        stub = StubQueueAnswerClient(
            {"7": JobSnapshot(status="COMPLETED")}, squeue_answered=False
        )
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None and watch.closed_at is not None

    def test_accounting_end_counts_when_squeue_answered(
        self, tmp_srunx_db: tuple[sqlite3.Connection, Path]
    ) -> None:
        conn, db_path = tmp_srunx_db
        watch_id = self._setup(conn, "7", "RUNNING")
        stub = StubQueueAnswerClient(
            {"7": JobSnapshot(status="PREEMPTED")},
            squeue_answered=True,
            from_accounting=("7",),
        )
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None and watch.closed_at is not None
        job_row = JobRepository(conn).get("7", scheduler_key="local")
        assert job_row is not None and job_row.status == "PREEMPTED"

    def test_warns_once_per_cluster(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from unittest.mock import MagicMock

        from srunx.observability.monitoring.pollers import active_watch_poller

        logger = MagicMock()
        monkeypatch.setattr(active_watch_poller, "logger", logger)
        conn, db_path = tmp_srunx_db
        self._setup(conn, "7", "RUNNING")
        self._setup(conn, "8", "RUNNING")
        stub = StubQueueAnswerClient(
            {"7": JobSnapshot(status="FAILED"), "8": JobSnapshot(status="FAILED")},
            squeue_answered=False,
            from_accounting=("7", "8"),
        )
        _run_once(ActiveWatchPoller(stub, db_path=db_path))

        warnings = [
            c.args[0].format(*c.args[1:])
            for c in logger.warning.call_args_list
            if "squeue" in c.args[0]
        ]
        assert len(warnings) == 1
        assert "7" in warnings[0] and "8" in warnings[0]

    def test_denied_squeue_uses_the_accounting_answers(
        self,
        tmp_srunx_db: tuple[sqlite3.Connection, Path],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Review of #299: a cluster that denies ``squeue`` to the user
        never answers it, so skipping ``sacct`` there would leave every
        watch open forever. The poller never resubmits, so it uses
        ``sacct``'s answers there (as before #304), warning once per
        cluster."""
        from unittest.mock import MagicMock

        from srunx.common.exceptions import SchedulerCommandDeniedError
        from srunx.observability.monitoring.pollers import active_watch_poller

        logger = MagicMock()
        monkeypatch.setattr(active_watch_poller, "logger", logger)
        conn, db_path = tmp_srunx_db
        watch_id = self._setup(conn, "7", "RUNNING")
        self._setup(conn, "8", "RUNNING")
        stub = StubQueueAnswerClient(
            {"7": JobSnapshot(status="COMPLETED"), "8": JobSnapshot(status="RUNNING")},
            squeue_answered=False,
            from_accounting=("7", "8"),
            squeue_error=SchedulerCommandDeniedError(
                "squeue", detail="/usr/bin/squeue: Permission denied"
            ),
        )
        poller = ActiveWatchPoller(stub, db_path=db_path)
        _run_once(poller)
        _run_once(poller)

        watch = WatchRepository(conn).get(watch_id)
        assert watch is not None and watch.closed_at is not None
        job_row = JobRepository(conn).get("7", scheduler_key="local")
        assert job_row is not None and job_row.status == "COMPLETED"
        warnings = [
            c.args[0].format(*c.args[1:])
            for c in logger.warning.call_args_list
            if "squeue" in c.args[0]
        ]
        assert len(warnings) == 1
        assert "denied" in warnings[0]
        assert "'local'" in warnings[0]
