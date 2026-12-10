"""``srunx history`` refresh and the Web poller's workflow-run status (#285).

The ActiveWatchPoller derives a watched workflow run's status from its child
jobs' *stored* statuses, and ``WorkflowRunStateService.update`` only refuses
finished -> unfinished moves. So a history refresh that stored PENDING over a
child's RUNNING (a lagging ``sacct``) would make the next poller cycle emit a
``workflow_run.status_changed`` running -> pending notification.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from pathlib import Path

import anyio
import pytest

from srunx.observability.history_refresh import (
    query_states_by_scheduler_key,
    refresh_history_rows,
)
from srunx.observability.monitoring.pollers.active_watch_poller import ActiveWatchPoller
from srunx.observability.storage.cli_helpers import list_recent_jobs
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
from srunx.slurm.protocols import JobSnapshot

EPOCH = 1765000000


class _QueueClient:
    """The poller's ``Client`` for job watches: squeue's view."""

    def __init__(self, answers: dict[str, JobSnapshot]) -> None:
        self.answers = answers

    def queue_by_ids(self, job_ids: list[str]) -> dict[str, JobSnapshot]:
        return {j: self.answers[j] for j in job_ids if j in self.answers}


def _lagging_cluster(monkeypatch: pytest.MonkeyPatch, *, squeue: str) -> None:
    """squeue knows job 301 runs; accounting still has it PENDING."""
    sacct = (
        "301|PENDING|Unknown|Unknown|00:00:00\n302|PENDING|Unknown|Unknown|00:00:00\n"
    )

    def run(argv: Sequence[str]) -> tuple[str, str, int]:
        return (squeue if "squeue" in argv else sacct), "", 0

    monkeypatch.setattr("srunx.transport.slurm_runner_for", lambda rt: run)


def _running_web_run(conn: sqlite3.Connection, *, watch_child: bool) -> int:
    """A watched Web run: child 301 RUNNING (seen by squeue), 302 PENDING."""
    jobs = JobRepository(conn)
    transitions = JobStateTransitionRepository(conn)
    run_id = WorkflowRunRepository(conn).create(
        workflow_name="pipeline", yaml_path=None, args=None, triggered_by="web"
    )
    WorkflowRunRepository(conn).update_status(run_id, "running")
    for job_id, name in (("301", "train"), ("302", "eval")):
        jobs.record_submission(
            job_id=job_id,
            name=name,
            status="PENDING",
            submission_source="web",
            workflow_run_id=run_id,
        )
        transitions.insert(
            job_id=job_id,
            from_status=None,
            to_status="PENDING",
            source="poller",
            scheduler_key="local",
        )
        WorkflowRunJobRepository(conn).create(
            workflow_run_id=run_id, job_name=name, job_id=job_id
        )
    transitions.insert(
        job_id="301",
        from_status="PENDING",
        to_status="RUNNING",
        source="cli_monitor",
        scheduler_key="local",
    )
    jobs.update_status("301", "RUNNING", scheduler_key="local")
    if watch_child:
        WatchRepository(conn).create(kind="job", target_ref="job:local:301")

    watch_id = WatchRepository(conn).create(
        kind="workflow_run", target_ref=f"workflow_run:{run_id}"
    )
    endpoint_id = EndpointRepository(conn).create(
        "slack_webhook", "primary", {"webhook_url": "https://example/hook"}
    )
    SubscriptionRepository(conn).create(
        watch_id=watch_id, endpoint_id=endpoint_id, preset="all"
    )
    return run_id


def _assert_run_stays_running(
    conn: sqlite3.Connection, run_id: int, *, child: str = "RUNNING"
) -> None:
    run = WorkflowRunRepository(conn).get(run_id)
    assert run is not None and run.status == "running"
    assert [
        e
        for e in EventRepository(conn).list_recent()
        if e.kind == "workflow_run.status_changed"
    ] == []
    stored = JobRepository(conn).get("301", scheduler_key="local")
    assert stored is not None and stored.status == child


def test_unwatched_child_running_in_squeue_keeps_the_run_running(
    tmp_srunx_db: tuple[sqlite3.Connection, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    conn, db_path = tmp_srunx_db
    run_id = _running_web_run(conn, watch_child=False)
    _lagging_cluster(
        monkeypatch,
        squeue=(
            f"301|RUNNING|{EPOCH}|5:00|n1|None|train\n"
            "302|PENDING|N/A|0:00||Dependency|eval\n"
        ),
    )

    result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)
    anyio.run(ActiveWatchPoller(_QueueClient({}), db_path=db_path).run_cycle)

    _assert_run_stays_running(conn, run_id)
    rows = {r["job_id"]: r for r in result.rows}
    assert (rows["301"]["status"], rows["301"]["state_source"]) == (
        "RUNNING",
        "squeue",
    )


def test_finished_child_with_lagging_sacct_keeps_the_run_running(
    tmp_srunx_db: tuple[sqlite3.Connection, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """301 ended: squeue no longer lists it, accounting still says PENDING.
    That answer is shown as UNKNOWN and not stored (#285)."""
    conn, db_path = tmp_srunx_db
    run_id = _running_web_run(conn, watch_child=False)
    _lagging_cluster(monkeypatch, squeue="302|PENDING|N/A|0:00||Dependency|eval\n")

    result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)
    anyio.run(ActiveWatchPoller(_QueueClient({}), db_path=db_path).run_cycle)

    _assert_run_stays_running(conn, run_id)
    rows = {r["job_id"]: r for r in result.rows}
    assert (rows["301"]["status"], rows["301"]["state_source"]) == (
        "UNKNOWN",
        "accounting_behind",
    )


def test_completing_child_keeps_the_run_running(
    tmp_srunx_db: tuple[sqlite3.Connection, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """squeue's COMPLETING is stored; the run's aggregation counts it as a
    started, unfinished child."""
    conn, db_path = tmp_srunx_db
    run_id = _running_web_run(conn, watch_child=False)
    _lagging_cluster(
        monkeypatch,
        squeue=(
            f"301|COMPLETING|{EPOCH}|5:00|n1|None|train\n"
            "302|PENDING|N/A|0:00||Dependency|eval\n"
        ),
    )

    refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)
    anyio.run(ActiveWatchPoller(_QueueClient({}), db_path=db_path).run_cycle)

    _assert_run_stays_running(conn, run_id, child="COMPLETING")


def test_watched_child_is_left_to_the_poller(
    tmp_srunx_db: tuple[sqlite3.Connection, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    """History never writes a job with an open watch, whatever it was told."""
    conn, db_path = tmp_srunx_db
    run_id = _running_web_run(conn, watch_child=True)
    # squeue shows 301 requeued: shown, but stored only by the poller.
    _lagging_cluster(
        monkeypatch,
        squeue=(
            "301|PENDING|N/A|0:00||BeginTime|train\n"
            "302|PENDING|N/A|0:00||Dependency|eval\n"
        ),
    )

    result = refresh_history_rows(list_recent_jobs(), query_states_by_scheduler_key)
    anyio.run(ActiveWatchPoller(_QueueClient({}), db_path=db_path).run_cycle)

    rows = {r["job_id"]: r for r in result.rows}
    assert (rows["301"]["status"], rows["301"]["state_source"]) == (
        "PENDING",
        "squeue",
    )
    _assert_run_stays_running(conn, run_id)
