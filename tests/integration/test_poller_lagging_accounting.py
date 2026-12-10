"""The ActiveWatchPoller and a lagging accounting DB (#297).

The poller asks the client's ``queue_by_ids``: ``squeue`` first, then
``sacct`` for the jobs ``squeue`` does not list. Right after a watched job
ends, ``squeue`` no longer lists it while ``sacct`` can still say PENDING or
RUNNING. Storing that answer moved the job backwards and notified the move;
``queue_by_ids`` now answers such a job ``UNKNOWN``, so the poller writes and
sends nothing until accounting records the end.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from unittest.mock import MagicMock, patch

import anyio
import pytest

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
from srunx.slurm.clients.local import LocalClient


def _watched_running_job(conn: sqlite3.Connection) -> tuple[int, int]:
    """Job 301 RUNNING in a running workflow run; both watched with a
    subscription. Returns ``(job watch id, run id)``."""
    jobs = JobRepository(conn)
    transitions = JobStateTransitionRepository(conn)
    runs = WorkflowRunRepository(conn)
    run_id = runs.create(
        workflow_name="pipeline", yaml_path=None, args=None, triggered_by="web"
    )
    runs.update_status(run_id, "running")
    jobs.record_submission(
        job_id="301",
        name="train",
        status="PENDING",
        submission_source="web",
        workflow_run_id=run_id,
    )
    WorkflowRunJobRepository(conn).create(
        workflow_run_id=run_id, job_name="train", job_id="301"
    )
    transitions.insert(
        job_id="301",
        from_status=None,
        to_status="PENDING",
        source="poller",
        scheduler_key="local",
    )
    transitions.insert(
        job_id="301",
        from_status="PENDING",
        to_status="RUNNING",
        source="poller",
        scheduler_key="local",
    )
    jobs.update_status("301", "RUNNING", scheduler_key="local")

    watches = WatchRepository(conn)
    endpoint_id = EndpointRepository(conn).create(
        "slack_webhook", "primary", {"webhook_url": "https://example/hook"}
    )
    job_watch = watches.create(kind="job", target_ref="job:local:301")
    run_watch = watches.create(kind="workflow_run", target_ref=f"workflow_run:{run_id}")
    for watch_id in (job_watch, run_watch):
        SubscriptionRepository(conn).create(
            watch_id=watch_id, endpoint_id=endpoint_id, preset="all"
        )
    return job_watch, run_id


def _poll(db_path: Path, *, squeue: str, sacct: str) -> None:
    def run(cmd: list[str], **_kw: object) -> MagicMock:
        res = MagicMock()
        res.stdout = squeue if cmd[0] == "squeue" else sacct
        res.stderr = ""
        res.returncode = 0
        return res

    with patch("srunx.slurm.clients.local.subprocess.run", side_effect=run):
        anyio.run(ActiveWatchPoller(LocalClient(), db_path=db_path).run_cycle)


def _status_events(conn: sqlite3.Connection) -> list[str]:
    return [
        e.kind
        for e in EventRepository(conn).list_recent()
        if e.kind in {"job.status_changed", "workflow_run.status_changed"}
    ]


@pytest.mark.parametrize("lagging", ["PENDING", "RUNNING"])
def test_lagging_sacct_answer_is_neither_stored_nor_notified(
    tmp_srunx_db: tuple[sqlite3.Connection, Path], lagging: str
) -> None:
    conn, db_path = tmp_srunx_db
    job_watch, run_id = _watched_running_job(conn)

    _poll(db_path, squeue="", sacct=f"301|{lagging}|N/A|N/A|0:10|n1|0:0|train\n")

    history = JobStateTransitionRepository(conn).history_for_job(
        "301", scheduler_key="local"
    )
    assert [t.to_status for t in history] == ["PENDING", "RUNNING"]
    stored = JobRepository(conn).get("301", scheduler_key="local")
    assert stored is not None and stored.status == "RUNNING"
    assert _status_events(conn) == []
    assert DeliveryRepository(conn).list_recent() == []
    watch = WatchRepository(conn).get(job_watch)
    assert watch is not None and watch.closed_at is None
    run = WorkflowRunRepository(conn).get(run_id)
    assert run is not None and run.status == "running"


def test_end_is_stored_once_accounting_records_it(
    tmp_srunx_db: tuple[sqlite3.Connection, Path],
) -> None:
    conn, db_path = tmp_srunx_db
    job_watch, run_id = _watched_running_job(conn)

    _poll(db_path, squeue="", sacct="301|RUNNING|N/A|N/A|0:10|n1|0:0|train\n")
    _poll(
        db_path,
        squeue="",
        sacct=(
            "301|COMPLETED|2026-01-01T00:00:00|2026-01-01T00:01:30|00:01:30|n1|0:0"
            "|train\n"
        ),
    )

    history = JobStateTransitionRepository(conn).history_for_job(
        "301", scheduler_key="local"
    )
    assert [(t.from_status, t.to_status) for t in history][-1] == (
        "RUNNING",
        "COMPLETED",
    )
    stored = JobRepository(conn).get("301", scheduler_key="local")
    assert stored is not None and stored.status == "COMPLETED"
    assert stored.duration_secs == 90
    assert "job.status_changed" in _status_events(conn)
    watch = WatchRepository(conn).get(job_watch)
    assert watch is not None and watch.closed_at is not None
