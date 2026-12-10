"""Tests for srunx.slurm.array_state."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

import pytest

from srunx.slurm.array_state import (
    SEVERITY,
    aggregate_parent_state,
    resolve_queue_by_ids,
)
from srunx.slurm.protocols import JobSnapshot


def _snap(status: str, **kw: object) -> JobSnapshot:
    return JobSnapshot(status=status, **kw)


class TestAggregateParentState:
    def test_running_child_is_non_terminal(self) -> None:
        got = aggregate_parent_state(
            active=[_snap("RUNNING", nodelist="n1"), _snap("PENDING")],
            accounting=[_snap("COMPLETED")],
        )
        assert got is not None
        assert got.status == "RUNNING"
        assert got.nodelist == "n1"

    def test_range_row_only_is_non_terminal(self) -> None:
        got = aggregate_parent_state(
            active=[_snap("PENDING", is_array_range=True)], accounting=None
        )
        assert got is not None
        assert got.status == "PENDING"

    def test_all_completed_is_completed(self) -> None:
        got = aggregate_parent_state(
            active=[], accounting=[_snap("COMPLETED"), _snap("COMPLETED")]
        )
        assert got is not None
        assert got.status == "COMPLETED"

    def test_mixed_failure_is_failed(self) -> None:
        got = aggregate_parent_state(
            active=[],
            accounting=[_snap("COMPLETED"), _snap("FAILED"), _snap("CANCELLED")],
        )
        assert got is not None
        assert got.status == "FAILED"

    def test_most_severe_follows_severity_order(self) -> None:
        for worse, better in zip(SEVERITY, SEVERITY[1:], strict=False):
            got = aggregate_parent_state(
                active=[], accounting=[_snap(better), _snap(worse)]
            )
            assert got is not None
            assert got.status == worse

    def test_accounting_unavailable_is_unknown_not_terminal(self) -> None:
        got = aggregate_parent_state(active=[], accounting=None)
        assert got is not None
        assert got.status == "UNKNOWN"

    def test_finished_squeue_rows_without_accounting_are_unknown(self) -> None:
        got = aggregate_parent_state(active=[_snap("COMPLETED")], accounting=None)
        assert got is not None
        assert got.status == "UNKNOWN"

    def test_no_rows_with_accounting_is_none(self) -> None:
        assert aggregate_parent_state(active=[], accounting=[]) is None

    def test_non_terminal_accounting_row_keeps_array_active(self) -> None:
        got = aggregate_parent_state(
            active=[], accounting=[_snap("COMPLETED"), _snap("PENDING")]
        )
        assert got is not None
        assert got.status == "PENDING"

    @pytest.mark.parametrize("held", ["SPECIAL_EXIT", "RESV_DEL_HOLD"])
    def test_held_task_waits_like_a_pending_one(self, held: str) -> None:
        """A held task waits to be released (#298): the array is PENDING and
        squeue's ``%S`` of such a row is no start time."""
        got = aggregate_parent_state(
            active=[_snap(held, started_at=datetime(2026, 1, 1, 10)), _snap("PENDING")],
            accounting=None,
        )
        assert got is not None
        assert got.status == "PENDING"
        assert got.started_at is None

    def test_timestamps_span_the_tasks(self) -> None:
        t1, t2, t3 = (datetime(2026, 1, 1, h) for h in (1, 2, 3))
        got = aggregate_parent_state(
            active=[],
            accounting=[
                _snap("COMPLETED", started_at=t2, completed_at=t3),
                _snap("COMPLETED", started_at=t1, completed_at=t2),
            ],
        )
        assert got is not None
        assert got.started_at == t1
        assert got.completed_at == t3

    def test_finished_parent_duration_spans_first_start_to_last_end(self) -> None:
        got = aggregate_parent_state(
            active=[],
            accounting=[
                _snap(
                    "COMPLETED",
                    started_at=datetime(2026, 1, 1, 10, 0, 5),
                    completed_at=datetime(2026, 1, 1, 10, 0, 15),
                ),
                _snap(
                    "COMPLETED",
                    started_at=datetime(2026, 1, 1, 10, 0, 0),
                    completed_at=datetime(2026, 1, 1, 10, 0, 20),
                ),
            ],
        )
        assert got is not None
        assert got.duration_secs == 20

    def test_finished_parent_duration_needs_every_task_time(self) -> None:
        got = aggregate_parent_state(
            active=[],
            accounting=[
                _snap(
                    "COMPLETED",
                    started_at=datetime(2026, 1, 1, 10, 0, 0),
                    completed_at=datetime(2026, 1, 1, 10, 0, 20),
                ),
                # Cancelled before it started: no start time.
                _snap("CANCELLED", completed_at=datetime(2026, 1, 1, 10, 0, 30)),
            ],
        )
        assert got is not None
        assert got.status == "CANCELLED"
        assert got.duration_secs is None

    def test_active_parent_has_no_duration(self) -> None:
        """No elapsed-so-far is made up: that needs the cluster's clock."""
        got = aggregate_parent_state(
            active=[],
            accounting=[
                _snap(
                    "RUNNING",
                    started_at=datetime(2026, 1, 1, 10, 0, 0),
                    duration_secs=30,
                ),
                _snap(
                    "COMPLETED",
                    started_at=datetime(2026, 1, 1, 10, 0, 0),
                    completed_at=datetime(2026, 1, 1, 10, 0, 20),
                    duration_secs=20,
                ),
            ],
        )
        assert got is not None
        assert got.status == "RUNNING"
        assert got.duration_secs is None


def _no_accounting(_ids: list[str]) -> list[tuple[str, JobSnapshot]] | None:
    return None


class TestResolveQueueByIds:
    def test_task_id_ignores_range_and_sibling_rows(self) -> None:
        rows = [
            ("123_[4-6]", _snap("PENDING", is_array_range=True)),
            ("123_5", _snap("RUNNING")),
        ]
        got = resolve_queue_by_ids(
            ["123_4"], rows, fetch_accounting=lambda _i: [("123_5", _snap("FAILED"))]
        )
        assert got == {}

    def test_plain_id_keeps_exact_row(self) -> None:
        got = resolve_queue_by_ids(
            ["7"], [("7", _snap("RUNNING"))], fetch_accounting=_no_accounting
        )
        assert got["7"].status == "RUNNING"

    def test_plain_id_not_found_is_omitted(self) -> None:
        got = resolve_queue_by_ids(["7"], [], fetch_accounting=lambda _i: [])
        assert got == {}

    def test_plain_id_uses_probe_last(self) -> None:
        got = resolve_queue_by_ids(
            ["7"],
            [],
            fetch_accounting=lambda _i: [],
            probe=lambda _j: _snap("FAILED"),
        )
        assert got["7"].status == "FAILED"

    def test_parent_with_recorded_flag_not_found_is_unknown(self) -> None:
        got = resolve_queue_by_ids(
            ["123"],
            [],
            fetch_accounting=lambda _i: [],
            probe=lambda _j: _snap("COMPLETED"),
            recorded_arrays={"123"},
        )
        assert got["123"].status == "UNKNOWN"

    def test_parent_discovered_from_accounting_children(self) -> None:
        got = resolve_queue_by_ids(
            ["123"],
            [],
            fetch_accounting=lambda _i: [
                ("123_1", _snap("COMPLETED")),
                ("123_2", _snap("TIMEOUT")),
            ],
        )
        assert got["123"].status == "TIMEOUT"

    def test_parent_with_active_child_skips_accounting(self) -> None:
        def boom(_ids: list[str]) -> list[tuple[str, JobSnapshot]] | None:
            raise AssertionError("accounting must not be queried")

        got = resolve_queue_by_ids(
            ["123"],
            [("123_[2-3]", _snap("PENDING", is_array_range=True))],
            fetch_accounting=boom,
        )
        assert got["123"].status == "PENDING"

    # A row of the array could not be read (#284), e.g. a range row cut short.

    def test_unreadable_row_makes_parent_unknown(self) -> None:
        got = resolve_queue_by_ids(
            ["123"],
            [],
            fetch_accounting=lambda _i: [("123_1", _snap("COMPLETED"))],
            unreadable={"123"},
        )
        assert got["123"].status == "UNKNOWN"

    def test_unreadable_row_found_by_accounting_makes_parent_unknown(self) -> None:
        unreadable: set[str] = set()

        def fetch(_ids: list[str]) -> list[tuple[str, JobSnapshot]]:
            unreadable.add("123")
            return [("123_1", _snap("COMPLETED"))]

        got = resolve_queue_by_ids(
            ["123"], [], fetch_accounting=fetch, unreadable=unreadable
        )
        assert got["123"].status == "UNKNOWN"

    def test_unreadable_row_overrides_live_aggregate(self) -> None:
        got = resolve_queue_by_ids(
            ["123"],
            [("123_1", _snap("RUNNING"))],
            fetch_accounting=_no_accounting,
            unreadable={"123"},
        )
        assert got["123"].status == "UNKNOWN"

    def test_unreadable_row_does_not_decide_task_id(self) -> None:
        got = resolve_queue_by_ids(
            ["123_1", "124"],
            [("123_1", _snap("COMPLETED")), ("124", _snap("RUNNING"))],
            fetch_accounting=_no_accounting,
            unreadable={"123"},
        )
        assert got["123_1"].status == "COMPLETED"
        assert got["124"].status == "RUNNING"


def _rows(
    *rows: tuple[str, str],
) -> Callable[[list[str]], list[tuple[str, JobSnapshot]] | None]:
    return lambda _ids: [(rid, _snap(status, name="train")) for rid, status in rows]


class TestAccountingBehind:
    """#297: with a ``squeue`` answer that lists every unfinished job, an
    unfinished accounting answer for a job it did not list is a lagging
    accounting DB, answered ``UNKNOWN`` and reported in ``behind``."""

    @pytest.mark.parametrize("lagging", ["PENDING", "RUNNING", "SUSPENDED"])
    def test_unfinished_accounting_answer_is_unknown(self, lagging: str) -> None:
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["7", "8"],
            [("8", _snap("RUNNING"))],
            fetch_accounting=_rows(("7", lagging)),
            behind=behind,
        )
        assert got["7"].status == "UNKNOWN"
        assert got["7"].name == "train"
        assert got["8"].status == "RUNNING"
        assert behind == {"7"}

    def test_finished_accounting_answer_stands(self) -> None:
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["7"], [], fetch_accounting=_rows(("7", "COMPLETED")), behind=behind
        )
        assert got["7"].status == "COMPLETED"
        assert behind == set()

    def test_without_a_complete_queue_answer_accounting_stands(self) -> None:
        """``squeue`` failed: nothing says the job has ended."""
        got = resolve_queue_by_ids(["7"], [], fetch_accounting=_rows(("7", "RUNNING")))
        assert got["7"].status == "RUNNING"

    def test_probe_answer_is_the_controllers_and_stands(self) -> None:
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["7"],
            [],
            fetch_accounting=lambda _i: [],
            probe=lambda _j: _snap("PENDING"),
            behind=behind,
        )
        assert got["7"].status == "PENDING"
        assert behind == set()

    def test_parent_with_unfinished_tasks_only_in_accounting_is_unknown(
        self,
    ) -> None:
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["123"],
            [],
            fetch_accounting=_rows(("123_1", "COMPLETED"), ("123_[2-5]", "PENDING")),
            behind=behind,
        )
        assert got["123"].status == "UNKNOWN"
        assert behind == {"123"}

    def test_parent_whose_listed_tasks_are_finished_is_unknown(self) -> None:
        """A finished task row in ``squeue`` does not keep the array queued."""
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["123"],
            [("123_1", _snap("COMPLETED"))],
            fetch_accounting=_rows(("123_1", "COMPLETED"), ("123_2", "RUNNING")),
            behind=behind,
        )
        assert got["123"].status == "UNKNOWN"
        assert behind == {"123"}

    def test_parent_with_a_listed_unfinished_task_is_not_behind(self) -> None:
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["123"],
            [("123_2", _snap("RUNNING"))],
            fetch_accounting=_rows(("123_2", "PENDING")),
            behind=behind,
        )
        assert got["123"].status == "RUNNING"
        assert behind == set()

    def test_finished_parent_stands(self) -> None:
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["123"],
            [],
            fetch_accounting=_rows(("123_1", "COMPLETED"), ("123_2", "FAILED")),
            behind=behind,
        )
        assert got["123"].status == "FAILED"
        assert behind == set()

    def test_task_id_not_listed_itself_is_unknown(self) -> None:
        """A range row of the array is not the task's own row."""
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["123_4"],
            [("123_[5-6]", _snap("PENDING", is_array_range=True))],
            fetch_accounting=_rows(("123_4", "RUNNING")),
            behind=behind,
        )
        assert got["123_4"].status == "UNKNOWN"
        assert behind == {"123_4"}

    def test_unreadable_and_unknown_answers_are_not_behind(self) -> None:
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["123", "124"],
            [],
            fetch_accounting=_rows(("123_1", "RUNNING")),
            recorded_arrays={"124"},
            unreadable={"123"},
            behind=behind,
        )
        assert got["123"].status == "UNKNOWN"
        assert got["124"].status == "UNKNOWN"
        assert behind == set()

    def test_accounting_unavailable_is_not_behind(self) -> None:
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["123", "7"],
            [],
            fetch_accounting=_no_accounting,
            recorded_arrays={"123"},
            behind=behind,
        )
        assert got == {"123": JobSnapshot(status="UNKNOWN")}
        assert behind == set()


class TestHeterogeneousJob:
    """Review of #299: ``squeue`` / ``sacct`` print one row per component
    (``123+0``, ``123+1``) and none for the id sbatch printed (``123``);
    they are folded into it as an array's task rows are."""

    def test_running_components_are_running(self) -> None:
        got = resolve_queue_by_ids(
            ["123"],
            [("123+0", _snap("RUNNING")), ("123+1", _snap("RUNNING"))],
            fetch_accounting=lambda _i: pytest.fail("squeue answered"),
        )
        assert got["123"].status == "RUNNING"

    def test_pending_components_are_pending(self) -> None:
        got = resolve_queue_by_ids(
            ["123"],
            [("123+0", _snap("PENDING")), ("123+1", _snap("PENDING"))],
            fetch_accounting=_no_accounting,
        )
        assert got["123"].status == "PENDING"

    def test_ended_job_takes_the_most_severe_component_state(self) -> None:
        got = resolve_queue_by_ids(
            ["123"],
            [],
            fetch_accounting=_rows(("123+0", "COMPLETED"), ("123+1", "NODE_FAIL")),
        )
        assert got["123"].status == "NODE_FAIL"

    def test_lagging_accounting_is_behind(self) -> None:
        behind: set[str] = set()
        got = resolve_queue_by_ids(
            ["123"],
            [],
            fetch_accounting=_rows(("123+0", "COMPLETED"), ("123+1", "RUNNING")),
            behind=behind,
        )
        assert got["123"].status == "UNKNOWN"
        assert behind == {"123"}

    def test_another_jobs_components_do_not_count(self) -> None:
        got = resolve_queue_by_ids(
            ["12"],
            [("123+0", _snap("RUNNING"))],
            fetch_accounting=lambda _i: [("1234+0", _snap("FAILED"))],
        )
        assert got == {}
