"""Tests for srunx.slurm.state_query (``srunx history`` refresh, #257 / #285)."""

from __future__ import annotations

import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path

import pytest

from srunx.common.exceptions import SchedulerUnavailableError, TransportTimeoutError
from srunx.slurm.parsing import SQUEUE_STATUS_FORMAT

# 2025-12-06T05:46:40Z as epoch seconds (``SLURM_TIME_FORMAT=%s``).
START = 1765000000

Runner = Callable[[Sequence[str]], tuple[str, str, int]]


class FakeCluster:
    """Answers ``squeue`` and ``sacct`` argv like the runner of a cluster."""

    def __init__(
        self,
        *,
        squeue: str = "",
        sacct: str = "",
        squeue_rc: int = 0,
        squeue_err: str = "",
        sacct_rc: int = 0,
        sacct_err: str = "",
        sacct_raises: Exception | None = None,
    ) -> None:
        self.answers = {
            "squeue": (squeue, squeue_err, squeue_rc),
            "sacct": (sacct, sacct_err, sacct_rc),
        }
        self.sacct_raises = sacct_raises
        self.calls: list[list[str]] = []

    def __call__(self, argv: Sequence[str]) -> tuple[str, str, int]:
        argv = list(argv)
        self.calls.append(argv)
        command = self._command(argv)
        if command == "sacct" and self.sacct_raises is not None:
            raise self.sacct_raises
        return self.answers[command]

    @staticmethod
    def _command(argv: list[str]) -> str:
        found = [c for c in ("squeue", "sacct") if c in argv]
        assert len(found) == 1, argv
        return found[0]

    def commands(self) -> list[str]:
        return [self._command(c) for c in self.calls]

    def asked(self, command: str) -> list[str]:
        """The ``--jobs`` value of every call of *command*."""
        return [
            c[c.index("--jobs") + 1] for c in self.calls if self._command(c) == command
        ]


def _query(cluster: Runner, ids: list[str], **kwargs):
    from srunx.slurm.state_query import query_job_states

    return query_job_states(cluster, ids, **kwargs)


class TestQueueQueryArgv:
    def test_squeue_with_epoch_times_and_full_array_expressions(self) -> None:
        from srunx.slurm.accounting import STATE_QUERY_TIMEOUT
        from srunx.slurm.state_query import build_queue_query_argv

        argv = build_queue_query_argv(["10", "123_4"])

        assert argv[:2] == ["sh", "-c"]
        assert "command -v timeout" in argv[2]
        assert str(STATE_QUERY_TIMEOUT) in argv[2]
        env = argv[argv.index("env") + 1 : argv.index("squeue")]
        assert "SLURM_TIME_FORMAT=%s" in env
        # squeue otherwise cuts ``%i`` at 31 bytes (#284).
        assert "SLURM_BITSTR_LEN=0" in env
        assert argv[argv.index("--jobs") + 1] == "10,123_4"
        assert argv[argv.index("--format") + 1] == SQUEUE_STATUS_FORMAT
        assert "--noheader" in argv

    def test_inherited_squeue_and_sacct_variables_do_not_reach_the_command(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, real_subprocess: None
    ) -> None:
        """``SQUEUE_STATES=PENDING`` from a login profile would hide running
        tasks; ``SACCT_FEDERATION`` would add other clusters' rows."""
        from srunx.slurm.state_query import build_queue_query_argv

        fake = tmp_path / "squeue"
        fake.write_text("#!/bin/sh\nenv\n")
        fake.chmod(0o755)
        monkeypatch.setenv("PATH", f"{tmp_path}:/usr/bin:/bin")
        monkeypatch.setenv("SQUEUE_STATES", "PENDING")
        monkeypatch.setenv("SQUEUE_ARRAY", "1")
        monkeypatch.setenv("SACCT_FEDERATION", "1")
        monkeypatch.setenv("KEEP_ME", "1")
        # A value line that looks like a variable must not break the loop.
        monkeypatch.setenv("MULTILINE", "a\nSQUEUE_not-a-name=1\n*")

        done = subprocess.run(
            build_queue_query_argv(["10"]),
            capture_output=True,
            text=True,
            cwd=tmp_path,
        )
        assert done.returncode == 0, done.stderr
        out = done.stdout

        names = {line.split("=", 1)[0] for line in out.splitlines() if "=" in line}
        assert not {"SQUEUE_STATES", "SQUEUE_ARRAY", "SACCT_FEDERATION"} & names
        assert {
            "KEEP_ME",
            "MULTILINE",
            "SLURM_BITSTR_LEN",
            "SLURM_TIME_FORMAT",
        } <= names


class TestSqueueFirst:
    def test_listed_jobs_are_answered_by_squeue_and_sacct_is_not_asked(
        self,
    ) -> None:
        cluster = FakeCluster(
            squeue=(
                f"10|RUNNING|{START}|5:00|n1|None|train\n"
                "11|PENDING|N/A|0:00||Priority|eval\n"
            ),
            # A lagging accounting DB: must not be consulted for listed jobs.
            sacct="10|PENDING|Unknown|Unknown|00:00:00\n",
        )

        answer = _query(cluster, ["10", "11"])

        assert cluster.commands() == ["squeue"]
        assert answer.states["10"].status == "RUNNING"
        assert answer.states["11"].status == "PENDING"
        assert answer.queued == frozenset({"10", "11"})

    def test_running_row_has_utc_start_and_elapsed_so_far(self) -> None:
        cluster = FakeCluster(squeue=f"10|RUNNING|{START}|1:05:00|n1|None|train\n")

        snap = _query(cluster, ["10"]).states["10"]

        assert snap.started_at is not None
        assert snap.started_at.utcoffset() is not None
        assert int(snap.started_at.timestamp()) == START
        assert snap.duration_secs == 3900
        assert snap.completed_at is None

    @pytest.mark.parametrize(
        "waiting",
        [
            "PENDING",
            "REQUEUED",
            "REQUEUE_HOLD",
            "REQUEUE_FED",
            # Held until released (#298).
            "SPECIAL_EXIT",
            "RESV_DEL_HOLD",
        ],
    )
    def test_waiting_row_drops_the_expected_start_time(self, waiting: str) -> None:
        """squeue's ``%S`` of a waiting job is when it is expected to start."""
        cluster = FakeCluster(squeue=f"11|{waiting}|{START}|0:00||Resources|eval\n")

        snap = _query(cluster, ["11"]).states["11"]

        assert snap.status == waiting
        assert snap.started_at is None

    def test_completing_job_is_answered_by_squeue(self) -> None:
        """squeue's default filter lists COMPLETING (epilog still running)."""
        cluster = FakeCluster(squeue=f"10|COMPLETING|{START}|1:30|n1|None|train\n")

        answer = _query(cluster, ["10"])

        assert answer.states["10"].status == "COMPLETING"
        assert answer.queued == frozenset({"10"})
        assert cluster.commands() == ["squeue"]

    def test_ids_squeue_does_not_list_fall_back_to_sacct(self) -> None:
        cluster = FakeCluster(
            squeue=f"10|RUNNING|{START}|5:00|n1|None|train\n",
            sacct=f"11|COMPLETED|{START}|{START + 90}|00:01:30\n",
        )

        answer = _query(cluster, ["10", "11"])

        assert cluster.commands() == ["squeue", "sacct"]
        assert cluster.asked("sacct") == ["11"]
        done = answer.states["11"]
        assert done.status == "COMPLETED"
        assert done.completed_at is not None
        assert int(done.completed_at.timestamp()) == START + 90
        assert done.duration_secs == 90
        assert answer.queued == frozenset({"10"})
        assert answer.behind == frozenset()

    def test_finished_row_is_left_to_sacct(self) -> None:
        """squeue's default filter prints no finished job; should one appear
        anyway, it has no end time, so sacct answers it."""
        cluster = FakeCluster(
            squeue=f"10|COMPLETED|{START}|1:30|n1|None|train\n",
            sacct=f"10|COMPLETED|{START}|{START + 90}|00:01:30\n",
        )

        answer = _query(cluster, ["10"])

        assert cluster.asked("sacct") == ["10"]
        assert answer.states["10"].completed_at is not None
        assert answer.queued == frozenset()

    @pytest.mark.parametrize("lagging", ["PENDING", "RUNNING"])
    def test_unfinished_in_sacct_but_gone_from_squeue_means_sacct_is_behind(
        self, lagging: str
    ) -> None:
        """squeue lists every pending / running job, so only a lagging
        accounting DB can call a job it does not list unfinished."""
        cluster = FakeCluster(
            squeue=f"10|RUNNING|{START}|5:00|n1|None|train\n",
            sacct=f"11|{lagging}|{START}|Unknown|00:01:00\n",
        )

        answer = _query(cluster, ["10", "11"])

        assert "11" not in answer.states
        assert answer.behind == frozenset({"11"})
        assert answer.states["10"].status == "RUNNING"

    def test_array_parent_unfinished_only_in_sacct_is_behind(self) -> None:
        cluster = FakeCluster(
            sacct=(
                f"50_1|COMPLETED|{START}|{START + 10}|00:00:10\n"
                "50_[2-5]|PENDING|Unknown|Unknown|00:00:00\n"
            )
        )

        answer = _query(cluster, ["50"])

        assert answer.states == {}
        assert answer.behind == frozenset({"50"})

    def test_single_unknown_id_is_an_answer_not_a_failure(self) -> None:
        """A single id squeue no longer has makes it exit 1, ``Invalid job id``."""
        cluster = FakeCluster(
            squeue_rc=1,
            squeue_err="slurm_load_jobs error: Invalid job id specified\n",
            sacct=f"10|FAILED|{START}|{START + 5}|00:00:05\n",
        )

        answer = _query(cluster, ["10"])

        assert answer.states["10"].status == "FAILED"
        assert answer.queued == frozenset()

    def test_invalid_job_id_with_several_ids_is_a_failure(self) -> None:
        """With 2+ ids squeue omits unknown ids and exits 0; an ``Invalid job
        id`` error then is not the "not in the queue" answer."""
        cluster = FakeCluster(
            squeue_rc=1,
            squeue_err="slurm_load_jobs error: Invalid job id specified\n",
        )

        with pytest.raises(SchedulerUnavailableError) as exc:
            _query(cluster, ["10", "11"])

        assert "Invalid job id" in exc.value.detail
        assert cluster.commands() == ["squeue"]

    def test_not_listed_anywhere_is_absent(self) -> None:
        answer = _query(FakeCluster(), ["10"])
        assert answer.states == {}
        assert answer.behind == frozenset()

    @pytest.mark.parametrize(
        ("rc", "stderr"),
        [
            (1, "slurm_load_jobs error: Unable to contact slurm controller"),
            (124, ""),
            (127, "squeue: command not found"),
        ],
    )
    def test_squeue_failure_raises_unavailable_without_asking_sacct(
        self, rc: int, stderr: str
    ) -> None:
        cluster = FakeCluster(
            squeue_rc=rc,
            squeue_err=stderr,
            sacct="10|PENDING|Unknown|Unknown|00:00:00\n",
        )

        with pytest.raises(SchedulerUnavailableError) as exc:
            _query(cluster, ["10"])

        assert "squeue" in str(exc.value)
        assert (stderr or f"exit {rc}") in exc.value.detail
        assert cluster.commands() == ["squeue"]

    def test_runner_exception_during_squeue_propagates(self) -> None:
        def run(argv: Sequence[str]) -> tuple[str, str, int]:
            raise TransportTimeoutError("SSH command timed out after 60 s")

        with pytest.raises(TransportTimeoutError):
            _query(run, ["10"])

    def test_sacct_failure_keeps_squeue_answers(self) -> None:
        cluster = FakeCluster(
            squeue=f"10|RUNNING|{START}|5:00|n1|None|train\n",
            sacct_rc=1,
            sacct_err="slurmdbd: connection refused",
        )

        answer = _query(cluster, ["10", "11", "50"], recorded_arrays={"50"})

        assert answer.states["10"].status == "RUNNING"
        assert set(answer.states) == {"10"}
        assert answer.unavailable == frozenset({"11", "50"})
        assert isinstance(answer.accounting_error, SchedulerUnavailableError)
        assert "connection refused" in answer.accounting_error.detail

    def test_transport_error_during_sacct_keeps_squeue_answers(self) -> None:
        cluster = FakeCluster(
            squeue=f"10|RUNNING|{START}|5:00|n1|None|train\n",
            sacct_raises=TransportTimeoutError("SSH command timed out after 60 s"),
        )

        answer = _query(cluster, ["10", "11"])

        assert set(answer.states) == {"10"}
        assert answer.unavailable == frozenset({"11"})
        assert isinstance(answer.accounting_error, TransportTimeoutError)

    def test_no_ids_makes_no_call(self) -> None:
        cluster = FakeCluster()
        assert _query(cluster, []).states == {}
        assert cluster.calls == []

    def test_large_batches_are_chunked(self) -> None:
        from srunx.slurm.accounting import STATE_QUERY_CHUNK

        cluster = FakeCluster()
        _query(cluster, [str(i) for i in range(1, STATE_QUERY_CHUNK + 2)])
        assert cluster.commands() == ["squeue", "squeue", "sacct", "sacct"]


class TestArraysThroughTheSharedResolver:
    def test_parent_with_a_running_task_is_answered_by_squeue(self) -> None:
        cluster = FakeCluster(
            squeue=(
                f"50_1|RUNNING|{START}|5:00|n1|None|arr\n"
                "50_[2-5]|PENDING|N/A|0:00||JobArrayTaskLimit|arr\n"
            )
        )

        answer = _query(cluster, ["50"])

        assert answer.states["50"].status == "RUNNING"
        assert answer.queued == frozenset({"50"})
        assert cluster.commands() == ["squeue"]

    def test_parent_with_only_a_pending_range_is_pending(self) -> None:
        cluster = FakeCluster(squeue="50_[1-5]|PENDING|N/A|0:00||Priority|arr\n")
        assert _query(cluster, ["50"]).states["50"].status == "PENDING"

    def test_parent_whose_tasks_left_the_queue_is_folded_from_sacct(self) -> None:
        cluster = FakeCluster(
            sacct=(
                f"50_1|COMPLETED|{START}|{START + 10}|00:00:10\n"
                f"50_2|FAILED|{START}|{START + 20}|00:00:20\n"
            ),
        )

        answer = _query(cluster, ["50"])

        assert answer.states["50"].status == "FAILED"
        # First task start to last task end.
        assert answer.states["50"].duration_secs == 20
        assert answer.queued == frozenset()

    def test_task_id_is_answered_by_its_own_squeue_row(self) -> None:
        cluster = FakeCluster(squeue=f"50_1|RUNNING|{START}|5:00|n1|None|arr\n")
        answer = _query(cluster, ["50_1"])
        assert answer.states["50_1"].status == "RUNNING"
        assert answer.queued == frozenset({"50_1"})

    def test_task_id_is_not_answered_by_a_range_row(self) -> None:
        cluster = FakeCluster(
            squeue="50_[2-5]|PENDING|N/A|0:00||Priority|arr\n",
            sacct="50_[2-5]|PENDING|Unknown|Unknown|00:00:00\n",
        )
        answer = _query(cluster, ["50_3"])
        assert cluster.asked("sacct") == ["50_3"]
        assert answer.states == {}
        assert answer.behind == frozenset()

    def test_cut_off_squeue_row_makes_the_parent_unknown(self) -> None:
        """A row the parser cannot read must not be ignored (fail closed)."""
        cut = "50_[2-3,5,7,9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,41,4"
        cluster = FakeCluster(
            squeue=(
                f"50_1|RUNNING|{START}|0:10|n1|None|arr\n"
                f"{cut}|PENDING|N/A|0:00||Priority|arr\n"
            ),
        )
        assert _query(cluster, ["50"]).states["50"].status == "UNKNOWN"

    def test_cut_off_sacct_row_makes_the_parent_unknown(self) -> None:
        cut = "123_[5-9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,41,4"
        cluster = FakeCluster(
            sacct=(
                f"123_1|COMPLETED|{START}|{START + 10}|00:00:10\n"
                f"{cut}|PENDING|Unknown|Unknown|00:00:00\n"
            )
        )
        answer = _query(cluster, ["123"])
        assert answer.states["123"].status == "UNKNOWN"
        assert answer.behind == frozenset()

    def test_unparsable_row_of_another_job_does_not_taint(self) -> None:
        cluster = FakeCluster(
            sacct=(
                f"10|COMPLETED|{START}|{START + 10}|00:00:10\n"
                "123_[5-9,11,13,1|PENDING|Unknown|Unknown|00:00:00\n"
            )
        )
        answer = _query(cluster, ["10", "123"])
        assert answer.states["10"].status == "COMPLETED"
        assert answer.states["123"].status == "UNKNOWN"

    def test_recorded_array_listed_nowhere_is_unknown(self) -> None:
        answer = _query(FakeCluster(), ["123"], recorded_arrays={"123"})
        assert answer.states["123"].status == "UNKNOWN"
