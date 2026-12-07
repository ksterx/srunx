"""Tests for ``srunx scancel``."""

from __future__ import annotations

from collections.abc import Sequence
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from srunx.cli.main import app
from srunx.common.exceptions import TransportConnectionError
from srunx.slurm.scancel import ScancelResult, classify_scancel
from srunx.transport.registry import TransportHandle


def _handle(job_ops: MagicMock, name: str = "dgx") -> TransportHandle:
    return TransportHandle(
        scheduler_key=f"ssh:{name}",
        profile_name=name,
        transport_type="ssh",
        job_ops=job_ops,
        queue_client=job_ops,
        executor_factory=MagicMock(),
        submission_context=None,
    )


def _answering(returncode: int = 0, stderr: str = "") -> MagicMock:
    """A ``job_ops`` whose ``cancel_many`` answers like scancel would."""
    job_ops = MagicMock()

    def cancel_many(
        job_ids: Sequence[str], *, name: str | None = None, state: str | None = None
    ) -> ScancelResult:
        ids = list(job_ids)
        return ScancelResult(
            classify_scancel(ids, returncode, stderr), returncode, stderr
        )

    job_ops.cancel_many.side_effect = cancel_many
    return job_ops


def _ssh(*clusters: tuple[str, MagicMock]):
    by_name = dict(clusters)
    return patch(
        "srunx.transport.registry._build_ssh_handle",
        side_effect=lambda name, **_kw: (_handle(by_name[name], name), None),
    )


def _record(job_id: str, scheduler_key: str) -> None:
    from srunx.observability.storage.connection import initialized_connection

    transport = "local" if scheduler_key == "local" else "ssh"
    profile = None if transport == "local" else scheduler_key[4:]
    with initialized_connection() as conn:
        conn.execute(
            "INSERT INTO jobs (job_id, name, status, submitted_at, "
            "transport_type, profile_name, scheduler_key, submission_source) "
            "VALUES (?, 'j', 'PENDING', '2026-01-01T00:00:00Z', ?, ?, ?, 'cli')",
            (job_id, transport, profile, scheduler_key),
        )
        conn.commit()


def _invoke(*args: str):
    return CliRunner().invoke(app, ["scancel", *args])


class TestStringJobIds:
    def test_scancel_passes_array_task_id(self) -> None:
        job_ops = _answering()
        with _ssh(("dgx", job_ops)):
            result = _invoke("123_4", "--cluster", "dgx")
        assert result.exit_code == 0, result.output
        job_ops.cancel_many.assert_called_once_with(["123_4"])

    def test_malformed_id_exits_2(self) -> None:
        result = _invoke("12a")
        assert result.exit_code == 2


class TestMultipleIds:
    def test_one_scancel_for_every_id(self) -> None:
        job_ops = _answering()
        with _ssh(("dgx", job_ops)):
            result = _invoke("--cluster", "dgx", "55161", "55162", "123_[1-3]", "7")
        assert result.exit_code == 0, result.output
        job_ops.cancel_many.assert_called_once_with(
            ["55161", "55162", "123_[1-3]", "7"]
        )
        for job_id in ("55161", "55162", "123_[1-3]", "7"):
            assert f"Job {job_id} cancelled" in result.stdout

    def test_duplicate_ids_are_sent_once(self) -> None:
        job_ops = _answering()
        with _ssh(("dgx", job_ops)):
            result = _invoke("--cluster", "dgx", "5", "6", "5")
        assert result.exit_code == 0, result.output
        job_ops.cancel_many.assert_called_once_with(["5", "6"])

    def test_reports_each_failure_and_exits_1(self) -> None:
        stderr = (
            "scancel: error: Kill job error on job id 2: Invalid job id specified\n"
            "scancel: error: Kill job error on job id 3: "
            "Job/step already completing or completed\n"
        )
        with _ssh(("dgx", _answering(1, stderr))):
            result = _invoke("--cluster", "dgx", "1", "2", "3")
        assert result.exit_code == 1
        assert "Job 1 cancelled" in result.stdout
        assert "Job 2 not found" in result.stderr
        assert "Job 3 not cancelled: Job/step already completing" in result.stderr

    def test_malformed_id_cancels_nothing(self) -> None:
        job_ops = _answering()
        with _ssh(("dgx", job_ops)):
            result = _invoke("--cluster", "dgx", "1", "2;rm")
        assert result.exit_code == 2
        job_ops.cancel_many.assert_not_called()

    def test_no_ids_and_no_filters_is_a_usage_error(self) -> None:
        result = _invoke("--cluster", "dgx")
        assert result.exit_code == 2
        assert "Missing argument" in result.stderr

    def test_transport_error_fails_the_ids_with_exit_1(self) -> None:
        job_ops = MagicMock()
        job_ops.cancel_many.side_effect = TransportConnectionError("unreachable")
        with _ssh(("dgx", job_ops)):
            result = _invoke("--cluster", "dgx", "1", "2")
        assert result.exit_code == 1
        assert "Error cancelling job 1: unreachable" in result.stderr
        assert "Error cancelling job 2: unreachable" in result.stderr

    def test_local_cluster_goes_through_slurm(self) -> None:
        with patch("srunx.slurm.local.Slurm") as slurm_cls:
            slurm_cls.return_value = _answering()
            result = _invoke("--cluster", "local", "1", "2_3")
        assert result.exit_code == 0, result.output
        slurm_cls.return_value.cancel_many.assert_called_once_with(["1", "2_3"])


class TestClusterFromHistory:
    def test_ids_are_grouped_per_cluster(self) -> None:
        _record("10", "ssh:dgx")
        _record("11", "ssh:foo")
        _record("12", "ssh:dgx")
        dgx, foo = _answering(), _answering()
        with _ssh(("dgx", dgx), ("foo", foo)):
            result = _invoke("10", "11", "12")
        assert result.exit_code == 0, result.output
        dgx.cancel_many.assert_called_once_with(["10", "12"])
        foo.cancel_many.assert_called_once_with(["11"])
        assert result.stderr.count("via job history") == 2

    def test_one_unreachable_cluster_does_not_stop_the_others(self) -> None:
        _record("10", "ssh:dgx")
        _record("11", "ssh:foo")
        dgx = MagicMock()
        dgx.cancel_many.side_effect = TransportConnectionError("down")
        foo = _answering()
        with _ssh(("dgx", dgx), ("foo", foo)):
            result = _invoke("10", "11")
        assert result.exit_code == 1
        assert "Error cancelling job 10: down" in result.stderr
        assert "Job 11 cancelled" in result.stdout

    def test_unresolved_ids_cancel_nothing_and_are_all_named(self) -> None:
        _record("10", "ssh:dgx")
        _record("13", "ssh:dgx")
        _record("13", "ssh:foo")
        dgx = _answering()
        with _ssh(("dgx", dgx)):
            result = _invoke("10", "11", "13")
        assert result.exit_code == 2
        dgx.cancel_many.assert_not_called()
        flat = " ".join(result.stderr.split())
        assert "11 is not in srunx history" in flat
        assert "13 exists on several clusters" in flat


class TestFilters:
    def test_name_and_state_go_to_native_scancel(self) -> None:
        with patch("srunx.slurm.local.Slurm") as slurm_cls:
            slurm_cls.return_value = _answering()
            result = _invoke("--name", "train", "-t", "pending")
        assert result.exit_code == 0, result.output
        slurm_cls.return_value.cancel_many.assert_called_once_with(
            [], name="train", state="PENDING"
        )

    def test_short_name_flag_on_explicit_cluster(self) -> None:
        job_ops = _answering()
        with _ssh(("dgx", job_ops)):
            result = _invoke("-n", "train", "--cluster", "dgx")
        assert result.exit_code == 0, result.output
        job_ops.cancel_many.assert_called_once_with([], name="train", state=None)

    def test_scancel_failure_exits_1_with_its_message(self) -> None:
        stderr = "scancel: error: Unable to contact slurm controller\n"
        with _ssh(("dgx", _answering(1, stderr))):
            result = _invoke("--state", "RUNNING", "--cluster", "dgx")
        assert result.exit_code == 1
        assert "Unable to contact slurm controller" in result.stderr

    def test_filters_with_ids_are_refused(self) -> None:
        job_ops = _answering()
        with _ssh(("dgx", job_ops)):
            result = _invoke("--cluster", "dgx", "--name", "train", "1")
        assert result.exit_code == 2
        job_ops.cancel_many.assert_not_called()

    @pytest.mark.parametrize("state", ["COMPLETED", "bogus"])
    def test_bad_state_exits_2(self, state: str) -> None:
        result = _invoke("--state", state, "--cluster", "dgx")
        assert result.exit_code == 2

    def test_empty_name_exits_2(self) -> None:
        result = _invoke("--name", "", "--cluster", "dgx")
        assert result.exit_code == 2
