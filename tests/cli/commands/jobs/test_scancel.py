"""Tests for ``srunx scancel``.

Fake ``cancel_many`` answers use real ``scancel -v`` stderr lines (see
``tests/slurm/test_scancel.py``).
"""

from __future__ import annotations

from collections.abc import Sequence
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from srunx.cli.main import app
from srunx.common.exceptions import TransportConnectionError
from srunx.slurm.scancel import ScancelResult, classify_scancel
from srunx.transport.registry import TransportHandle

INVALID = "Invalid job id specified"
DONE = "Job/step already completing or completed"


def _term(job_id: str) -> str:
    return f"scancel: Terminating job {job_id}\n"


def _err(job_id: str, reason: str) -> str:
    return f"scancel: error: Kill job error on job id {job_id}: {reason}\n"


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


def _answering(
    returncode: int = 0, stderr: str | None = None, *, completed: bool = True
) -> MagicMock:
    """A ``job_ops`` whose ``cancel_many`` answers like ``scancel -v`` would.

    ``stderr=None`` confirms every requested id with a ``Terminating`` line;
    ``completed=False`` is a scancel that did not run to completion.
    """
    job_ops = MagicMock()

    def cancel_many(
        job_ids: Sequence[str], *, name: str | None = None, state: str | None = None
    ) -> ScancelResult:
        ids = list(job_ids)
        text = "".join(_term(j) for j in ids) if stderr is None else stderr
        outcomes = classify_scancel(ids, returncode, text, completed=completed)
        return ScancelResult(outcomes, returncode, text, completed=completed)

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


def _assert_one_line_usage_error(result) -> None:
    assert result.exit_code == 2, result.output
    lines = [line for line in result.stderr.splitlines() if line.strip()]
    assert len(lines) == 1, result.stderr
    assert lines[0].startswith("Error: ")


class TestStringJobIds:
    def test_scancel_passes_array_task_id(self) -> None:
        job_ops = _answering()
        with _ssh(("dgx", job_ops)):
            result = _invoke("123_4", "--cluster", "dgx")
        assert result.exit_code == 0, result.output
        job_ops.cancel_many.assert_called_once_with(["123_4"])

    def test_malformed_id_exits_2(self) -> None:
        _assert_one_line_usage_error(_invoke("12a"))

    def test_squeue_only_range_form_exits_2(self) -> None:
        _assert_one_line_usage_error(_invoke("--cluster", "dgx", "123_[1-9:2]"))

    @pytest.mark.parametrize(
        "bad",
        ["0", "123_[3-1]", "123_[1--3]", "123_[1,,2]", "4294967419", "123_4294967419"],
    )
    def test_ids_slurm_would_reject_cancel_nothing_anywhere(self, bad: str) -> None:
        _record("20", "ssh:dgx")
        _record("21", "ssh:foo")
        dgx, foo = _answering(), _answering()
        with _ssh(("dgx", dgx), ("foo", foo)):
            result = _invoke("20", "21", bad)
        _assert_one_line_usage_error(result)
        dgx.cancel_many.assert_not_called()
        foo.cancel_many.assert_not_called()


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

    def test_unknown_and_finished_ids_fail_even_when_scancel_exits_0(self) -> None:
        stderr = (
            _term("1")
            + _term("2")
            + _term("3_4")
            + _err("2", INVALID)
            + _err("3_4", DONE)
        )
        with _ssh(("dgx", _answering(0, stderr))):
            result = _invoke("--cluster", "dgx", "1", "2", "3_4")
        assert result.exit_code == 1
        assert "Job 1 cancelled" in result.stdout
        assert "Job 2 not found" in result.stderr
        assert f"Job 3_4 not cancelled: {DONE}" in result.stderr

    def test_unfinished_scancel_confirms_nothing(self) -> None:
        answer = _answering(137, _term("1") + _term("2"), completed=False)
        with _ssh(("dgx", answer)):
            result = _invoke("--cluster", "dgx", "1", "2")
        assert result.exit_code == 1
        assert "cancelled successfully" not in result.stdout
        assert "Job 1 may not be cancelled: scancel did not finish (137)" in (
            result.stderr
        )

    def test_one_refused_id_leaves_the_others_cancelled(self) -> None:
        stderr = _term("1") + _term("2") + _err("2", "Access/permission denied")
        with _ssh(("dgx", _answering(210, stderr))):
            result = _invoke("--cluster", "dgx", "1", "2")
        assert result.exit_code == 1
        assert "Job 1 cancelled successfully" in result.stdout
        assert "Job 2 not cancelled: Access/permission denied" in result.stderr

    def test_unconfirmed_id_fails(self) -> None:
        with _ssh(("dgx", _answering(0, _term("1")))):
            result = _invoke("--cluster", "dgx", "1", "2")
        assert result.exit_code == 1
        assert "Job 1 cancelled" in result.stdout
        assert "Job 2 may not be cancelled: scancel did not confirm" in result.stderr

    def test_malformed_id_cancels_nothing(self) -> None:
        job_ops = _answering()
        with _ssh(("dgx", job_ops)):
            result = _invoke("--cluster", "dgx", "1", "2;rm")
        _assert_one_line_usage_error(result)
        job_ops.cancel_many.assert_not_called()

    def test_no_ids_and_no_filters_is_a_usage_error(self) -> None:
        result = _invoke("--cluster", "dgx")
        _assert_one_line_usage_error(result)
        assert "Missing argument" in result.stderr

    def test_transport_error_fails_the_ids_with_exit_1(self) -> None:
        job_ops = MagicMock()
        job_ops.cancel_many.side_effect = TransportConnectionError("unreachable")
        with _ssh(("dgx", job_ops)):
            result = _invoke("--cluster", "dgx", "1", "2")
        assert result.exit_code == 1
        assert "Job 1 may not be cancelled: unreachable" in result.stderr
        assert "Job 2 may not be cancelled: unreachable" in result.stderr

    def test_several_slurm_clusters_exit_1_with_one_line(self) -> None:
        """SLURM_CLUSTERS listing several clusters: scancel never ran."""
        from srunx.common.exceptions import AmbiguousClustersError

        job_ops = MagicMock()
        job_ops.cancel_many.side_effect = AmbiguousClustersError()
        with _ssh(("dgx", job_ops)):
            result = _invoke("-Q", "--cluster", "dgx", "1", "2")
        assert result.exit_code == 1
        lines = [line for line in result.stderr.splitlines() if line.strip()]
        assert len(lines) == 1, result.stderr
        assert "SLURM_CLUSTERS" in lines[0]
        assert "1" in lines[0] and "2" in lines[0]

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

    def test_array_forms_resolve_through_the_recorded_parent(self) -> None:
        _record("800", "ssh:dgx")
        dgx = _answering()
        with _ssh(("dgx", dgx)):
            result = _invoke("800_4", "800_[1-3]", "800")
        assert result.exit_code == 0, result.output
        dgx.cancel_many.assert_called_once_with(["800_4", "800_[1-3]", "800"])
        assert "via job history" in result.stderr

    def test_one_unreachable_cluster_does_not_stop_the_others(self) -> None:
        _record("10", "ssh:dgx")
        _record("11", "ssh:foo")
        dgx = MagicMock()
        dgx.cancel_many.side_effect = TransportConnectionError("down")
        foo = _answering()
        with _ssh(("dgx", dgx), ("foo", foo)):
            result = _invoke("10", "11")
        assert result.exit_code == 1
        assert "Job 10 may not be cancelled: down" in result.stderr
        assert "Job 11 cancelled" in result.stdout

    def test_unresolved_ids_cancel_nothing_and_are_all_named(self) -> None:
        _record("10", "ssh:dgx")
        _record("13", "ssh:dgx")
        _record("13", "ssh:foo")
        dgx = _answering()
        with _ssh(("dgx", dgx)):
            result = _invoke("10", "11", "13")
        _assert_one_line_usage_error(result)
        dgx.cancel_many.assert_not_called()
        assert "11 is not in srunx history" in result.stderr
        assert "13 exists on several clusters" in result.stderr


class TestFilters:
    def test_name_and_state_go_to_scancel_on_the_named_cluster(self) -> None:
        with patch("srunx.slurm.local.Slurm") as slurm_cls:
            slurm_cls.return_value = _answering(0, _term("41") + _term("42"))
            result = _invoke("--cluster", "local", "--name", "train", "-t", "pending")
        assert result.exit_code == 0, result.output
        slurm_cls.return_value.cancel_many.assert_called_once_with(
            [], name="train", state="PENDING"
        )
        assert "Cancelled 2 of your jobs or array ranges: 41, 42" in result.stdout

    def test_short_name_flag_on_ssh_cluster(self) -> None:
        job_ops = _answering(0, _term("7"))
        with _ssh(("dgx", job_ops)):
            result = _invoke("-n", "train", "--cluster", "dgx")
        assert result.exit_code == 0, result.output
        job_ops.cancel_many.assert_called_once_with([], name="train", state=None)

    def test_nothing_matched(self) -> None:
        stderr = (
            "scancel: error: No active jobs match ALL job filters, including: "
            "job_name=train user_name=1000\n"
        )
        with _ssh(("dgx", _answering(0, stderr))):
            result = _invoke("-n", "train", "--cluster", "dgx")
        assert result.exit_code == 0, result.output
        assert "No job of yours matched --name=train" in result.stdout

    def test_kill_errors_exit_1(self) -> None:
        stderr = _term("7") + _term("8") + _err("8", DONE)
        with _ssh(("dgx", _answering(0, stderr))):
            result = _invoke("--state", "RUNNING", "--cluster", "dgx")
        assert result.exit_code == 1
        assert "Cancelled 1 of your jobs or array ranges: 7" in result.stdout
        assert f"Job 8 not cancelled: {DONE}" in result.stderr

    def test_unfinished_filter_run_claims_nothing(self) -> None:
        answer = _answering(124, _term("7") + _term("8"), completed=False)
        with _ssh(("dgx", answer)):
            result = _invoke("-n", "train", "--cluster", "dgx")
        assert result.exit_code == 1
        assert "Cancelled" not in result.stdout
        assert "scancel did not finish (124)" in result.stderr
        assert "7, 8 may not be cancelled" in result.stderr

    def test_filter_run_with_an_errno_exit_still_reports_its_cancels(self) -> None:
        stderr = _term("7") + _term("8") + _err("8", "Access/permission denied")
        with _ssh(("dgx", _answering(210, stderr))):
            result = _invoke("-n", "train", "--cluster", "dgx")
        assert result.exit_code == 1
        assert "Cancelled 1 of your jobs or array ranges: 7" in result.stdout
        assert "Job 8 not cancelled: Access/permission denied" in result.stderr

    def test_scancel_that_did_not_run_exits_1_with_one_line(self) -> None:
        """#300: a read-only SCANCEL_* variable on the cluster stopped the
        command before scancel; the reason is the one line printed."""
        reason = "scancel did not run: SCANCEL_STATE is read-only"
        job_ops = MagicMock()
        job_ops.cancel_many.return_value = ScancelResult(
            [], 1, "srunx-unset-failed=SCANCEL_STATE\n", completed=False, not_run=reason
        )
        with _ssh(("dgx", job_ops)):
            result = _invoke("-Q", "-n", "train", "--cluster", "dgx")
        assert result.exit_code == 1
        lines = [line for line in result.stderr.splitlines() if line.strip()]
        assert lines == [f"Error: {reason}"]
        assert "Cancelled" not in result.stdout

    def test_scancel_failure_exits_1_with_its_message(self) -> None:
        stderr = "scancel: error: Unable to contact slurm controller\n"
        with _ssh(("dgx", _answering(1, stderr))):
            result = _invoke("--state", "RUNNING", "--cluster", "dgx")
        assert result.exit_code == 1
        assert "Unable to contact slurm controller" in result.stderr

    def test_several_slurm_clusters_exit_1_with_one_line(self) -> None:
        from srunx.common.exceptions import AmbiguousClustersError

        job_ops = MagicMock()
        job_ops.cancel_many.side_effect = AmbiguousClustersError()
        with _ssh(("dgx", job_ops)):
            result = _invoke("-Q", "-n", "train", "--cluster", "dgx")
        assert result.exit_code == 1
        lines = [line for line in result.stderr.splitlines() if line.strip()]
        assert len(lines) == 1, result.stderr
        assert lines[0].startswith("Error: ") and "SLURM_CLUSTERS" in lines[0]

    @pytest.mark.parametrize("env_cluster", [None, "dgx"])
    def test_filters_need_an_explicit_cluster(self, monkeypatch, env_cluster) -> None:
        if env_cluster:
            monkeypatch.setenv("SRUNX_CLUSTER", env_cluster)
        with patch("srunx.slurm.local.Slurm") as slurm_cls:
            result = _invoke("--name", "train")
        _assert_one_line_usage_error(result)
        assert "--cluster" in result.stderr
        slurm_cls.return_value.cancel_many.assert_not_called()

    def test_filters_with_ids_are_refused(self) -> None:
        job_ops = _answering()
        with _ssh(("dgx", job_ops)):
            result = _invoke("--cluster", "dgx", "--name", "train", "1")
        _assert_one_line_usage_error(result)
        job_ops.cancel_many.assert_not_called()

    @pytest.mark.parametrize("state", ["COMPLETED", "bogus"])
    def test_bad_state_exits_2(self, state: str) -> None:
        _assert_one_line_usage_error(_invoke("--state", state, "--cluster", "dgx"))

    def test_name_with_a_newline_cannot_inject_a_terminating_line(self) -> None:
        job_ops = _answering()
        with _ssh(("dgx", job_ops)):
            result = _invoke(
                "--cluster", "dgx", "--name", "x\nscancel: Terminating job 999\n"
            )
        _assert_one_line_usage_error(result)
        job_ops.cancel_many.assert_not_called()

    def test_empty_name_exits_2(self) -> None:
        _assert_one_line_usage_error(_invoke("--name", "", "--cluster", "dgx"))
