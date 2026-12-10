"""Tests for srunx.mcp.tools.history (job_history, sacct)."""

from __future__ import annotations

import subprocess
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import pytest

from srunx.mcp.tools.history import job_history, sacct
from srunx.slurm.accounting import SacctRow


def _fake_transport(rt):
    @contextmanager
    def _cm(cluster, **kwargs):
        yield rt

    return _cm


def _rt(kind: str = "ssh") -> MagicMock:
    rt = MagicMock()
    rt.transport_type = kind
    return rt


def _row(job_id: str, name: str = "j") -> SacctRow:
    return SacctRow(
        job_id=job_id,
        job_name=name,
        user="alice",
        partition="gpu",
        account=None,
        state="COMPLETED",
        exit_code="0:0",
        elapsed="00:01:00",
        submit=None,
        start=None,
        end=None,
        alloc_cpus=1,
        alloc_tres=None,
    )


class TestJobHistory:
    def test_requires_explicit_cluster(self):
        for bad in (None, ""):
            result = job_history(cluster=bad)
            assert result["success"] is False
            assert result["error_code"] == "usage_error"

    def test_scoped_by_scheduler_key_and_string_ids(self):
        rows = [{"job_id": "123_4", "job_name": "a"}]
        with (
            patch(
                "srunx.mcp.tools.history.peek_scheduler_key", return_value="ssh:c"
            ) as peek,
            patch(
                "srunx.mcp.tools.history.list_recent_jobs", return_value=rows
            ) as lister,
        ):
            result = job_history(cluster="c", limit=5, job_ids=["123_4"], refresh=False)
        assert peek.call_args.kwargs["cluster"] == "c"
        assert peek.call_args.kwargs["policy"].allow_implicit is False
        lister.assert_called_once_with(
            limit=5, job_ids=["123_4"], scheduler_key="ssh:c"
        )
        assert result["success"] is True
        assert result["scheduler_key"] == "ssh:c"
        assert result["count"] == 1
        assert result["jobs"] == [{**rows[0], "state_source": "history"}]
        assert result["refreshed"] is False

    def test_rejects_malformed_job_id(self):
        with patch("srunx.mcp.tools.history.peek_scheduler_key", return_value="local"):
            result = job_history(cluster="local", job_ids=["12a"])
        assert result["success"] is False
        assert result["error_code"] == "usage_error"

    def test_limit_must_be_positive(self):
        result = job_history(cluster="local", limit=0)
        assert result["error_code"] == "usage_error"


class TestJobHistoryRefresh:
    """``job_history`` refreshes only from the explicit cluster (#257)."""

    @staticmethod
    def _rows():
        return [
            {"job_id": "1", "status": "PENDING", "scheduler_key": "ssh:c"},
            {"job_id": "2", "status": "COMPLETED", "scheduler_key": "ssh:c"},
        ]

    def test_refreshes_non_terminal_rows_on_the_given_cluster(self):
        from srunx.slurm.protocols import JobSnapshot
        from srunx.slurm.state_query import JobStates

        rt = _rt("ssh")
        seen: list[str] = []

        @contextmanager
        def transport(cluster, **kwargs):
            seen.append(cluster)
            yield rt

        with (
            patch("srunx.mcp.tools.history.peek_scheduler_key", return_value="ssh:c"),
            patch(
                "srunx.mcp.tools.history.list_recent_jobs", return_value=self._rows()
            ),
            patch("srunx.mcp.tools.history.mcp_transport", transport),
            patch(
                "srunx.mcp.tools.history.query_states_via_transport",
                return_value=JobStates(
                    {"1": JobSnapshot(status="RUNNING")}, queued=frozenset({"1"})
                ),
            ) as query,
            patch("srunx.observability.history_refresh.record_refreshed_states"),
        ):
            result = job_history(cluster="c")

        assert result["success"] is True
        assert seen == ["c"]
        query.assert_called_once_with(rt, ["1"])
        jobs = {j["job_id"]: j for j in result["jobs"]}
        assert (jobs["1"]["status"], jobs["1"]["state_source"]) == (
            "RUNNING",
            "squeue",
        )
        assert jobs["2"]["state_source"] == "history"
        assert result["warnings"] == []

    def test_unreachable_cluster_is_unknown_not_an_error(self):
        @contextmanager
        def transport(cluster, **kwargs):
            raise RuntimeError("ssh connect failed")
            yield  # pragma: no cover

        with (
            patch("srunx.mcp.tools.history.peek_scheduler_key", return_value="ssh:c"),
            patch(
                "srunx.mcp.tools.history.list_recent_jobs", return_value=self._rows()
            ),
            patch("srunx.mcp.tools.history.mcp_transport", transport),
        ):
            result = job_history(cluster="c")

        assert result["success"] is True
        jobs = {j["job_id"]: j for j in result["jobs"]}
        assert jobs["1"]["status"] == "UNKNOWN"
        assert jobs["1"]["state_source"] == "unavailable"
        assert len(result["warnings"]) == 1
        assert "ssh connect failed" in result["warnings"][0]

    def test_refresh_false_contacts_nothing(self):
        with (
            patch("srunx.mcp.tools.history.peek_scheduler_key", return_value="ssh:c"),
            patch(
                "srunx.mcp.tools.history.list_recent_jobs", return_value=self._rows()
            ),
            patch("srunx.mcp.tools.history.mcp_transport") as transport,
        ):
            result = job_history(cluster="c", refresh=False)
        transport.assert_not_called()
        assert [j["status"] for j in result["jobs"]] == ["PENDING", "COMPLETED"]


class TestSacct:
    def test_requires_explicit_cluster(self):
        result = sacct(cluster=None)
        assert result["success"] is False
        assert result["error_code"] == "usage_error"

    def test_steps_hidden_unless_requested(self):
        rows = [_row("10"), _row("10.batch"), _row("10.0")]
        rt = _rt("ssh")
        with (
            patch("srunx.mcp.tools.history.mcp_transport", _fake_transport(rt)),
            patch("srunx.mcp.tools.history.fetch_sacct_rows_ssh", return_value=rows),
        ):
            plain = sacct(cluster="c")
            steps = sacct(cluster="c", show_steps=True)
        assert [r["job_id"] for r in plain["rows"]] == ["10"]
        assert plain["count"] == 1
        assert [r["job_id"] for r in steps["rows"]] == ["10", "10.batch", "10.0"]

    def test_array_id_reaches_sacct_jobs_arg(self):
        rt = _rt("ssh")
        seen: list[str] = []

        def fake_run(_adapter, cmd, **_kw):
            seen.append(cmd)
            return ""

        with (
            patch("srunx.mcp.tools.history.mcp_transport", _fake_transport(rt)),
            patch("srunx.slurm.clients._ssh_helpers._run_slurm_cmd", fake_run),
        ):
            result = sacct(cluster="c", job_ids=["123_4"], states=["FAILED", "TIMEOUT"])
        assert result["success"] is True
        assert result["rows"] == []
        assert "--jobs 123_4" in seen[0]
        assert "--state FAILED,TIMEOUT" in seen[0]

    def test_command_failure_is_unavailable_not_empty_success(self):
        rt = _rt("ssh")
        with (
            patch("srunx.mcp.tools.history.mcp_transport", _fake_transport(rt)),
            patch(
                "srunx.mcp.tools.history.fetch_sacct_rows_ssh",
                side_effect=RuntimeError("Remote command failed (1): slurm_acct_db"),
            ),
        ):
            result = sacct(cluster="c")
        assert result["success"] is False
        assert result["error_code"] == "unavailable"
        assert "slurm_acct_db" in result["detail"]

    @pytest.mark.parametrize(
        "exc",
        [
            FileNotFoundError("sacct"),
            subprocess.CalledProcessError(1, "sacct", stderr="denied"),
            subprocess.TimeoutExpired("sacct", 60),
        ],
    )
    def test_local_failures_are_unavailable(self, exc):
        rt = _rt("local")
        with (
            patch("srunx.mcp.tools.history.mcp_transport", _fake_transport(rt)),
            patch("srunx.mcp.tools.history.fetch_sacct_rows_local", side_effect=exc),
        ):
            result = sacct(cluster="local")
        assert result["success"] is False
        assert result["error_code"] == "unavailable"

    def test_bad_filter_is_usage_error(self):
        rt = _rt("ssh")
        with patch("srunx.mcp.tools.history.mcp_transport", _fake_transport(rt)):
            result = sacct(cluster="c", job_ids=["12a"])
        assert result["error_code"] == "usage_error"
