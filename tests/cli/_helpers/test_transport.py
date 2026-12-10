"""Tests for the CLI-boundary transport resolver wrappers.

The wrappers add exactly one thing on top of the registry resolvers: a
``TransportSelectionError`` -> ``typer.BadParameter`` translation so Typer
renders a bad ``--cluster`` selection as a normal flag error.
"""

from __future__ import annotations

import pytest
import typer

from srunx.cli._helpers.transport import (
    job_target,
    jobs_by_cluster,
    peek_scheduler_key,
    resolve_cluster_name,
    resolve_transport,
    resolve_transport_source,
)


class TestBadParameterTranslation:
    def test_resolve_transport_unknown_cluster(self):
        with pytest.raises(typer.BadParameter) as excinfo:
            with resolve_transport(cluster="nope"):
                pass
        assert excinfo.value.param_hint == "--cluster"

    def test_peek_scheduler_key_unknown_cluster(self):
        with pytest.raises(typer.BadParameter):
            peek_scheduler_key(cluster="nope")

    def test_resolve_transport_source_unknown_cluster(self):
        with pytest.raises(typer.BadParameter):
            resolve_transport_source(cluster="nope")

    def test_empty_cluster_becomes_bad_parameter(self):
        with pytest.raises(typer.BadParameter) as excinfo:
            peek_scheduler_key(cluster="   ")
        assert excinfo.value.param_hint == "--cluster"


class TestHappyPathPassThrough:
    def test_default_resolves_local(self):
        with resolve_transport(banner=False) as rt:
            assert rt.scheduler_key == "local"

    def test_peek_local(self):
        assert peek_scheduler_key() == "local"

    def test_resolve_cluster_name(self):
        assert resolve_cluster_name() == ("local", "local")
        assert resolve_cluster_name(cluster="dgx") == ("dgx", "ssh")


def _cluster_for_job(job_id: str | int, cluster: str | None) -> str:
    return job_target(str(job_id), cluster)[0]


class TestClusterForJob:
    """Job-specific commands find the cluster from history (design §8)."""

    def _record(self, job_id: int | str, scheduler_key: str) -> None:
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

    def test_explicit_cluster_wins(self):
        assert _cluster_for_job(1, "dgx") == "dgx"

    def test_single_history_match(self):
        self._record(10, "ssh:dgx")
        assert _cluster_for_job(10, None) == "dgx"

    def test_local_history_maps_to_local_cluster(self):
        self._record(11, "local")
        assert _cluster_for_job(11, None) == "local"

    def test_unknown_job_needs_cluster(self):
        with pytest.raises(typer.BadParameter, match="not in srunx history"):
            _cluster_for_job(12, None)

    def test_ambiguous_job_needs_cluster(self):
        self._record(13, "ssh:dgx")
        self._record(13, "ssh:foo")
        with pytest.raises(typer.BadParameter, match="several clusters"):
            _cluster_for_job(13, None)


class TestStringJobIds:
    def test_history_lookup_distinguishes_array_task_from_mangled_int(self):
        helper = TestClusterForJob()
        helper._record("123_4", "ssh:dgx")
        helper._record("1234", "ssh:foo")
        assert _cluster_for_job("123_4", None) == "dgx"
        assert _cluster_for_job("1234", None) == "foo"

    def test_array_task_and_range_resolve_through_the_parent(self):
        # sbatch --array records the parent id; tasks are never recorded.
        TestClusterForJob()._record("700", "ssh:dgx")
        assert _cluster_for_job("700_4", None) == "dgx"
        assert _cluster_for_job("700_[1-3]", None) == "dgx"

    def test_array_task_recorded_on_two_clusters_is_ambiguous(self):
        helper = TestClusterForJob()
        helper._record("701", "ssh:dgx")
        helper._record("701_2", "ssh:foo")
        with pytest.raises(typer.BadParameter, match="several clusters"):
            _cluster_for_job("701_2", None)

    def test_unknown_array_task_needs_cluster(self):
        TestClusterForJob()._record("1234", "ssh:foo")
        with pytest.raises(typer.BadParameter, match="not in srunx history"):
            _cluster_for_job("123_4", None)

    def test_explicit_cluster_wins_for_array_task(self):
        assert _cluster_for_job("123_4", "dgx") == "dgx"


def test_job_target_reports_history_source():
    assert job_target(5, "dgx") == ("dgx", None)
    TestClusterForJob()._record(21, "ssh:dgx")
    assert job_target(21, None) == ("dgx", "history")


def test_tail_banner_says_job_history(capsys):
    from unittest.mock import MagicMock, patch

    from typer.testing import CliRunner

    from srunx.cli.main import app
    from srunx.slurm.protocols import LogChunk

    TestClusterForJob()._record(22, "local")
    # ``srunx tail`` reads through the transport's job ops (#272).
    with patch("srunx.transport.registry.Slurm") as slurm_cls:
        slurm_cls.return_value = MagicMock()
        slurm_cls.return_value.tail_log_incremental.return_value = LogChunk(
            stdout="", stderr="", stdout_offset=0, stderr_offset=0
        )
        result = CliRunner().invoke(app, ["tail", "22"])
    assert result.exit_code == 0, result.output
    assert "via job history" in result.stderr


class TestJobsByCluster:
    def test_explicit_cluster_takes_every_id(self):
        assert jobs_by_cluster(["1", "2_3"], "dgx") == [("dgx", None, ["1", "2_3"])]

    def test_history_groups_in_first_seen_order(self):
        helper = TestClusterForJob()
        helper._record("30", "ssh:foo")
        helper._record("31", "ssh:dgx")
        helper._record("32", "ssh:foo")
        assert jobs_by_cluster(["30", "31", "32"], None) == [
            ("foo", "history", ["30", "32"]),
            ("dgx", "history", ["31"]),
        ]

    def test_every_unresolved_id_is_named(self):
        TestClusterForJob()._record("33", "ssh:dgx")
        with pytest.raises(typer.BadParameter) as excinfo:
            jobs_by_cluster(["33", "34", "35"], None)
        assert "Job 34 is not in srunx history" in excinfo.value.message
        assert "Job 35 is not in srunx history" in excinfo.value.message
        assert excinfo.value.param_hint == "--cluster"
