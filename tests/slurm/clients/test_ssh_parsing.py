"""Tests for SSH adapter's SLURM output parsing logic.

These tests verify parsing without any SSH connection by testing
the parsing functions with sample SLURM command output.
"""

from __future__ import annotations

import re
import shlex
import threading
from collections.abc import Sequence
from unittest.mock import MagicMock

import pytest

from srunx.slurm.clients._ssh_helpers import (
    _UNAVAILABLE_STATES,
    _validate_identifier,
)
from srunx.slurm.clients.ssh import SlurmSSHClient
from srunx.slurm.parsing import GPU_TRES_RE
from srunx.slurm.protocols import QueueAnswer

# ── Input Validation ──────────────────────────────


class TestValidateIdentifier:
    def test_valid_username(self) -> None:
        _validate_identifier("researcher", "user")

    def test_valid_with_dots_dashes(self) -> None:
        _validate_identifier("user.name-01", "user")

    def test_rejects_shell_injection(self) -> None:
        with pytest.raises(ValueError, match="Invalid user"):
            _validate_identifier("foo'; rm -rf /; echo '", "user")

    def test_rejects_spaces(self) -> None:
        with pytest.raises(ValueError, match="Invalid"):
            _validate_identifier("foo bar", "partition")

    def test_rejects_semicolons(self) -> None:
        with pytest.raises(ValueError, match="Invalid"):
            _validate_identifier("gpu;cat /etc/passwd", "partition")

    def test_rejects_backticks(self) -> None:
        with pytest.raises(ValueError, match="Invalid"):
            _validate_identifier("`whoami`", "user")

    def test_rejects_empty(self) -> None:
        with pytest.raises(ValueError, match="Invalid"):
            _validate_identifier("", "user")


# ── GPU Regex ─────────────────────────────────────


class TestGPURegex:
    def test_simple_gpu_count(self) -> None:
        match = GPU_TRES_RE.search("gpu:4")
        assert match and match.group(1) == "4"

    def test_gpu_with_model(self) -> None:
        match = GPU_TRES_RE.search("gpu:NVIDIA-A100:8")
        assert match and match.group(1) == "8"

    def test_gpu_with_slash(self) -> None:
        match = GPU_TRES_RE.search("gpu/4")
        assert match and match.group(1) == "4"

    def test_gpu_with_equals(self) -> None:
        match = GPU_TRES_RE.search("gpu=4")
        assert match and match.group(1) == "4"

    def test_no_gpu(self) -> None:
        assert GPU_TRES_RE.search("cpu:16") is None

    def test_null_gres(self) -> None:
        assert GPU_TRES_RE.search("(null)") is None

    def test_case_insensitive(self) -> None:
        match = GPU_TRES_RE.search("GPU:A100:2")
        assert match and match.group(1) == "2"

    def test_tres_format(self) -> None:
        """TRES format from sacct: billing=8,cpu=8,gres/gpu=8,mem=200G"""
        match = GPU_TRES_RE.search("gres/gpu=8")
        assert match and match.group(1) == "8"


# ── Unavailable States ────────────────────────────


class TestUnavailableStates:
    def test_down_is_unavailable(self) -> None:
        assert "down" in _UNAVAILABLE_STATES

    def test_drain_is_unavailable(self) -> None:
        assert "drain" in _UNAVAILABLE_STATES

    def test_maint_is_unavailable(self) -> None:
        assert "maint" in _UNAVAILABLE_STATES

    def test_reserved_is_unavailable(self) -> None:
        assert "reserved" in _UNAVAILABLE_STATES

    def test_idle_is_available(self) -> None:
        assert "idle" not in _UNAVAILABLE_STATES


# ── squeue Output Parsing ─────────────────────────


class TestListJobsParsing:
    """Test the list_jobs parsing logic by mocking _run_slurm_cmd."""

    # Pipe-delimited format: %i|%P|%j|%u|%T|%M|%l|%D|%C|%R|%n|%b
    # (job_id|partition|name|user|state|elapsed|time_limit|nodes|cpus|nodelist_or_reason|requested_nodelist|TRES_PER_NODE)
    SAMPLE_SQUEUE = """\
18431|defq|qwen3-tts|ksterx|RUNNING|1-00:03:20|UNLIMITED|1|16|dgx-node1|dgx-node1|gpu:8
18477|defq|cosy|ksterx|RUNNING|12:30:45|UNLIMITED|1|32|dgx-node2||gpu:NVIDIA-A100:8
18490|defq|gemma3-cpt|alice|RUNNING|5:15:00|UNLIMITED|2|64|dgx-node[3-4]|dgx-node[3-4]|gpu:4
18500|defq|pending|bob|PENDING|0:00|UNLIMITED|1|8|(Priority)||(null)
"""

    def test_parse_running_jobs(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _adapter, _cmd: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert len(jobs) == 4

    def test_parse_job_id(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert jobs[0]["job_id"] == "18431"
        assert jobs[1]["job_id"] == "18477"

    def test_parse_gpu_count_simple(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert jobs[0]["gpus"] == 8  # gpu:8

    def test_parse_gpu_count_with_model(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert jobs[1]["gpus"] == 8  # gpu:NVIDIA-A100:8

    def test_parse_null_gres(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert jobs[3]["gpus"] == 0  # (null)

    def test_parse_status(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert jobs[0]["status"] == "RUNNING"
        assert jobs[3]["status"] == "PENDING"

    def test_parse_partition(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert jobs[0]["partition"] == "defq"

    def test_multinode_gpu_total(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Multi-node job: gpus = gpus_per_node * nodes."""
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        # Job 18490: 2 nodes, gpu:4 per node → total 8 GPUs
        assert jobs[2]["resources"]["gpus_per_node"] == 4
        assert jobs[2]["nodes"] == 2
        assert jobs[2]["gpus"] == 8  # 4 * 2

    def test_single_node_gpu_unchanged(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Single-node job: gpus = gpus_per_node."""
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        # Job 18431: 1 node, gpu:8 → total 8 GPUs
        assert jobs[0]["resources"]["gpus_per_node"] == 8
        assert jobs[0]["nodes"] == 1
        assert jobs[0]["gpus"] == 8  # 8 * 1

    def test_parse_user(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert jobs[0]["user"] == "ksterx"
        assert jobs[2]["user"] == "alice"
        assert jobs[3]["user"] == "bob"

    def test_parse_cpus(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """%C field surfaces as the total allocated CPU count."""
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert jobs[0]["cpus"] == 16
        assert jobs[2]["cpus"] == 64

    def test_parse_nodelist_running_vs_pending(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """%R is the nodelist for running jobs and the reason for pending ones."""
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert jobs[0]["nodelist"] == "dgx-node1"
        assert jobs[2]["nodelist"] == "dgx-node[3-4]"
        assert jobs[3]["nodelist"] == "(Priority)"
        assert jobs[0]["requested_nodelist"] == "dgx-node1"
        assert jobs[3]["requested_nodelist"] is None

    def test_empty_output(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: "",
        )
        adapter = object.__new__(SlurmSSHClient)
        assert adapter.list_jobs() == []

    def test_queue_with_me_uses_native_scheduler_filter(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        commands: list[str] = []

        def run(_adapter, command: str) -> str:
            commands.append(command)
            return ""

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", run)
        adapter = object.__new__(SlurmSSHClient)

        assert adapter.queue(me=True) == []
        assert commands == [
            'squeue --format "%i|%P|%j|%u|%T|%M|%l|%D|%C|%R|%n|%b" --noheader --me'
        ]

    def test_required_frontend_fields(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Every job dict must have command and resources for frontend type."""
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        for job in adapter.list_jobs():
            assert "command" in job
            assert "resources" in job
            assert "status" in job
            assert "depends_on" in job

    def test_row_with_embedded_pipe_in_job_name_is_dropped(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """SLURM lets users pick job names containing ``|`` (e.g.
        ``#SBATCH --job-name=foo|bar``). Such a row splits into 12
        fields; a lenient ``< 11`` check would pass and then every
        column downstream of the name would silently shift. Guards
        that we drop those rows instead of rendering misaligned data.
        """
        bogus = (
            "18431|defq|qwen3-tts|ksterx|RUNNING|1-00:03:20|"
            "UNLIMITED|1|8|dgx-node1||gpu:8\n"
            "18432|defq|mal|icious|name|alice|RUNNING|"
            "0:05|1:00:00|1|8|dgx-node2||gpu:8\n"  # 14 fields (bad)
        )
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: bogus,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()
        assert [j["job_id"] for j in jobs] == ["18431"]


# ── sacct Output Parsing ──────────────────────────


class TestGetJobParsing:
    SAMPLE_SACCT = """\
18431|qwen3-tts|RUNNING|defq|1|8|1-00:03:20|UNLIMITED|billing=8,cpu=8,gres/gpu=8,mem=200G
18431.batch|batch|RUNNING||1|8|1-00:03:20||
18431.0|orted|RUNNING||1|1|1-00:03:20||
"""

    def test_parse_job_id(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SACCT,
        )
        adapter = object.__new__(SlurmSSHClient)
        job = adapter.get_job("18431")

        assert job["job_id"] == "18431"
        assert job["name"] == "qwen3-tts"

    def test_skips_substeps(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SACCT,
        )
        adapter = object.__new__(SlurmSSHClient)
        job = adapter.get_job("18431")

        # Should return parent job, not .batch or .0
        assert job["name"] == "qwen3-tts"

    def test_parse_gpu_from_tres(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SAMPLE_SACCT,
        )
        adapter = object.__new__(SlurmSSHClient)
        job = adapter.get_job("18431")

        assert job["gpus"] == 8

    def test_not_found_raises(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: "",
        )
        adapter = object.__new__(SlurmSSHClient)

        with pytest.raises(ValueError, match="No job information found"):
            adapter.get_job("99999")


# ── sinfo/squeue Resource Parsing ─────────────────


class TestResourceParsing:
    SAMPLE_SINFO = """\
dgx-node1 gpu:NVIDIA-A100:8 mixed
dgx-node2 gpu:NVIDIA-A100:8 idle
dgx-node3 gpu:NVIDIA-A100:8 allocated
dgx-node4 gpu:NVIDIA-A100:8 down
dgx-node5 gpu:NVIDIA-A100:8 maint
"""

    SAMPLE_SQUEUE_RESOURCES = """\
18431 RUNNING gpu:8 1
18477 RUNNING gpu:NVIDIA-A100:4 2
18490 PENDING gpu:8 1
"""

    def test_node_counting(self, monkeypatch: pytest.MonkeyPatch) -> None:
        call_count = 0

        def mock_cmd(_adapter: object, cmd: str) -> str:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return self.SAMPLE_SINFO
            return self.SAMPLE_SQUEUE_RESOURCES

        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._run_slurm_cmd", mock_cmd
        )
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._validate_identifier", lambda *a: None
        )
        adapter = object.__new__(SlurmSSHClient)
        result = adapter._get_partition_resources("gpu")

        assert result["nodes_total"] == 5

    def test_unavailable_nodes_filtered(self, monkeypatch: pytest.MonkeyPatch) -> None:
        call_count = 0

        def mock_cmd(_adapter: object, cmd: str) -> str:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return self.SAMPLE_SINFO
            return ""

        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._run_slurm_cmd", mock_cmd
        )
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._validate_identifier", lambda *a: None
        )
        adapter = object.__new__(SlurmSSHClient)
        result = adapter._get_partition_resources("gpu")

        # down + maint = 2 unavailable
        assert result["nodes_down"] == 2
        assert result["nodes_idle"] == 1

    def test_gpu_counting_excludes_unavailable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        call_count = 0

        def mock_cmd(_adapter: object, cmd: str) -> str:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return self.SAMPLE_SINFO
            return ""

        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._run_slurm_cmd", mock_cmd
        )
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._validate_identifier", lambda *a: None
        )
        adapter = object.__new__(SlurmSSHClient)
        result = adapter._get_partition_resources("gpu")

        # 3 available nodes * 8 GPUs = 24 (down + maint nodes excluded)
        assert result["total_gpus"] == 24

    def test_gpu_usage_from_squeue(self, monkeypatch: pytest.MonkeyPatch) -> None:
        call_count = 0

        def mock_cmd(_adapter: object, cmd: str) -> str:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return self.SAMPLE_SINFO
            return self.SAMPLE_SQUEUE_RESOURCES

        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._run_slurm_cmd", mock_cmd
        )
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._validate_identifier", lambda *a: None
        )
        adapter = object.__new__(SlurmSSHClient)
        result = adapter._get_partition_resources("gpu")

        # RUNNING jobs: 8*1 + 4*2 = 16 GPUs (PENDING ignored, multi-node accounted)
        assert result["gpus_in_use"] == 16
        assert result["jobs_running"] == 2

    def test_utilization_calculation(self, monkeypatch: pytest.MonkeyPatch) -> None:
        call_count = 0

        def mock_cmd(_adapter: object, cmd: str) -> str:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return self.SAMPLE_SINFO
            return self.SAMPLE_SQUEUE_RESOURCES

        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._run_slurm_cmd", mock_cmd
        )
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._validate_identifier", lambda *a: None
        )
        adapter = object.__new__(SlurmSSHClient)
        result = adapter._get_partition_resources("gpu")

        assert result["gpu_utilization"] == 16 / 24
        assert result["has_available_gpus"] is True

    def test_required_frontend_fields(self, monkeypatch: pytest.MonkeyPatch) -> None:
        call_count = 0

        def mock_cmd(_adapter: object, cmd: str) -> str:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return self.SAMPLE_SINFO
            return ""

        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._run_slurm_cmd", mock_cmd
        )
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._validate_identifier", lambda *a: None
        )
        adapter = object.__new__(SlurmSSHClient)
        result = adapter._get_partition_resources("gpu")

        required = [
            "timestamp",
            "partition",
            "total_gpus",
            "gpus_in_use",
            "gpus_available",
            "jobs_running",
            "nodes_total",
            "nodes_idle",
            "nodes_down",
            "gpu_utilization",
            "has_available_gpus",
        ]
        for field in required:
            assert field in result, f"Missing field: {field}"


# ── get_cluster_snapshot ──────────────────────────


class TestClusterSnapshot:
    """Test the new cluster-wide snapshot method.

    Critical regression: summing per-partition ``get_resources(None)``
    dicts double-counted nodes that belong to multiple partitions.
    ``get_cluster_snapshot`` runs ONE ``sinfo`` without ``-p`` and
    dedups by node name via ``seen_nodes``.
    """

    def test_dedups_nodes_across_partitions(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Node ``dgx1`` in both ``gpu`` and ``debug`` → counted once."""
        # Two partitions report dgx1 with 8 GPUs; cluster-wide sinfo output
        # lists it twice. The dedup must count 8 total, not 16.
        sinfo_out = "dgx1 gpu:8 idle\ndgx1 gpu:8 idle\ndgx2 gpu:8 idle\n"
        squeue_out = ""

        def fake_run(_adapter, cmd: str) -> str:
            return sinfo_out if cmd.startswith("sinfo") else squeue_out

        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._run_slurm_cmd", fake_run
        )
        adapter = object.__new__(SlurmSSHClient)

        snap = adapter.get_cluster_snapshot()

        assert snap["nodes_total"] == 2
        assert snap["total_gpus"] == 16  # 2 nodes × 8, not 3 × 8
        assert snap["gpus_available"] == 16
        assert snap["partition"] is None

    def test_excludes_down_nodes_from_available(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sinfo_out = "dgx1 gpu:8 idle\ndgx2 gpu:8 down\ndgx3 gpu:8 drain\n"
        squeue_out = ""

        def fake_run(_adapter, cmd: str) -> str:
            return sinfo_out if cmd.startswith("sinfo") else squeue_out

        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._run_slurm_cmd", fake_run
        )
        adapter = object.__new__(SlurmSSHClient)

        snap = adapter.get_cluster_snapshot()

        assert snap["nodes_total"] == 3
        assert snap["nodes_down"] == 2  # drain + down
        assert snap["nodes_idle"] == 1
        # GPUs on DOWN/DRAIN nodes are NOT counted (matches local
        # ResourceMonitor semantics).
        assert snap["total_gpus"] == 8

    def test_counts_running_jobs_and_gpus_in_use(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sinfo_out = "dgx1 gpu:8 allocated\ndgx2 gpu:8 idle\n"
        # 1 running job using 4 GPUs on 1 node; 1 running using 2 GPUs × 2 nodes
        squeue_out = (
            "1001 RUNNING gpu:4 1\n1002 RUNNING gpu:2 2\n1003 PENDING (null) 1\n"
        )

        def fake_run(_adapter, cmd: str) -> str:
            return sinfo_out if cmd.startswith("sinfo") else squeue_out

        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_resources._run_slurm_cmd", fake_run
        )
        adapter = object.__new__(SlurmSSHClient)

        snap = adapter.get_cluster_snapshot()

        assert snap["jobs_running"] == 2  # PENDING excluded
        assert snap["gpus_in_use"] == 4 + 2 * 2  # 4 + 4 = 8
        assert snap["total_gpus"] == 16
        assert snap["gpus_available"] == 8
        assert snap["gpu_utilization"] == 0.5

    def test_propagates_errors(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Unlike ``get_resources(None)``, cluster snapshot fails closed.

        Silent per-partition suppression is fine for the dashboard
        listing but wrong for the snapshotter — backoff is better than
        zero rows in the time series.
        """

        def boom(_adapter, _cmd: str) -> str:
            raise RuntimeError("ssh dropped")

        monkeypatch.setattr("srunx.slurm.clients._ssh_resources._run_slurm_cmd", boom)
        adapter = object.__new__(SlurmSSHClient)

        with pytest.raises(RuntimeError, match="ssh dropped"):
            adapter.get_cluster_snapshot()


# ── queue_by_ids scontrol fallback (Phase 3 A-1) ──


class TestQueueByIdsScontrolFallback:
    """Phase 3 A-1: on pyxis clusters where sacct is unreachable,
    queue_by_ids must fall back to scontrol per-id before giving up.
    """

    def test_scontrol_fills_gap_for_ids_missing_from_sacct_and_squeue(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scontrol_out = (
            "JobId=555 JobName=late JobState=COMPLETED Reason=None ExitCode=0:0"
        )

        def fake_run(_adapter, cmd: str, **_kw: object) -> str:
            if cmd.startswith("squeue"):
                # squeue has no record of 555 (already finished)
                return ""
            if cmd.startswith("sacct"):
                # sacct returns empty on pyxis (slurmdbd unreachable)
                return ""
            if cmd.startswith("scontrol show job 555"):
                return scontrol_out
            return ""

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake_run)
        adapter = object.__new__(SlurmSSHClient)

        result = adapter.queue_by_ids(["555"])

        assert "555" in result
        assert result["555"].status == "COMPLETED"

    def test_scontrol_completed_with_nonzero_exit_is_failed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scontrol_out = "JobId=556 JobState=COMPLETED Reason=NonZeroExit ExitCode=2:0"

        def fake_run(_adapter, cmd: str, **_kw: object) -> str:
            if cmd.startswith("scontrol show job 556"):
                return scontrol_out
            return ""

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake_run)
        adapter = object.__new__(SlurmSSHClient)

        result = adapter.queue_by_ids(["556"])

        assert "556" in result
        # ExitCode=2:0 → disambiguated to FAILED (not COMPLETED)
        assert result["556"].status == "FAILED"

    def test_all_three_empty_omits_id_from_results(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """When no source knows about a job, it stays out of the result
        map (unchanged vs. pre-fix behaviour — the caller treats absence
        as 'no update')."""

        def fake_run(_adapter, _cmd: str, **_kw: object) -> str:
            return ""

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake_run)
        adapter = object.__new__(SlurmSSHClient)

        result = adapter.queue_by_ids(["999"])

        assert "999" not in result


# ── Array job ids ─────────────────────────────────


class TestArrayJobIds:
    """Array task ids stay strings; range rows are kept; unmodelled ids are skipped."""

    SQUEUE = """\
123_4|defq|arr|alice|RUNNING|0:10|UNLIMITED|1|4|n1|n1|gpu:1
123_[5-7%2]|defq|arr|alice|PENDING|0:00|UNLIMITED|1|4|(Priority)||gpu:1
124+0|defq|het|alice|RUNNING|0:10|UNLIMITED|1|4|n2|n2|gpu:1
125|defq|plain|alice|RUNNING|0:10|UNLIMITED|1|4|n3|n3|gpu:1
"""

    def test_list_active_keeps_task_and_range_rows_and_skips_hetjob(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()

        assert [j["job_id"] for j in jobs] == ["123_4", "123_[5-7%2]", "125"]
        assert [j["is_array_range"] for j in jobs] == [False, True, False]

    def test_queue_returns_array_ids_as_strings(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._run_slurm_cmd",
            lambda _a, _c: self.SQUEUE,
        )
        adapter = object.__new__(SlurmSSHClient)
        assert [j.job_id for j in adapter.queue()] == ["123_4", "123_[5-7%2]", "125"]

    def test_sacct_row_task_id_kept(self, monkeypatch: pytest.MonkeyPatch) -> None:
        sacct = "123_4|arr|COMPLETED|defq|1|0:10|60|\n"

        def fake(_a: object, cmd: str) -> str:
            return "" if cmd.startswith("squeue") else sacct

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()
        assert [j["job_id"] for j in jobs] == ["123_4"]

    def test_every_finished_state_is_listed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """#298: BOOT_FAIL / DEADLINE jobs were dropped from the recent list;
        a job that may run again is left to squeue."""
        sacct = (
            "130|a|BOOT_FAIL|defq|1|0:00|60|\n"
            "131|b|DEADLINE|defq|1|0:10|60|\n"
            "132|c|REVOKED|defq|1|0:00|60|\n"
        )

        def fake(_a: object, cmd: str) -> str:
            return "" if cmd.startswith("squeue") else sacct

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        adapter = object.__new__(SlurmSSHClient)
        jobs = adapter.list_jobs()
        assert [(j["job_id"], j["status"]) for j in jobs] == [
            ("130", "BOOT_FAIL"),
            ("131", "DEADLINE"),
        ]

    def test_queue_by_ids_keyed_by_task_id(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        commands: list[str] = []

        def fake(_a: object, cmd: str, **_kw: object) -> str:
            commands.append(cmd)
            if cmd.startswith("squeue"):
                return "123_4|RUNNING|2026-01-01T00:00:00|0:10|n1\n"
            return ""

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        adapter = object.__new__(SlurmSSHClient)
        result = adapter.queue_by_ids(["123_4"])

        assert list(result) == ["123_4"]
        assert result["123_4"].status == "RUNNING"
        assert "--jobs 123_4 " in commands[0]

    def test_strict_unanswerable_squeue_and_sacct_raise_unavailable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from srunx.common.exceptions import SchedulerUnavailableError

        def fake(_a: object, cmd: str, **_kw: object) -> str:
            raise RuntimeError("Remote command failed (1): controller down")

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        adapter = object.__new__(SlurmSSHClient)
        assert adapter.queue_by_ids(["7"]) == {}  # default: no rows
        with pytest.raises(SchedulerUnavailableError) as raised:
            adapter.queue_by_ids(["7"], strict=True)
        assert "controller down" in raised.value.detail

    @pytest.mark.parametrize("failing", ["sacct", "scontrol"])
    def test_accounting_transport_error_keeps_the_squeue_denial(
        self, monkeypatch: pytest.MonkeyPatch, failing: str
    ) -> None:
        """Codex re-review of #299: a sacct (or scontrol) that timed out after
        squeue was refused used to raise, so the poller never saw the refusal
        and skipped the cluster's watches on every cycle."""
        from srunx.common.exceptions import (
            SchedulerCommandDeniedError,
            TransportTimeoutError,
        )

        def fake(_a: object, cmd: str, **_kw: object) -> str:
            if cmd.startswith("squeue"):
                raise SchedulerCommandDeniedError("squeue", detail="denied")
            if cmd.startswith(failing):
                raise TransportTimeoutError("dgx: no output for 60 s")
            raise RuntimeError("Remote command failed (1): ")

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        adapter = object.__new__(SlurmSSHClient)

        answer = adapter.query_states(["7"])

        assert isinstance(answer.squeue_error, SchedulerCommandDeniedError)
        assert answer.states == {}
        assert answer.accounting_error is not None
        assert "no output for 60 s" in answer.accounting_error

    def test_accounting_transport_error_without_a_denial_still_raises(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from srunx.common.exceptions import TransportTimeoutError

        def fake(_a: object, cmd: str, **_kw: object) -> str:
            if cmd.startswith("squeue"):
                raise RuntimeError("Remote command failed (1): controller down")
            raise TransportTimeoutError("dgx: no output for 60 s")

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        adapter = object.__new__(SlurmSSHClient)

        with pytest.raises(TransportTimeoutError):
            adapter.query_states(["7"])

    @staticmethod
    def _monitor_query(
        monkeypatch: pytest.MonkeyPatch, scontrol: str | None
    ) -> QueueAnswer:
        """The monitor's query where squeue answered without a row and sacct
        times out; scontrol prints *scontrol* or (``None``) times out too."""
        from srunx.common.exceptions import TransportTimeoutError

        def fake(_a: object, cmd: str, **_kw: object) -> str:
            if cmd.startswith("scontrol") and scontrol is not None:
                return scontrol
            raise TransportTimeoutError("dgx: no output for 60 s")

        monkeypatch.setattr(
            "srunx.slurm.clients._ssh_queries._own_cluster_squeue",
            lambda _client, _ids: "",
        )
        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        adapter = object.__new__(SlurmSSHClient)
        return adapter.query_states(["7"], own_cluster=True)

    def test_monitor_sacct_timeout_still_asks_scontrol(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Codex final review of #299: a sacct that timed out on every poll
        used to raise past the monitor's judgement, so its 1 hour limit
        never applied and the monitor never ended."""
        from srunx.slurm.monitor import EndWatch

        answer = self._monitor_query(
            monkeypatch, "JobId=7 JobName=x JobState=FAILED ExitCode=1:0\n"
        )

        assert answer.squeue_answered
        assert answer.states["7"].status == "FAILED"
        assert answer.accounting_error is not None
        assert "no output for 60 s" in answer.accounting_error
        assert EndWatch("7").judge(answer) == "FAILED"

    def test_monitor_sacct_and_scontrol_timeouts_end_after_an_hour(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from srunx.slurm.monitor import EndWatch

        answer = self._monitor_query(monkeypatch, None)

        assert answer.squeue_answered
        assert answer.states == {}
        assert answer.unseen == {"7"}
        assert "no output for 60 s" in (answer.accounting_error or "")
        now = [0.0]
        watch = EndWatch("7", clock=lambda: now[0])
        assert watch.judge(answer) is None
        now[0] = 3600.0
        assert watch.judge(answer) == "NOT_FOUND"

    def test_strict_invalid_job_id_is_no_rows(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def fake(_a: object, cmd: str, **_kw: object) -> str:
            if cmd.startswith("squeue"):
                raise RuntimeError(
                    "Remote command failed (1): slurm_load_jobs error: Invalid job id"
                )
            return ""

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        adapter = object.__new__(SlurmSSHClient)
        assert adapter.queue_by_ids(["7"], strict=True) == {}

    def test_range_row_never_answers_for_task_id(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def fake(_a: object, cmd: str, **_kw: object) -> str:
            if cmd.startswith("squeue"):
                return "123_[4-6]|PENDING|N/A|0:00|\n"
            if cmd.startswith("sacct"):
                return "123_[4-6]|COMPLETED|N/A|N/A|0:00|\n"
            raise RuntimeError("no scontrol record")

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        adapter = object.__new__(SlurmSSHClient)
        assert adapter.queue_by_ids(["123_4"]) == {}

    def test_range_row_requested_by_its_own_id_is_flagged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def fake(_a: object, cmd: str, **_kw: object) -> str:
            if cmd.startswith("squeue"):
                return "123_[4-6]|PENDING|N/A|0:00|\n"
            return ""

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        adapter = object.__new__(SlurmSSHClient)
        result = adapter.queue_by_ids(["123_[4-6]"])
        assert result["123_[4-6]"].is_array_range is True

    def test_queue_by_ids_rejects_malformed_id(self) -> None:
        adapter = object.__new__(SlurmSSHClient)
        with pytest.raises(ValueError):
            adapter.queue_by_ids(["12a"])

    def test_cancel_quotes_array_range_id(self) -> None:
        from srunx.slurm.scancel import remote_scancel_command

        commands: list[str] = []

        def _fake_run(
            cmd: str,
            *,
            timeout: float | None = None,
            unset_env_prefixes: Sequence[str] = (),
        ) -> tuple[str, str, int]:
            commands.append(cmd)
            job_id = cmd.split("scancel -v ", 1)[1].split(";", 1)[0].strip("'")
            return "srunx-scancel-exit=0\n", f"scancel: Terminating job {job_id}\n", 0

        adapter = object.__new__(SlurmSSHClient)
        adapter.run_slurm_command = _fake_run  # type: ignore[method-assign]
        adapter.cancel("123_4")
        adapter.cancel("123_[1-5]")
        assert commands == [
            remote_scancel_command(["scancel", "-v", "123_4"]),
            remote_scancel_command(["scancel", "-v", "123_[1-5]"]),
        ]
        assert "scancel -v '123_[1-5]'" in commands[1]
        with pytest.raises(ValueError):
            adapter.cancel("1; ls")


class TestArrayParentState:
    """``queue_by_ids(["123"])`` for an array aggregates its task rows (REQ-F5)."""

    @staticmethod
    def _client(
        monkeypatch: pytest.MonkeyPatch,
        *,
        squeue: str = "",
        sacct: str | None = "",
        recorded: set[str] | None = None,
    ) -> SlurmSSHClient:
        def fake(_a: object, cmd: str, **_kw: object) -> str:
            if cmd.startswith("squeue"):
                return squeue
            if cmd.startswith("sacct"):
                if sacct is None:
                    raise RuntimeError("slurmdbd unavailable")
                return sacct
            raise RuntimeError("no scontrol record")

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        monkeypatch.setattr(
            "srunx.observability.storage.cli_helpers.recorded_array_ids",
            lambda ids, *, scheduler_key: set(ids) & (recorded or set()),
        )
        adapter = object.__new__(SlurmSSHClient)
        adapter._profile_name = "dgx"  # type: ignore[attr-defined]
        return adapter

    def test_running_child_is_non_terminal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._client(
            monkeypatch,
            squeue=(
                "123_1|RUNNING|2026-01-01T00:00:00|0:10|n1\n"
                "123_[2-3]|PENDING|N/A|0:00|\n"
            ),
        )
        assert adapter.queue_by_ids(["123"])["123"].status == "RUNNING"

    def test_range_row_only_is_non_terminal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._client(monkeypatch, squeue="123_[1-5]|PENDING|N/A|0:00|\n")
        assert adapter.queue_by_ids(["123"])["123"].status == "PENDING"

    def test_all_completed_is_completed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        adapter = self._client(
            monkeypatch,
            sacct=(
                "123_1|COMPLETED|N/A|N/A|0:10|n1\n"
                "123_1.batch|COMPLETED|N/A|N/A|0:10|n1\n"
                "123_2|COMPLETED|N/A|N/A|0:10|n1\n"
            ),
        )
        assert adapter.queue_by_ids(["123"])["123"].status == "COMPLETED"

    def test_mixed_failure_is_failed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        adapter = self._client(
            monkeypatch,
            sacct="123_1|COMPLETED|N/A|N/A|0:10|n1\n123_2|FAILED|N/A|N/A|0:10|n1\n",
        )
        assert adapter.queue_by_ids(["123"])["123"].status == "FAILED"

    def test_accounting_unavailable_is_unknown_not_terminal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._client(monkeypatch, sacct=None, recorded={"123"})
        assert adapter.queue_by_ids(["123"])["123"].status == "UNKNOWN"

    def test_not_found_is_not_terminal_for_array_parent(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._client(monkeypatch, recorded={"123"})
        assert adapter.queue_by_ids(["123"])["123"].status == "UNKNOWN"

    def test_non_array_id_not_found_is_still_omitted(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._client(monkeypatch)
        assert adapter.queue_by_ids(["123"]) == {}

    def test_non_array_id_keeps_exact_result(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._client(
            monkeypatch, squeue="123|RUNNING|2026-01-01T00:00:00|0:10|n1\n"
        )
        assert adapter.queue_by_ids(["123"])["123"].status == "RUNNING"

    def test_cut_range_row_makes_parent_unknown(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """#284: a 64-byte-cut range row must not leave the parent COMPLETED."""
        adapter = self._client(
            monkeypatch,
            squeue=f"{SQUEUE_CUT}|PENDING|N/A|0:00|\n",
            sacct="123_1|COMPLETED|N/A|N/A|0:10|n1\n"
            f"{SACCT_CUT}|PENDING|N/A|N/A|0:00|\n",
        )
        assert adapter.queue_by_ids(["123"])["123"].status == "UNKNOWN"

    def test_cut_range_row_in_accounting_only_makes_parent_unknown(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._client(
            monkeypatch,
            sacct="123_1|COMPLETED|N/A|N/A|0:10|n1\n"
            f"{SACCT_CUT}|PENDING|N/A|N/A|0:00|\n",
        )
        assert adapter.queue_by_ids(["123"])["123"].status == "UNKNOWN"


class TestAccountingBehindOverSsh:
    """#297: a job squeue did not list has ended; sacct still calling it
    unfinished is a lagging accounting DB, answered ``UNKNOWN``."""

    @staticmethod
    def _client(
        monkeypatch: pytest.MonkeyPatch,
        *,
        squeue: str | Exception = "",
        sacct: str = "",
        scontrol: str | None = None,
    ) -> SlurmSSHClient:
        def fake(_a: object, cmd: str, **_kw: object) -> str:
            if cmd.startswith("squeue"):
                if isinstance(squeue, Exception):
                    raise squeue
                return squeue
            if cmd.startswith("sacct"):
                return sacct
            if scontrol is None:
                raise RuntimeError("no scontrol record")
            return scontrol

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        monkeypatch.setattr(
            "srunx.observability.storage.cli_helpers.recorded_array_ids",
            lambda ids, *, scheduler_key: set(),
        )
        adapter = object.__new__(SlurmSSHClient)
        adapter._profile_name = "dgx"  # type: ignore[attr-defined]
        return adapter

    @pytest.mark.parametrize("lagging", ["PENDING", "RUNNING"])
    def test_unfinished_in_sacct_but_gone_from_squeue_is_unknown(
        self, monkeypatch: pytest.MonkeyPatch, lagging: str
    ) -> None:
        adapter = self._client(
            monkeypatch,
            squeue="8|RUNNING|2026-01-01T00:00:00|0:10|n1\n",
            sacct=f"7|{lagging}|N/A|N/A|0:10|n1|0:0|train\n",
        )
        result = adapter.queue_by_ids(["7", "8"])
        assert result["7"].status == "UNKNOWN"
        assert result["7"].name == "train"
        assert result["8"].status == "RUNNING"

    def test_single_id_invalid_job_id_is_a_complete_answer(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._client(
            monkeypatch,
            squeue=RuntimeError(
                "Remote command failed (1): slurm_load_jobs error: Invalid job id"
            ),
            sacct="7|RUNNING|N/A|N/A|0:10|n1\n",
        )
        assert adapter.queue_by_ids(["7"])["7"].status == "UNKNOWN"

    def test_finished_in_sacct_stands(self, monkeypatch: pytest.MonkeyPatch) -> None:
        adapter = self._client(monkeypatch, sacct="7|COMPLETED|N/A|N/A|0:10|n1\n")
        assert adapter.queue_by_ids(["7"])["7"].status == "COMPLETED"

    @pytest.mark.parametrize(
        "failure",
        [
            "Remote command failed (1): Unable to contact slurm controller",
            # Several ids: squeue omits unknown ids and exits 0, so this error
            # does not say which jobs left the queue.
            "Remote command failed (1): slurm_load_jobs error: Invalid job id",
        ],
    )
    def test_without_a_squeue_answer_sacct_stands(
        self, monkeypatch: pytest.MonkeyPatch, failure: str
    ) -> None:
        adapter = self._client(
            monkeypatch,
            squeue=RuntimeError(failure),
            sacct="7|RUNNING|N/A|N/A|0:10|n1\n8|PENDING|N/A|N/A|0:00|\n",
        )
        result = adapter.queue_by_ids(["7", "8"])
        assert result["7"].status == "RUNNING"
        assert result["8"].status == "PENDING"

    def test_scontrol_answer_for_a_job_sacct_lacks_still_stands(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """scontrol asks the controller, not the accounting DB."""
        adapter = self._client(
            monkeypatch, scontrol="JobId=7 JobState=PENDING Reason=BeginTime"
        )
        assert adapter.queue_by_ids(["7"])["7"].status == "PENDING"

    def test_array_parent_unfinished_only_in_sacct_is_unknown(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._client(
            monkeypatch,
            sacct="123_1|COMPLETED|N/A|N/A|0:10|n1\n123_[2-4]|PENDING|N/A|N/A|0:00|\n",
        )
        assert adapter.queue_by_ids(["123"])["123"].status == "UNKNOWN"

    def test_task_id_unfinished_only_in_sacct_is_unknown(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._client(
            monkeypatch,
            squeue="123_[5-6]|PENDING|N/A|0:00|\n",
            sacct="123_4|RUNNING|N/A|N/A|0:10|n1\n",
        )
        assert adapter.queue_by_ids(["123_4"])["123_4"].status == "UNKNOWN"


INVALID_ID = "slurm_load_jobs error: Invalid job id specified\n"


class TestLoginOutputOverSsh:
    """#297 review: a login profile printing without a final newline glued
    onto squeue's first row, so a running job looked unlisted and became
    ``UNKNOWN``. squeue and sacct output is read after a marker line the
    remote shell prints right before the command."""

    BANNER = "Welcome to dgx"
    SQUEUE_7 = "7|RUNNING|2026-01-01T00:00:00|0:10|n1\n"
    SACCT_7 = "7|RUNNING|N/A|N/A|0:10|n1\n"

    @classmethod
    def _adapter(
        cls,
        monkeypatch: pytest.MonkeyPatch,
        *,
        squeue: str = "",
        sacct: str = "",
        banner: str = BANNER,
        marked: frozenset[str] = frozenset({"squeue", "sacct"}),
        squeue_err: str = "",
        squeue_rc: int = 0,
        login_err: str = "",
    ) -> SlurmSSHClient:
        """An adapter whose remote shell prints *banner* from the login files,
        then the marker line (``printf '\\n%s\\n'``, on stderr and stdout)
        when asked for one and *marked* names the command, then the command's
        own output. *squeue_err* / *squeue_rc* are what the squeue call ends
        with; *login_err* is what the login files print on stderr."""
        from types import SimpleNamespace

        def execute(cmd: str, **kw: object) -> tuple[str, str, int]:
            name = cmd.split(maxsplit=1)[0]
            out = {"squeue": squeue, "sacct": sacct}.get(name)
            if out is None:
                return "", "no scontrol record", 1
            err, rc = (squeue_err, squeue_rc) if name == "squeue" else ("", 0)
            marker = kw.get("begin_marker")
            if marker is not None and name in marked:
                return (
                    f"{banner}\n{marker}\n{out}",
                    f"{login_err}\n{marker}\n{err}",
                    rc,
                )
            return f"{banner}{out}", f"{login_err}{err}", rc

        monkeypatch.setattr(
            "srunx.observability.storage.cli_helpers.recorded_array_ids",
            lambda ids, *, scheduler_key: set(),
        )
        adapter = object.__new__(SlurmSSHClient)
        adapter._io_lock = threading.RLock()  # type: ignore[attr-defined]
        adapter._profile_name = "dgx"  # type: ignore[attr-defined]
        adapter._ensure_connected = lambda: None  # type: ignore[method-assign]
        adapter._client = SimpleNamespace(  # type: ignore[assignment]
            slurm=SimpleNamespace(slurm_path=None, execute_slurm_command=execute)
        )
        return adapter

    @pytest.mark.parametrize("banner", [BANNER, BANNER + "\n"])
    def test_running_job_is_answered_by_squeue(
        self, monkeypatch: pytest.MonkeyPatch, banner: str
    ) -> None:
        adapter = self._adapter(
            monkeypatch, squeue=self.SQUEUE_7, sacct=self.SACCT_7, banner=banner
        )
        snap = adapter.queue_by_ids(["7"])["7"]
        assert snap.status == "RUNNING"
        assert snap.nodelist == "n1"

    def test_array_parent_with_one_active_task_is_running(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._adapter(
            monkeypatch,
            squeue="123_1|RUNNING|2026-01-01T00:00:00|0:10|n1\n",
            sacct="123_1|RUNNING|N/A|N/A|0:10|n1\n",
        )
        assert adapter.queue_by_ids(["123"])["123"].status == "RUNNING"

    def test_squeue_without_marker_did_not_answer(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No marker: nothing says which jobs left the queue, so sacct's
        answer stands, as for a failed squeue."""
        adapter = self._adapter(
            monkeypatch,
            squeue=self.SQUEUE_7,
            sacct=self.SACCT_7,
            marked=frozenset({"sacct"}),
        )
        assert adapter.queue_by_ids(["7"])["7"].status == "RUNNING"

    def test_sacct_without_marker_is_unavailable_accounting(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._adapter(
            monkeypatch,
            sacct="7|COMPLETED|N/A|N/A|0:10|n1\n",
            marked=frozenset({"squeue"}),
        )
        assert adapter.queue_by_ids(["7"]) == {}

    def test_single_id_invalid_job_id_after_the_marker_is_squeues_answer(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        adapter = self._adapter(
            monkeypatch,
            sacct=self.SACCT_7,
            squeue_err=INVALID_ID,
            squeue_rc=1,
        )
        assert adapter.queue_by_ids(["7"])["7"].status == "UNKNOWN"

    def test_login_file_invalid_job_id_before_the_marker_is_not_squeues_answer(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Codex review of #299: only squeue's own stderr (after its marker
        line) can say ``Invalid job id``."""
        adapter = self._adapter(
            monkeypatch,
            sacct=self.SACCT_7,
            squeue_err="slurm_load_jobs error: Unable to contact slurm controller",
            squeue_rc=1,
            login_err=INVALID_ID,
        )
        assert adapter.queue_by_ids(["7"])["7"].status == "RUNNING"

    def test_login_file_failing_with_invalid_job_id_is_not_squeues_answer(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A login file ran squeue for an old id under ``set -e`` and the
        shell stopped before the marker and the real query."""
        adapter = self._adapter(
            monkeypatch,
            sacct=self.SACCT_7,
            squeue_err=INVALID_ID,
            squeue_rc=1,
            marked=frozenset({"sacct"}),
        )
        assert adapter.queue_by_ids(["7"])["7"].status == "RUNNING"

    def test_strict_login_file_failure_with_nothing_else_raises(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """ "Could not ask" must not read as "no such job"."""
        from srunx.common.exceptions import SchedulerUnavailableError

        adapter = self._adapter(
            monkeypatch,
            squeue_err=INVALID_ID,
            squeue_rc=1,
            marked=frozenset(),
        )
        with pytest.raises(SchedulerUnavailableError):
            adapter.queue_by_ids(["7"], strict=True)

    def test_strict_without_any_marker_raises_unavailable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from srunx.common.exceptions import SchedulerUnavailableError

        adapter = self._adapter(monkeypatch, sacct=self.SACCT_7, marked=frozenset())
        with pytest.raises(SchedulerUnavailableError) as raised:
            adapter.queue_by_ids(["7"], strict=True)
        assert "marker" in raised.value.detail


# Long array rows without ``SLURM_BITSTR_LEN`` (#284): any cut row must stay
# unparseable (real squeue cuts ``%i`` at 31 bytes, sacct at 64 with ``...``).
SQUEUE_CUT = "123_[2-3,5,7,9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,41,4"
SACCT_CUT = "123_[2-3,5,7,9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39,...]"


class TestFullArrayExpressionsOverSsh:
    """#284: queue_by_ids exports ``SLURM_BITSTR_LEN=0`` for squeue / sacct
    while the command still runs the cluster's discovered SLURM binary."""

    @staticmethod
    def _sent_commands(
        monkeypatch: pytest.MonkeyPatch, slurm_path: str | None
    ) -> list[str]:
        from srunx.ssh.core.slurm import SlurmRemoteClient

        conn = MagicMock()
        conn.execute_command.return_value = ("", "", 0)
        remote = SlurmRemoteClient(conn, MagicMock())
        remote._slurm_path = slurm_path
        adapter = object.__new__(SlurmSSHClient)
        adapter._io_lock = threading.RLock()
        monkeypatch.setattr(adapter, "_ensure_connected", lambda: None)
        adapter._client = MagicMock(slurm=remote)
        adapter.queue_by_ids(["123"])
        # ``bash -l -c '<env setup> && <command>'``
        return [shlex.split(c.args[0])[-1] for c in conn.execute_command.call_args_list]

    def test_squeue_and_sacct_use_discovered_binaries_with_full_expressions(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sent = self._sent_commands(monkeypatch, "/opt/slurm/bin")
        for binary in ("squeue", "sacct"):
            (cmd,) = [c for c in sent if f"/{binary} --jobs 123 " in c]
            assert " && export SLURM_BITSTR_LEN='0' && " in cmd
            # The answer marker (#297) sits between the loop and the command.
            assert re.search(
                r"; done && \{ printf '\\n%s\\n' ([0-9a-f]{16}) >&2 \|\| true; \} "
                r"&& printf '\\n%s\\n' \1 && "
                rf"/opt/slurm/bin/{binary} --jobs 123 ",
                cmd,
            )

    def test_without_discovered_path_the_bare_binary_still_gets_the_variable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sent = self._sent_commands(monkeypatch, None)
        for binary in ("squeue", "sacct"):
            (cmd,) = [c for c in sent if f"{binary} --jobs 123 " in c]
            assert " && export SLURM_BITSTR_LEN='0' && " in cmd
            assert f" && {binary} --jobs 123 " in cmd

    def test_squeue_and_sacct_variables_are_unset_after_the_profile(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """#285: a login profile's ``SQUEUE_STATES`` / ``SACCT_*`` must not
        filter srunx's own queries."""
        sent = self._sent_commands(monkeypatch, "/opt/slurm/bin")
        for binary in ("squeue", "sacct"):
            (cmd,) = [c for c in sent if f"/{binary} --jobs 123 " in c]
            unset = cmd.index(
                'case $v in SQUEUE_*|SACCT_*) unset "$v" || '
                '{ echo "srunx-unset-failed=$v" >&2; exit 1; } ;;'
            )
            assert cmd.index("source ~/.bashrc") < unset
            assert unset < cmd.index(f"/opt/slurm/bin/{binary} --jobs 123 ")


# ── Status fields (REQ-E1) ────────────────────────


class TestStatusFields:
    """SSH status carries the real name, exit code, reason and times."""

    SQUEUE_Q = "777|RUNNING|2026-01-02T03:04:05|1:00:00|n1|None|my|pipe|name\n"
    SACCT_Q = (
        "888|FAILED|2026-01-02T03:00:00|2026-01-02T04:00:00|01:00:00|n2|"
        "3:0|done job\n"
        "888.batch|FAILED|2026-01-02T03:00:00|2026-01-02T04:00:00|01:00:00|n2|3:0|batch\n"
    )

    @staticmethod
    def _patch(monkeypatch: pytest.MonkeyPatch, *, squeue: str, sacct: str) -> None:
        def fake(_a: object, cmd: str, **_kw: object) -> str:
            if cmd.startswith("squeue"):
                return squeue
            if cmd.startswith("sacct"):
                return sacct
            return ""

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)

    def test_queue_by_ids_squeue_row_has_name_and_reason(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._patch(monkeypatch, squeue=self.SQUEUE_Q, sacct="")
        snap = object.__new__(SlurmSSHClient).queue_by_ids(["777"])["777"]
        assert snap.name == "my|pipe|name"
        assert snap.reason == "None"
        assert snap.started_at is not None
        assert snap.duration_secs == 3600

    def test_queue_by_ids_sacct_row_has_exit_code_and_end(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._patch(monkeypatch, squeue="", sacct=self.SACCT_Q)
        snap = object.__new__(SlurmSSHClient).queue_by_ids(["888"])["888"]
        assert snap.name == "done job"
        assert snap.exit_code == "3:0"
        assert snap.completed_at is not None

    def test_status_never_returns_placeholder_name(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._patch(monkeypatch, squeue=self.SQUEUE_Q, sacct="")
        job = object.__new__(SlurmSSHClient).status("777")
        assert job.name == "my|pipe|name"
        assert job.name != "job_777"

    def test_get_job_prefers_squeue(self, monkeypatch: pytest.MonkeyPatch) -> None:
        squeue = "777|RUNNING|2026-01-02T03:04:05|1:00:00|n1|None|gpu|2|gpu:4|train\n"
        self._patch(monkeypatch, squeue=squeue, sacct="")
        job = object.__new__(SlurmSSHClient).get_job("777")
        assert job["name"] == "train"
        assert job["status"] == "RUNNING"
        assert job["reason"] == "None"
        assert job["elapsed_time"] == "1:00:00"
        assert job["started_at"].isoformat() == "2026-01-02T03:04:05"
        assert job["partition"] == "gpu"
        assert job["gpus"] == 8

    def test_get_job_falls_back_to_sacct_with_exit_code(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sacct = (
            "888|done|FAILED|defq|1|8|01:00:00|60|gres/gpu=2|3:0|"
            "2026-01-02T03:00:00|2026-01-02T04:00:00\n"
        )
        self._patch(monkeypatch, squeue="", sacct=sacct)
        job = object.__new__(SlurmSSHClient).get_job("888")
        assert job["name"] == "done"
        assert job["exit_code"] == "3:0"
        assert job["completed_at"].isoformat() == "2026-01-02T04:00:00"
        assert job["started_at"].isoformat() == "2026-01-02T03:00:00"


# ── The monitors' own-cluster query (#299) ────────


class TestScontrolProbeOfAnArray:
    """#299: ``scontrol show job <id>`` of an array prints one record per
    task; the first ``JobState=`` is a task's state, not the array's."""

    @staticmethod
    def _states(
        monkeypatch: pytest.MonkeyPatch, job_id: str, scontrol: str
    ) -> dict[str, str]:
        def fake(_a: object, cmd: str, **_kw: object) -> str:
            if cmd.startswith("scontrol"):
                return scontrol
            return ""

        monkeypatch.setattr("srunx.slurm.clients._ssh_queries._run_slurm_cmd", fake)
        monkeypatch.setattr(
            "srunx.observability.storage.cli_helpers.recorded_array_ids",
            lambda ids, *, scheduler_key: set(),
        )
        adapter = object.__new__(SlurmSSHClient)
        adapter._profile_name = "dgx"  # type: ignore[attr-defined]
        return {j: s.status for j, s in adapter.queue_by_ids([job_id]).items()}

    @pytest.mark.parametrize(
        "scontrol",
        [
            "JobId=124 ArrayJobId=123 ArrayTaskId=0 JobState=FAILED ExitCode=1:0\n\n"
            "JobId=125 ArrayJobId=123 ArrayTaskId=1 JobState=RUNNING ExitCode=0:0\n",
            "JobId=125 ArrayJobId=123 ArrayTaskId=1 JobState=PENDING ExitCode=0:0\n",
        ],
        ids=["two-tasks", "one-task-left"],
    )
    def test_array_record_is_unknown(
        self, monkeypatch: pytest.MonkeyPatch, scontrol: str
    ) -> None:
        assert self._states(monkeypatch, "123", scontrol) == {"123": "UNKNOWN"}

    @pytest.mark.parametrize(
        "scontrol",
        [
            "JobId=124 ArrayJobId=123 ArrayTaskId=0 JobState=FAILED ExitCode=1:0\n\n"
            "JobId=125 ArrayJobId=123 ArrayTaskId=1 JobState=COMPLETED "
            "ExitCode=0:0\n",
            "JobId=124 ArrayJobId=123 ArrayTaskId=0 JobState=FAILED ExitCode=1:0\n",
        ],
        ids=["two-tasks", "one-task-left"],
    )
    def test_ended_array_records_are_unknown_and_unseen(
        self, monkeypatch: pytest.MonkeyPatch, scontrol: str
    ) -> None:
        """Re-review of #299: records of ended tasks do not say how the
        array ended (purged tasks are missing). Callers still get UNKNOWN
        (scontrol knows the job); for the monitors the array is unseen."""
        assert self._states(monkeypatch, "123", scontrol) == {"123": "UNKNOWN"}
        answer = object.__new__(SlurmSSHClient).query_states(["123"])
        assert answer.unseen == {"123"}

    def test_a_plain_record_is_not_unseen(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scontrol = "JobId=7 JobName=x JobState=COMPLETED ExitCode=0:0\n"
        assert self._states(monkeypatch, "7", scontrol) == {"7": "COMPLETED"}
        answer = object.__new__(SlurmSSHClient).query_states(["7"])
        assert answer.unseen == frozenset()

    def test_several_records_are_unknown(self, monkeypatch: pytest.MonkeyPatch) -> None:
        scontrol = "JobId=7 JobState=FAILED\n\nJobId=8 JobState=RUNNING\n"
        assert self._states(monkeypatch, "7", scontrol) == {"7": "UNKNOWN"}

    def test_a_task_record_answers_for_its_task(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scontrol = (
            "JobId=124 ArrayJobId=123 ArrayTaskId=4 JobState=FAILED ExitCode=1:0\n"
        )
        assert self._states(monkeypatch, "123_4", scontrol) == {"123_4": "FAILED"}

    def test_a_plain_job_record_still_answers(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scontrol = "JobId=7 JobName=x JobState=COMPLETED ExitCode=0:0\n"
        assert self._states(monkeypatch, "7", scontrol) == {"7": "COMPLETED"}


class TestOwnClusterStatesInBash:
    """``query_states(own_cluster=True)``, the workflow monitors' query, end
    to end: the real command lines run in bash after a login profile, against
    fake ``squeue`` / ``sacct`` / ``scontrol`` binaries (#291, #299)."""

    @pytest.fixture
    def cluster(self, tmp_path, monkeypatch: pytest.MonkeyPatch, real_subprocess):
        import shutil
        import subprocess
        from types import SimpleNamespace

        from srunx.ssh.core.slurm import SlurmRemoteClient

        bash = shutil.which("bash")
        if bash is None:
            pytest.skip("bash not installed")
        home = tmp_path / "home"
        home.mkdir()
        (home / ".bashrc").write_text("")
        slurm_bin = tmp_path / "slurm-bin"
        slurm_bin.mkdir()
        log = tmp_path / "calls.log"
        sent: list[str] = []

        def run_in_bash(cmd: str, **_kw: object) -> tuple[str, str, int]:
            sent.append(cmd)
            wrapper = shlex.split(cmd)
            assert wrapper[:3] == ["bash", "-l", "-c"]
            # ``bash -l`` runs the login files before the command with their
            # output intact; BASH_ENV does the same for this ``bash -c``.
            # The command then sources them again itself (stderr discarded).
            done = subprocess.run(
                [bash, "-c", wrapper[3]],
                env={
                    "PATH": "/usr/bin:/bin",
                    "HOME": str(home),
                    "BASH_ENV": str(home / ".bashrc"),
                },
                capture_output=True,
                text=True,
            )
            return done.stdout, done.stderr, done.returncode

        conn = MagicMock()
        conn.execute_command.side_effect = run_in_bash
        remote = SlurmRemoteClient(conn, MagicMock())
        remote._slurm_path = str(slurm_bin)
        monkeypatch.setattr(
            "srunx.observability.storage.cli_helpers.recorded_array_ids",
            lambda ids, *, scheduler_key: set(),
        )
        adapter = object.__new__(SlurmSSHClient)
        adapter._io_lock = threading.RLock()  # type: ignore[attr-defined]
        adapter._profile_name = "dgx"  # type: ignore[attr-defined]
        adapter._ensure_connected = lambda: None  # type: ignore[method-assign]
        adapter._client = SimpleNamespace(slurm=remote)  # type: ignore[assignment]

        def script(name: str, body: str) -> None:
            path = slurm_bin / name
            path.write_text(f'#!/bin/sh\necho "{name} $*" >> {log}\n{body}\n')
            path.chmod(0o755)

        def setup(
            *,
            profile: str = "",
            squeue: str = "",
            squeue_err: str = "",
            squeue_rc: int = 0,
            sacct: str = "",
            scontrol: str | None = None,
        ) -> SlurmSSHClient:
            (home / ".bashrc").write_text(profile)
            err = f"printf '%s\\n' '{squeue_err}' >&2" if squeue_err else ""
            script("squeue", f"printf '%s' '{squeue}'\n{err}\nexit {squeue_rc}")
            script("sacct", f"printf '%s' '{sacct}'")
            if scontrol is None:
                script("scontrol", "exit 1")
            else:
                script("scontrol", f"printf '%s' '{scontrol}'")
            return adapter

        setup.script = script  # type: ignore[attr-defined]
        setup.bin = slurm_bin  # type: ignore[attr-defined]
        setup.sent = sent  # type: ignore[attr-defined]
        setup.calls = lambda: (  # type: ignore[attr-defined]
            log.read_text().splitlines() if log.exists() else []
        )
        return setup

    RUNNING_7 = "7|RUNNING|1767225600|0:10|n1|None|train\n"
    INVALID = "slurm_load_jobs error: Invalid job id specified"

    def test_running_job_is_answered_by_squeue(self, cluster) -> None:
        answer = cluster(squeue=self.RUNNING_7).query_states(["7"], own_cluster=True)

        assert answer.squeue_answered
        assert answer.states["7"].status == "RUNNING"
        assert answer.from_accounting == frozenset()

    @pytest.mark.parametrize("banner", ["Welcome to dgx", "motd: "])
    def test_banner_without_final_newline_does_not_hide_the_row(
        self, cluster, banner: str
    ) -> None:
        adapter = cluster(profile=f"printf '{banner}'\n", squeue=self.RUNNING_7)

        answer = adapter.query_states(["7"], own_cluster=True)

        assert answer.squeue_answered
        assert answer.states["7"].status == "RUNNING"

    def test_requeued_job_keeps_polling(self, cluster) -> None:
        """sacct (no -D) still shows the preempted run; the controller lists
        the job pending again under the same id."""
        from srunx.slurm.monitor import END_STATES, EndWatch

        adapter = cluster(
            squeue="7|PENDING|0|0:00||BeginTime|train\n",
            sacct="7|PREEMPTED|N/A|N/A|0:10|n1|0:0|train\n",
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert answer.states["7"].status == "PENDING"
        assert EndWatch("7").judge(answer) not in END_STATES

    def test_job_gone_from_the_queue_ends_with_the_accounting_state(
        self, cluster
    ) -> None:
        """For one id, ``Invalid job id`` is squeue's answer: not queued."""
        from srunx.slurm.monitor import EndWatch

        adapter = cluster(
            squeue_err=self.INVALID,
            squeue_rc=1,
            sacct="7|NODE_FAIL|N/A|N/A|0:10|n1|0:0|train\n",
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert answer.squeue_answered
        assert answer.from_accounting == {"7"}
        assert EndWatch("7").judge(answer) == "NODE_FAIL"

    def test_invalid_job_id_for_several_ids_is_no_answer(self, cluster) -> None:
        adapter = cluster(squeue_err=self.INVALID, squeue_rc=1)

        answer = adapter.query_states(["7", "8"], own_cluster=True)

        assert not answer.squeue_answered

    def test_array_with_a_failed_first_task_and_a_running_one_keeps_polling(
        self, cluster
    ) -> None:
        """#299: sacct's first row (task 0) FAILED used to end the array."""
        from srunx.slurm.monitor import END_STATES, EndWatch

        adapter = cluster(
            squeue="123_1|RUNNING|1767225600|0:10|n1|None|arr\n",
            sacct="123_0|FAILED|N/A|N/A|0:10|n1|1:0|arr\n"
            "123_1|RUNNING|N/A|N/A|0:10|n1|0:0|arr\n",
        )

        answer = adapter.query_states(["123"], own_cluster=True)

        assert answer.states["123"].status == "RUNNING"
        assert EndWatch("123").judge(answer) not in END_STATES

    def test_purged_task_failure_is_not_lost(self, cluster) -> None:
        """#291 review: a task purged from slurmctld (MinJobAge) while its
        siblings ran; once none is queued, sacct's rows decide, most severe
        first."""
        from srunx.slurm.monitor import EndWatch

        adapter = cluster(
            sacct="123_0|NODE_FAIL|N/A|N/A|0:10|n1|0:0|arr\n"
            "123_1|COMPLETED|N/A|N/A|0:10|n1|0:0|arr\n",
        )

        answer = adapter.query_states(["123"], own_cluster=True)

        assert answer.squeue_answered
        assert EndWatch("123").judge(answer) == "NODE_FAIL"

    def test_squeue_variables_of_the_profile_are_removed(self, cluster) -> None:
        """A profile's SQUEUE_STATES would hide the job's row (this fake
        squeue prints none while it is set)."""
        adapter = cluster(profile="export SQUEUE_STATES=PENDING\n")
        cluster.script(
            "squeue", f"[ -n \"$SQUEUE_STATES\" ] && exit 0\nprintf '{self.RUNNING_7}'"
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert answer.states["7"].status == "RUNNING"

    @pytest.mark.parametrize("variable", ["SQUEUE_STATES", "SACCT_FORMAT"])
    def test_read_only_query_variable_is_an_environment_error(
        self, cluster, variable: str
    ) -> None:
        """#291 review: before, every query failed and the job was NOT_FOUND."""
        from srunx.common.exceptions import QueryEnvironmentError
        from srunx.slurm.monitor import EndWatch

        adapter = cluster(
            profile=f"export {variable}=x\nreadonly {variable}\n",
            squeue=self.RUNNING_7,
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert not answer.squeue_answered
        assert isinstance(answer.squeue_error, QueryEnvironmentError)
        assert answer.squeue_error.variable == variable
        with pytest.raises(QueryEnvironmentError):
            EndWatch("7").judge(answer)

    @pytest.mark.parametrize("clusters", ["a,b", "all", "ALL", "gpu,"])
    def test_several_clusters_cannot_answer(self, cluster, clusters: str) -> None:
        """``--noheader`` hides squeue's ``CLUSTER:`` lines, so with
        ``SLURM_CLUSTERS`` naming several clusters a row may be another
        cluster's job with this id (scancel refuses this case too)."""
        from srunx.common.exceptions import AmbiguousQueryClustersError
        from srunx.slurm.monitor import EndWatch

        adapter = cluster(
            profile=f"export SLURM_CLUSTERS={clusters}\n",
            squeue=self.RUNNING_7,
            squeue_err=self.INVALID,
            squeue_rc=1,
            sacct="7|PREEMPTED|N/A|N/A|0:10|n1|0:0|train\n",
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert not answer.squeue_answered
        assert isinstance(answer.squeue_error, AmbiguousQueryClustersError)
        with pytest.raises(AmbiguousQueryClustersError, match="SLURM_CLUSTERS"):
            EndWatch("7").judge(answer)

    def test_one_cluster_in_slurm_clusters_is_fine(self, cluster) -> None:
        adapter = cluster(profile="export SLURM_CLUSTERS=gpu\n", squeue=self.RUNNING_7)

        answer = adapter.query_states(["7"], own_cluster=True)

        assert answer.squeue_answered
        assert answer.states["7"].status == "RUNNING"

    def test_no_answer_marker_is_no_answer(self, cluster) -> None:
        """The shell stopped in a login file, before the queries."""
        from srunx.slurm.monitor import EndWatch

        adapter = cluster(profile="exit 0\n", squeue=self.RUNNING_7)

        answer = adapter.query_states(["7"], own_cluster=True)

        assert not answer.squeue_answered
        assert answer.squeue_error is not None
        assert EndWatch("7").judge(answer) is None

    def test_squeue_that_did_not_finish_is_no_answer(self, cluster) -> None:
        """Its rows came, the line with its exit status did not (the shell
        was killed): nothing says the rows were all of them."""
        from srunx.slurm.monitor import END_STATES, EndWatch

        adapter = cluster(sacct="7|COMPLETED|N/A|N/A|0:10|n1|0:0|train\n")
        cluster.script("squeue", f"printf '{self.RUNNING_7}'\nkill -9 $PPID")

        answer = adapter.query_states(["7"], own_cluster=True)

        assert not answer.squeue_answered
        assert EndWatch("7").judge(answer) not in END_STATES

    def test_squeue_failure_is_no_answer(self, cluster) -> None:
        from srunx.slurm.monitor import END_STATES, EndWatch

        adapter = cluster(
            squeue_err="slurm_load_jobs error: Unable to contact slurm controller",
            squeue_rc=1,
            sacct="7|PREEMPTED|N/A|N/A|0:10|n1|0:0|train\n",
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert not answer.squeue_answered
        assert "Unable to contact slurm controller" in str(answer.squeue_error)
        assert EndWatch("7").judge(answer) not in END_STATES

    UNREACHABLE = "slurm_load_jobs error: Unable to contact slurm controller"

    @pytest.mark.parametrize(
        "profile", ["", "exec 2>/dev/null\n", "exec 2>&1\n", "exec 2>&-\n"]
    )
    def test_denied_squeue_is_a_denial(self, cluster, profile: str) -> None:
        """Review of #299: squeue not executable for the user (the shell
        exits 126); polling again cannot help. Nothing else is asked then:
        the monitor ignores other answers without squeue's, and a sacct that
        timed out used to hide the denial (Codex re-review)."""
        from srunx.common.exceptions import SchedulerCommandDeniedError
        from srunx.slurm.monitor import EndWatch

        adapter = cluster(
            profile=profile, sacct="7|COMPLETED|N/A|N/A|0:10|n1|0:0|train\n"
        )
        (cluster.bin / "squeue").chmod(0o644)

        answer = adapter.query_states(["7"], own_cluster=True)

        assert not answer.squeue_answered
        assert isinstance(answer.squeue_error, SchedulerCommandDeniedError)
        assert answer.squeue_error.cluster == "dgx"
        assert "Permission denied" in str(answer.squeue_error)
        assert cluster.calls() == []  # neither sacct nor scontrol ran
        with pytest.raises(SchedulerCommandDeniedError):
            EndWatch("7").judge(answer)

    def test_denied_squeue_still_asks_accounting_for_the_poller(self, cluster) -> None:
        from srunx.common.exceptions import SchedulerCommandDeniedError

        adapter = cluster(sacct="7|COMPLETED|N/A|N/A|0:10|n1|0:0|train\n")
        (cluster.bin / "squeue").chmod(0o644)

        answer = adapter.query_states(["7"])

        assert isinstance(answer.squeue_error, SchedulerCommandDeniedError)
        assert answer.states["7"].status == "COMPLETED"

    def test_site_wrapper_refusing_squeue_is_a_denial(self, cluster) -> None:
        from srunx.common.exceptions import SchedulerCommandDeniedError

        adapter = cluster(squeue_err="/usr/bin/squeue: Permission denied", squeue_rc=1)

        answer = adapter.query_states(["7"], own_cluster=True)

        assert isinstance(answer.squeue_error, SchedulerCommandDeniedError)

    def test_login_file_permission_denied_is_no_denial(self, cluster) -> None:
        """Only squeue's own stderr counts, as for ``Invalid job id``."""
        from srunx.common.exceptions import SchedulerCommandDeniedError

        adapter = cluster(
            profile="echo 'squeue: Permission denied' >&2\n",
            squeue_err=self.UNREACHABLE,
            squeue_rc=1,
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert not answer.squeue_answered
        assert not isinstance(answer.squeue_error, SchedulerCommandDeniedError)

    @pytest.mark.parametrize("own_cluster", [True, False], ids=["monitor", "poller"])
    def test_login_file_printing_invalid_job_id_is_not_squeues_answer(
        self, cluster, own_cluster: bool
    ) -> None:
        """Codex review of #299: a login file's ``Invalid job id`` on stderr
        while squeue itself failed used to read as "not in the queue", and
        sacct's old end state then ended (and retried) a running job."""
        from srunx.slurm.monitor import END_STATES, EndWatch

        adapter = cluster(
            profile=f"echo '{self.INVALID}' >&2\n",
            squeue_err=self.UNREACHABLE,
            squeue_rc=1,
            sacct="7|PREEMPTED|N/A|N/A|0:10|n1|0:0|train\n",
        )

        answer = adapter.query_states(["7"], own_cluster=own_cluster)

        assert not answer.squeue_answered
        assert "invalid job id" not in str(answer.squeue_error).lower()
        assert EndWatch("7").judge(answer) not in END_STATES

    @pytest.mark.parametrize("own_cluster", [True, False], ids=["monitor", "poller"])
    @pytest.mark.parametrize(
        "profile",
        ["exec 2>/dev/null\n", "exec 2>&1\n", "exec 2>&-\n"],
        ids=["discarded", "merged", "closed"],
    )
    def test_login_file_redirecting_stderr_still_shows_invalid_job_id(
        self, cluster, own_cluster: bool, profile: str
    ) -> None:
        """Re-review of #299: squeue's stderr is sent to its stdout inside
        the command, so where a login file moves stderr, a purged job is
        still answered (the monitor used to hang, the poller to skip it)."""
        from srunx.slurm.monitor import EndWatch

        adapter = cluster(
            profile=profile,
            squeue_err=self.INVALID,
            squeue_rc=1,
            sacct="7|NODE_FAIL|N/A|N/A|0:10|n1|0:0|train\n",
        )

        answer = adapter.query_states(["7"], own_cluster=own_cluster)

        assert answer.squeue_answered
        assert answer.states["7"].status == "NODE_FAIL"
        assert EndWatch("7").judge(answer) == "NODE_FAIL"

    @pytest.mark.parametrize("own_cluster", [True, False], ids=["monitor", "poller"])
    @pytest.mark.parametrize(
        "profile",
        ["exec 2>&1\n", "exec 2>&-\n"],
        ids=["merged", "closed"],
    )
    def test_login_file_redirecting_stderr_still_answers(
        self, cluster, own_cluster: bool, profile: str
    ) -> None:
        """Re-review of #299: with stderr closed the stderr marker cannot be
        written; the stdout marker and the answer must still come."""
        adapter = cluster(profile=profile, squeue=self.RUNNING_7)

        answer = adapter.query_states(["7"], own_cluster=own_cluster)

        assert answer.squeue_answered
        assert answer.states["7"].status == "RUNNING"
        assert set(answer.states) == {"7"}

    def test_squeue_messages_among_its_rows_are_not_rows(self, cluster) -> None:
        adapter = cluster(
            squeue=self.RUNNING_7, squeue_err="squeue: error: something odd"
        )

        answer = adapter.query_states(["7", "8"], own_cluster=True)

        assert answer.squeue_answered
        assert set(answer.states) == {"7"}

    def test_invalid_job_id_with_exit_status_zero_is_not_read_from_stderr(
        self, cluster
    ) -> None:
        """squeue exiting 0 answered with its rows; its messages (sent to
        stdout with them) are not rows."""
        adapter = cluster(squeue=self.RUNNING_7, squeue_err=self.INVALID)

        answer = adapter.query_states(["7"], own_cluster=True)

        assert answer.squeue_answered
        assert answer.states["7"].status == "RUNNING"

    @pytest.mark.parametrize(
        "rejection",
        [
            "squeue: unrecognized option '--local'",
            "squeue: unrecognized option `--local'",
            "squeue: unrecognized option: local",
        ],
        ids=["glibc", "old-glibc", "musl"],
    )
    def test_squeue_without_local_is_asked_once_more_without_it(
        self, cluster, rejection: str, tmp_path
    ) -> None:
        """Slurm before 17.11 has no ``--local`` (and no federation): getopt
        stops squeue before it asks the controller. Rerun once without the
        option, and remember that for the next polls."""
        adapter = cluster()
        rejection_file = tmp_path / "rejection.txt"
        rejection_file.write_text(
            f'{rejection}\nTry "squeue --help" for more information\n'
        )
        cluster.script(
            "squeue",
            'for a in "$@"; do [ "$a" = --local ] && {\n'
            f"  cat '{rejection_file}' >&2\n"
            "  exit 1\n"
            "}; done\n"
            f"printf '{self.RUNNING_7}'",
        )

        first = adapter.query_states(["7"], own_cluster=True)
        second = adapter.query_states(["7"], own_cluster=True)

        assert first.states["7"].status == "RUNNING"
        assert second.states["7"].status == "RUNNING"
        squeue_calls = [c for c in cluster.calls() if c.startswith("squeue ")]
        assert ["--local" in c for c in squeue_calls] == [True, False, False]

    def test_login_file_rejection_of_another_option_is_no_rerun(self, cluster) -> None:
        """A login file running squeue with another unknown option prints a
        rejection; squeue's own ``Invalid job id`` (one id) still answers."""
        adapter = cluster(
            profile="echo \"squeue: unrecognized option '--foo'\" >&2\n",
            squeue_err=self.INVALID,
            squeue_rc=1,
            sacct="7|NODE_FAIL|N/A|N/A|0:10|n1|0:0|train\n",
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert answer.squeue_answered
        assert answer.states["7"].status == "NODE_FAIL"
        assert len([c for c in cluster.calls() if c.startswith("squeue ")]) == 1

    def test_another_option_rejection_is_not_retried(self, cluster) -> None:
        adapter = cluster(
            squeue_err="squeue: unrecognized option '--locale'",
            squeue_rc=1,
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert not answer.squeue_answered
        assert len([c for c in cluster.calls() if c.startswith("squeue ")]) == 1

    def test_unscoped_query_asks_squeue_without_local(self, cluster) -> None:
        """The poller's query is unchanged: no ``--local``, no exit line."""
        adapter = cluster(squeue=self.RUNNING_7)

        assert adapter.query_states(["7"]).states["7"].status == "RUNNING"
        (squeue_call,) = [c for c in cluster.calls() if c.startswith("squeue ")]
        assert "--local" not in squeue_call
        assert not any("srunx-squeue-exit" in c for c in cluster.sent)

    def test_recorded_array_no_command_knows_ends_not_found(
        self, cluster, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Codex review of #299: the parent of an array srunx recorded is
        answered ``UNKNOWN`` when no command has a row for it; the monitor
        still counts it missing, so it ends instead of polling forever."""
        from srunx.slurm.monitor import EndWatch

        adapter = cluster()
        monkeypatch.setattr(
            "srunx.observability.storage.cli_helpers.recorded_array_ids",
            lambda ids, *, scheduler_key: {"123"},
        )

        answer = adapter.query_states(["123"], own_cluster=True)

        assert answer.states["123"].status == "UNKNOWN"
        assert answer.unseen == {"123"}
        now = [0.0]
        watch = EndWatch("123", clock=lambda: now[0])
        assert watch.judge(answer) is None
        now[0] = 300.0
        assert watch.judge(answer) == "NOT_FOUND"

    def test_rows_and_records_are_seen(self, cluster) -> None:
        adapter = cluster(
            squeue="123_1|RUNNING|1767225600|0:10|n1|None|arr\n",
            sacct="8|COMPLETED|N/A|N/A|0:10|n1|0:0|t\n",
        )
        cluster.script(
            "scontrol",
            "[ \"$3\" = 9 ] || exit 1\nprintf 'JobId=9 JobState=COMPLETED\\n'",
        )

        answer = adapter.query_states(["123", "8", "9", "10"], own_cluster=True)

        assert answer.unseen == {"10"}

    def test_running_hetjob_keeps_polling(self, cluster) -> None:
        """Review of #299: squeue lists a heterogeneous job only as its
        components (``7+0``, ``7+1``); skipping them made a running job look
        gone."""
        from srunx.slurm.monitor import END_STATES, EndWatch

        adapter = cluster(
            squeue="7+0|RUNNING|1767225600|0:10|n1|None|het\n"
            "7+1|RUNNING|1767225600|0:10|n2|None|het\n",
            sacct="7+0|FAILED|N/A|N/A|0:10|n1|1:0|het\n",
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert answer.states["7"].status == "RUNNING"
        assert answer.unseen == frozenset()
        assert EndWatch("7").judge(answer) not in END_STATES

    def test_ended_hetjob_takes_its_most_severe_component(self, cluster) -> None:
        from srunx.slurm.monitor import EndWatch

        adapter = cluster(
            sacct="7+0|COMPLETED|N/A|N/A|0:10|n1|0:0|het\n"
            "7+0.batch|COMPLETED|N/A|N/A|0:10|n1|0:0|batch\n"
            "7+1|OUT_OF_MEMORY|N/A|N/A|0:10|n2|0:125|het\n",
        )

        answer = adapter.query_states(["7"], own_cluster=True)

        assert answer.squeue_answered
        assert EndWatch("7").judge(answer) == "OUT_OF_MEMORY"

    def test_hetjob_scontrol_records_are_folded(self, cluster) -> None:
        """With accounting down, scontrol prints one record per component."""
        from srunx.slurm.monitor import EndWatch

        adapter = cluster(
            scontrol="JobId=7 HetJobId=7 HetJobOffset=0 JobState=COMPLETED "
            "ExitCode=0:0\n\nJobId=8 HetJobId=7 HetJobOffset=1 "
            "JobState=TIMEOUT ExitCode=0:0\n",
        )
        cluster.script("sacct", "echo 'slurmdbd: Connection refused' >&2\nexit 1")

        answer = adapter.query_states(["7"], own_cluster=True)

        assert answer.accounting_error is not None
        assert EndWatch("7").judge(answer) == "TIMEOUT"

    DISABLED = "Slurm accounting storage is disabled"

    def test_ended_array_without_accounting_ends_as_not_found(self, cluster) -> None:
        """Re-review of #299: squeue lists no task, sacct cannot answer and
        scontrol still has some ended tasks. Purged tasks are missing from
        those records, so the worst one is not the array's end state: the
        monitor counts the array as unknown to every command and ends it
        NOT_FOUND, while other callers get UNKNOWN."""
        from srunx.slurm.monitor import EndWatch

        adapter = cluster(
            scontrol="JobId=124 ArrayJobId=123 ArrayTaskId=0 JobState=COMPLETED "
            "ExitCode=0:0\n\nJobId=125 ArrayJobId=123 ArrayTaskId=1 "
            "JobState=COMPLETED ExitCode=0:0\n",
        )
        cluster.script("sacct", f"echo '{self.DISABLED}' >&2\nexit 1")

        answer = adapter.query_states(["123"], own_cluster=True)

        assert answer.squeue_answered
        assert answer.states["123"].status == "UNKNOWN"
        assert answer.unseen == {"123"}
        assert answer.accounting_error is not None
        assert self.DISABLED in answer.accounting_error
        now = [0.0]
        watch = EndWatch("123", clock=lambda: now[0])
        assert watch.judge(answer) is None
        now[0] = 300.0
        assert watch.judge(answer) == "NOT_FOUND"

    def test_array_scontrol_record_keeps_polling(self, cluster) -> None:
        from srunx.slurm.monitor import END_STATES, EndWatch

        adapter = cluster(
            squeue_err=self.INVALID,
            squeue_rc=1,
            scontrol="JobId=124 ArrayJobId=123 ArrayTaskId=0 JobState=FAILED\n\n"
            "JobId=125 ArrayJobId=123 ArrayTaskId=1 JobState=RUNNING\n",
        )

        answer = adapter.query_states(["123"], own_cluster=True)

        assert answer.states["123"].status == "UNKNOWN"
        assert EndWatch("123").judge(answer) not in END_STATES

    def test_commands_are_one_csh_safe_line_starting_with_the_binary(
        self, cluster
    ) -> None:
        """csh login shells expand ``!`` even inside single quotes, and
        ``execute_slurm_command`` rewrites only a leading SLURM binary name."""
        adapter = cluster(squeue=self.RUNNING_7)

        adapter.query_states(["7"], own_cluster=True)

        assert cluster.sent
        for cmd in cluster.sent:
            assert "\n" not in cmd
            assert re.search(r"!\S", cmd) is None
        squeue_cmd = next(c for c in cluster.sent if "squeue --local" in c)
        inner = shlex.split(squeue_cmd)[3]
        marker = re.search(
            r"\{ printf '\\n%s\\n' ([0-9a-f]{16}) >&2 \|\| true; \} && "
            r"printf '\\n%s\\n' ([0-9a-f]{16}) "
            r"&& \S+/slurm-bin/squeue --local --jobs 7 ",
            inner,
        )
        assert marker is not None
        assert marker.group(1) == marker.group(2)
        assert inner.endswith(
            " --noheader 2>&1; printf '\\nsrunx-squeue-exit=%s srunx-clusters=%s\\n' "
            '"$?" "${SLURM_CLUSTERS-}"'
        )
