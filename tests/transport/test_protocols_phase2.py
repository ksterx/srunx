"""Phase 2: LSP alignment of Slurm and SlurmSSHClient with JobOperations.

These tests verify the Protocol-conformant entry points on
``srunx.slurm.local.Slurm`` and
``srunx.slurm.clients.ssh.SlurmSSHClient`` without exercising the full
submit path (which would need a live SLURM or SSH endpoint). The goal is
surface conformance, not behavioural regression — existing tests cover
the latter.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest

from srunx.slurm.local import Slurm
from srunx.slurm.protocols import JobOperations, LogChunk


class TestSlurmProtocolCompliance:
    def test_slurm_satisfies_protocol(self) -> None:
        """``Slurm()`` must be a runtime-checkable JobOperations."""
        assert isinstance(Slurm(), JobOperations)

    def test_status_asks_queue_by_ids(self) -> None:
        """``status`` asks ``queue_by_ids`` (squeue first, #304), strictly."""
        from srunx.slurm.protocols import JobSnapshot

        s = Slurm()
        snap = JobSnapshot(status="RUNNING", name="j", nodelist="n1")
        with patch.object(s, "queue_by_ids", return_value={"12345": snap}) as m:
            job = s.status("12345")
        m.assert_called_once_with(["12345"], strict=True)
        assert (job.job_id, job.name, job.nodelist) == ("12345", "j", "n1")
        assert job._status.value == "RUNNING"

    def test_status_wraps_unknown_id_into_job_not_found(self) -> None:
        """A job neither squeue nor sacct knows is ``JobNotFoundError``."""
        from srunx.common.exceptions import JobNotFoundError

        s = Slurm()
        with patch.object(s, "queue_by_ids", return_value={}):
            with pytest.raises(JobNotFoundError):
                s.status("99999")


def _scontrol_runner(path: str):
    """``run_local_argv`` stand-in: scontrol names *path*, the rest fails."""

    def run(argv, *, unset_env_prefixes=()):
        if argv[0] == "scontrol":
            return f"JobId=1 JobName=j\n   StdOut={path}\n   StdErr={path}\n", "", 0
        return "", "", 1

    return run


class TestSlurmTailLogIncremental:
    def test_missing_log_raises_not_found(self, monkeypatch, tmp_path) -> None:
        """No log anywhere is an error now (#272), not an empty chunk."""
        from srunx.slurm.logs import LogNotFoundError

        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(
            "srunx.slurm.clients.local.run_local_argv",
            lambda argv, **_kw: ("", "", 1),
        )
        with pytest.raises(LogNotFoundError):
            Slurm().tail_log_incremental(job_id="1", stdout_offset=0, stderr_offset=0)

    def test_reads_from_offset_and_advances(self, monkeypatch, tmp_path) -> None:
        """Reading from a real file advances the offset by bytes consumed."""
        log = tmp_path / "job.log"
        log.write_text("line1\nline2\n")
        monkeypatch.setattr(
            "srunx.slurm.clients.local.run_local_argv", _scontrol_runner(str(log))
        )
        s = Slurm()
        # Fresh read: offset 0 → all bytes.
        chunk = s.tail_log_incremental(job_id="1", stdout_offset=0, stderr_offset=0)
        assert isinstance(chunk, LogChunk)
        assert chunk.stdout == "line1\nline2\n"
        assert chunk.stdout_offset == len(b"line1\nline2\n")
        # When stderr is the same path as stdout, we don't double-count.
        assert chunk.stderr == ""
        assert chunk.stderr_offset == 0
        chunk = s.tail_log_incremental(job_id="1", stdout_offset=6)
        assert (chunk.stdout, chunk.stdout_offset) == ("line2\n", 12)


class TestSlurmSSHClientProtocolCompliance:
    """SSHAdapter needs a live SSH connection to instantiate — use
    class-level structural checks instead of ``isinstance(instance, ...)``.
    """

    def test_ssh_adapter_has_protocol_methods(self) -> None:
        """Structural check: all 5 Protocol methods are defined."""
        from srunx.slurm.clients.ssh import SlurmSSHClient

        for method in ("submit", "cancel", "status", "queue", "tail_log_incremental"):
            assert hasattr(SlurmSSHClient, method), f"missing method: {method}"
            assert callable(getattr(SlurmSSHClient, method))

    def test_ssh_adapter_backcompat_aliases_preserved(self) -> None:
        """Existing method names must still be callable (non-breaking change)."""
        from srunx.slurm.clients.ssh import SlurmSSHClient

        for legacy_method in (
            "submit_job",
            "cancel_job",
            "list_jobs",
            "get_job_output",
        ):
            assert hasattr(SlurmSSHClient, legacy_method), (
                f"legacy method removed: {legacy_method}"
            )
            assert callable(getattr(SlurmSSHClient, legacy_method))

    def test_ssh_adapter_status_returns_base_job_shape(self) -> None:
        """``status`` returns a BaseJob whose ``status`` attribute is a JobStatus."""
        from srunx.domain import BaseJob, JobStatus
        from srunx.slurm.clients.ssh import SlurmSSHClient
        from srunx.slurm.protocols import JobSnapshot

        # Patch out ``queue_by_ids`` to avoid touching any SSH client.
        with patch.object(
            SlurmSSHClient,
            "queue_by_ids",
            return_value={"99": JobSnapshot(status="RUNNING")},
        ):
            # Bypass __init__ entirely — we only test the status() path shape.
            adapter = SlurmSSHClient.__new__(SlurmSSHClient)
            result = adapter.status("99")
        assert isinstance(result, BaseJob)
        assert result.job_id == "99"
        assert result._status == JobStatus.RUNNING

    def test_ssh_adapter_status_raises_job_not_found(self) -> None:
        """Missing job → JobNotFoundError, matching the Protocol contract."""
        from srunx.common.exceptions import JobNotFoundError
        from srunx.slurm.clients.ssh import SlurmSSHClient

        with patch.object(SlurmSSHClient, "queue_by_ids", return_value={}):
            adapter = SlurmSSHClient.__new__(SlurmSSHClient)
            with pytest.raises(JobNotFoundError):
                adapter.status("99999")

    def test_ssh_adapter_queue_returns_list_base_job(self) -> None:
        """``queue`` adapts active-squeue dicts into Pydantic BaseJob instances.

        Post-S1: ``queue`` routes through
        :func:`srunx.slurm.clients._ssh_queries.list_active_jobs` (squeue
        only) rather than :meth:`list_jobs` (squeue + sacct merge), so
        ``srunx squeue`` matches native SLURM ``squeue`` semantics. This
        test patches the active-only helper to prove the sacct merge
        never runs on the CLI path.
        """
        from srunx.domain import BaseJob, JobStatus
        from srunx.slurm.clients.ssh import SlurmSSHClient

        fake_rows = [
            {
                "name": "jobA",
                "job_id": 101,
                "status": "RUNNING",
                "partition": "gpu",
                "nodes": 1,
                "gpus": 2,
                "elapsed_time": "0:10",
            }
        ]
        with (
            patch(
                "srunx.slurm.clients.ssh._list_active_jobs_impl",
                return_value=(fake_rows, {101}),
            ),
            patch.object(SlurmSSHClient, "list_jobs") as list_jobs_mock,
        ):
            adapter = SlurmSSHClient.__new__(SlurmSSHClient)
            adapter._username = "alice"  # queue() reads profile's username on None
            out = adapter.queue(user="alice")
        assert isinstance(out, list)
        assert len(out) == 1
        assert isinstance(out[0], BaseJob)
        assert out[0].job_id == "101"
        assert out[0]._status == JobStatus.RUNNING
        # Regression guard — queue must NOT pull the sacct merge path.
        list_jobs_mock.assert_not_called()

    def test_ssh_adapter_tail_log_incremental_returns_log_chunk(self) -> None:
        """``tail_log_incremental`` returns a Pydantic LogChunk."""
        from srunx.slurm.clients.ssh import SlurmSSHClient
        from srunx.slurm.logs import JobLogChunk, LogLocation
        from srunx.slurm.protocols import LogChunk

        read = JobLogChunk(
            "stdout bytes",
            "stderr bytes",
            12,
            12,
            LogLocation(None, None, "pattern", None),
        )
        with patch.object(SlurmSSHClient, "_read_job_logs", return_value=read):
            adapter = SlurmSSHClient.__new__(SlurmSSHClient)
            chunk = adapter.tail_log_incremental(
                job_id="1",
                stdout_offset=0,
                stderr_offset=0,
            )
        assert isinstance(chunk, LogChunk)
        assert chunk.stdout == "stdout bytes"
        assert chunk.stderr == "stderr bytes"
        assert chunk.stdout_offset == 12
        assert chunk.stderr_offset == 12

    def test_both_clients_take_job_name(self) -> None:
        """The CLI passes ``job_name`` to either transport (#272)."""
        import inspect

        from srunx.slurm.clients.ssh import SlurmSSHClient

        for cls in (Slurm, SlurmSSHClient):
            params = inspect.signature(cls.tail_log_incremental).parameters
            assert params["job_name"].default is None
