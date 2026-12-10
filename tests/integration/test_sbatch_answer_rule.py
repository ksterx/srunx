"""The SSH sbatch answer rule as its consumers see it (#282).

``SlurmRemoteClient`` decides from sbatch's own answer whether a job may
exist. A snapshot's provisional lease and MCP's ``outcome_unknown`` follow
that decision, so a job that may be queued keeps its snapshot and is not
reported as a plain failure an agent would retry.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, Mock, patch

import pytest

from srunx.common.exceptions import SbatchIndeterminateError, SbatchRejectedError
from srunx.runtime.rendering import SubmissionRenderContext
from srunx.slurm.clients.ssh import SlurmSSHClient
from srunx.ssh.core.client import SSHSlurmClient
from tests.conftest import remote_sbatch_output
from tests.slurm.clients.test_ssh_run import _bare_adapter
from tests.snapshot.test_service import FakeStore, make_plan, make_service

TIMED_OUT = (
    "sbatch: error: Batch job submission failed: Socket timed out on send/recv "
    "operation"
)
INVALID_PARTITION = (
    "sbatch: error: Batch job submission failed: Invalid partition name specified"
)
# (sbatch's stderr, its exit code, stdout discarded by a login file, a job may exist)
ANSWERS = [
    pytest.param(TIMED_OUT, 1, False, True, id="timed-out"),
    pytest.param("Killed", 137, False, True, id="killed"),
    pytest.param(INVALID_PARTITION, 1, False, False, id="rejected"),
    pytest.param(
        "bash: line 1: sbatch: command not found", 127, False, False, id="not-found"
    ),
    pytest.param("", 0, True, True, id="stdout-lost"),
]


def _adapter(err: str, rc: int, lose_stdout: bool) -> SlurmSSHClient:
    """A Slurm SSH adapter whose remote sbatch answers *err* / *rc*; with
    *lose_stdout* a login file discarded the shell's stdout."""
    # Any: the methods below are replaced with mocks.
    client: Any = SSHSlurmClient(hostname="h", username="u", key_filename="/k")
    client.connection.ssh_client = MagicMock()
    client.connection.execute_command = Mock(return_value=("", "", 0))
    client.files.write_remote_file = Mock()
    client.files.validate_remote_script = Mock(return_value=(True, ""))
    client.slurm._get_slurm_command = Mock(return_value="sbatch")
    client.slurm._secret_file_exists = Mock(return_value=False)

    def answer(cmd: str, *a: Any, **kw: Any) -> tuple[str, str, int]:
        out, stderr, status = remote_sbatch_output(cmd, err=err, rc=rc)
        return ("" if lose_stdout else out), stderr, status

    client.slurm.execute_slurm_command = Mock(side_effect=answer)
    adapter = _bare_adapter()
    adapter._client = client
    return adapter


class TestSnapshotLease:
    @pytest.mark.parametrize(("err", "rc", "lose_stdout", "may_exist"), ANSWERS)
    def test_provisional_lease_is_kept_while_a_job_may_exist(
        self, err: str, rc: int, lose_stdout: bool, may_exist: bool
    ) -> None:
        store = FakeStore()
        adapter = _adapter(err, rc, lose_stdout)

        expected = SbatchIndeterminateError if may_exist else SbatchRejectedError
        with pytest.raises(expected):
            with make_service(store).leased_snapshot(make_plan()):
                adapter.submit_remote_sbatch("/snap/trees/x/jobs/train.sbatch")

        assert ("delete_lease" in store.calls) is not may_exist


class TestMcpOutcomeUnknown:
    @pytest.fixture
    def submit(self, monkeypatch: pytest.MonkeyPatch, add_clusters: Any, tmp_path):
        from contextlib import contextmanager

        from srunx.mcp.tools.jobs import submit_job
        from srunx.ssh.core.config import ConfigManager, ServerProfile

        add_clusters("gold")
        key = tmp_path / "id_rsa"
        key.write_text("dummy")
        profile = ServerProfile(hostname="h", username="u", key_filename=str(key))
        monkeypatch.setattr(ConfigManager, "get_profile", lambda self, name: profile)

        def run(adapter: SlurmSSHClient) -> dict[str, Any]:
            rt = MagicMock()
            rt.transport_type = "ssh"
            rt.scheduler_key = "ssh:gold"
            rt.profile_name = "gold"
            rt.submission_context = SubmissionRenderContext()
            rt.job_ops = adapter

            @contextmanager
            def transport(cluster: str, **_kw: Any):
                yield rt

            with patch("srunx.mcp.tools.jobs.mcp_transport", transport):
                return submit_job(cluster="gold", command="echo hi", work_dir="/w")

        return run

    @pytest.mark.parametrize(("err", "rc", "lose_stdout", "may_exist"), ANSWERS)
    def test_outcome_unknown_follows_the_answer(
        self, submit: Any, err: str, rc: int, lose_stdout: bool, may_exist: bool
    ) -> None:
        result = submit(_adapter(err, rc, lose_stdout))

        assert result["success"] is False
        assert result["error_code"] == "submit_failed"
        assert result.get("outcome_unknown", False) is may_exist
