"""Tests for srunx.mcp.helpers."""

from unittest.mock import MagicMock

import pytest

from srunx.mcp.helpers import (
    err,
    job_to_dict,
    ok,
    validate_job_id,
    validate_partition,
)


class TestOk:
    """Test ok helper."""

    def test_ok_no_data(self):
        result = ok()
        assert result == {"success": True}

    def test_ok_with_data(self):
        result = ok(data={"key": "value"})
        assert result == {"success": True, "data": {"key": "value"}}

    def test_ok_with_kwargs(self):
        result = ok(job_id="123", name="test")
        assert result == {"success": True, "job_id": "123", "name": "test"}

    def test_ok_with_data_and_kwargs(self):
        result = ok(data=[1, 2], extra="info")
        assert result == {"success": True, "data": [1, 2], "extra": "info"}

    def test_ok_none_data_excluded(self):
        result = ok(data=None)
        assert "data" not in result
        assert result == {"success": True}


class TestErr:
    """Test err helper."""

    def test_err_basic(self):
        result = err("something went wrong")
        assert result == {"success": False, "error": "something went wrong"}

    def test_err_empty_message(self):
        result = err("")
        assert result == {"success": False, "error": ""}


class TestValidateJobId:
    """Test validate_job_id."""

    def test_valid_simple_id(self):
        assert validate_job_id("12345") == "12345"

    def test_valid_array_job_id(self):
        assert validate_job_id("12345_1") == "12345_1"

    def test_valid_array_range_id(self):
        assert validate_job_id("12345_[1-5]") == "12345_[1-5]"

    def test_invalid_heterogeneous_id(self):
        with pytest.raises(ValueError, match="Invalid job ID"):
            validate_job_id("123+0")

    def test_invalid_alpha(self):
        with pytest.raises(ValueError, match="Invalid job ID"):
            validate_job_id("abc")

    def test_invalid_empty(self):
        with pytest.raises(ValueError, match="Invalid job ID"):
            validate_job_id("")

    def test_invalid_special_chars(self):
        with pytest.raises(ValueError, match="Invalid job ID"):
            validate_job_id("123; rm -rf /")

    def test_invalid_spaces(self):
        with pytest.raises(ValueError, match="Invalid job ID"):
            validate_job_id("123 456")

    def test_invalid_negative(self):
        with pytest.raises(ValueError, match="Invalid job ID"):
            validate_job_id("-1")

    def test_invalid_double_underscore(self):
        with pytest.raises(ValueError, match="Invalid job ID"):
            validate_job_id("123_1_2")


class TestValidatePartition:
    """Test validate_partition."""

    def test_valid_alphanumeric(self):
        assert validate_partition("gpu") == "gpu"

    def test_valid_with_underscore(self):
        assert validate_partition("gpu_high") == "gpu_high"

    def test_valid_with_hyphen(self):
        assert validate_partition("gpu-high") == "gpu-high"

    def test_valid_mixed(self):
        assert validate_partition("gpu_A100-2") == "gpu_A100-2"

    def test_invalid_semicolon(self):
        with pytest.raises(ValueError, match="Invalid partition name"):
            validate_partition("gpu; echo hacked")

    def test_invalid_spaces(self):
        with pytest.raises(ValueError, match="Invalid partition name"):
            validate_partition("gpu high")

    def test_invalid_empty(self):
        with pytest.raises(ValueError, match="Invalid partition name"):
            validate_partition("")


class TestJobToDict:
    """Test job_to_dict helper."""

    def test_basic_job(self):
        job = MagicMock()
        job.name = "test_job"
        job.job_id = "12345"
        job._status.value = "RUNNING"
        job.command = ["python", "train.py"]
        job.partition = "gpu"
        job.user = "testuser"
        job.elapsed_time = "00:10:00"
        job.nodes = 1
        job.nodelist = "node001"
        job.cpus = 4
        job.gpus = 1
        del job.script_path

        result = job_to_dict(job)
        assert result["name"] == "test_job"
        assert result["job_id"] == "12345"
        assert result["status"] == "RUNNING"
        assert result["command"] == "python train.py"
        assert result["partition"] == "gpu"
        assert result["user"] == "testuser"
        assert result["gpus"] == 1

    def test_job_with_string_command(self):
        job = MagicMock()
        job.name = "test"
        job.job_id = "1"
        job._status.value = "PENDING"
        job.command = "echo hello"
        del job.script_path
        job.partition = None
        job.user = None
        job.elapsed_time = None
        job.nodes = None
        job.nodelist = None
        job.cpus = None
        job.gpus = None

        result = job_to_dict(job)
        assert result["command"] == "echo hello"

    def test_shell_job(self):
        job = MagicMock()
        job.name = "shell_job"
        job.job_id = "999"
        job._status.value = "COMPLETED"
        job.script_path = "/path/to/script.sh"
        del job.command
        job.partition = None
        job.user = None
        job.elapsed_time = None
        job.nodes = None
        job.nodelist = None
        job.cpus = None
        job.gpus = None

        result = job_to_dict(job)
        assert result["script_path"] == "/path/to/script.sh"
        assert "command" not in result

    def test_job_without_status_attr(self):
        job = MagicMock(spec=[])
        job.name = "no_status"
        job.job_id = "111"
        result = job_to_dict(job)
        assert result["status"] == "UNKNOWN"


class TestErrCodes:
    """``err`` carries a machine-readable code and details."""

    def test_code_and_details(self):
        assert err("m", code="usage_error", param="--x") == {
            "success": False,
            "error": "m",
            "error_code": "usage_error",
            "param": "--x",
        }

    def test_no_code_keeps_legacy_shape(self):
        assert err("m") == {"success": False, "error": "m"}

    def test_none_details_are_dropped(self):
        assert err("m", code="usage_error", param=None) == {
            "success": False,
            "error": "m",
            "error_code": "usage_error",
        }


class TestErrorFromException:
    @staticmethod
    def _map(exc: Exception) -> dict:
        from srunx.mcp.helpers import error_from_exception

        return error_from_exception(exc)

    def test_sbatch_usage_error(self):
        from srunx.runtime.sbatch.errors import SbatchUsageError

        r = self._map(SbatchUsageError("bad", param_hint="--array"))
        assert r["error_code"] == "usage_error"
        assert r["param"] == "--array"
        assert r["error"] == "bad"

    @pytest.mark.parametrize("code", [1, 2])
    def test_sbatch_submission_error_any_exit_code(self, code):
        from srunx.runtime.sbatch.errors import SbatchSubmissionError

        r = self._map(SbatchSubmissionError("boom", exit_code=code))
        assert r["error_code"] == "submit_failed"

    def test_value_error_and_selection_error_are_usage(self):
        from srunx.common.exceptions import TransportSelectionError

        assert self._map(ValueError("v"))["error_code"] == "usage_error"
        r = self._map(TransportSelectionError("no cluster", param_hint="--cluster"))
        assert r["error_code"] == "usage_error"
        assert r["param"] == "--cluster"

    def test_ssh_timeout_is_unavailable(self):
        """A cluster that stopped answering could not be asked (#282)."""
        from srunx.common.exceptions import TransportTimeoutError

        r = self._map(TransportTimeoutError("SSH command on h timed out after 60 s"))
        assert r["error_code"] == "unavailable"
        assert "timed out after 60 s" in r["error"]

    @pytest.mark.parametrize("name", ["TransportConnectionError", "SSHConnectError"])
    def test_unreachable_cluster_is_unavailable(self, name):
        """Nothing was sent, so asking again is safe (#282 review)."""
        from srunx.common import exceptions

        r = self._map(getattr(exceptions, name)("SSH connection failed: refused"))
        assert r["error_code"] == "unavailable"
        assert "refused" in r["error"]

    def test_timed_out_sbatch_stays_submit_failed_with_outcome_unknown(self):
        """A job may exist: the agent must check before resubmitting."""
        from srunx.common.exceptions import SbatchIndeterminateError

        r = self._map(SbatchIndeterminateError("outcome unknown: timed out"))
        assert r["error_code"] == "submit_failed"
        assert r["outcome_unknown"] is True

    def test_wrapped_indeterminate_sbatch_keeps_outcome_unknown(self):
        """The sbatch service wraps it in ``SbatchSubmissionError``."""
        from srunx.common.exceptions import SbatchIndeterminateError
        from srunx.runtime.sbatch.errors import SbatchSubmissionError

        try:
            try:
                raise SbatchIndeterminateError("outcome unknown")
            except SbatchIndeterminateError as cause:
                raise SbatchSubmissionError(f"sbatch failed: {cause}") from cause
        except SbatchSubmissionError as exc:
            r = self._map(exc)
        assert r["error_code"] == "submit_failed"
        assert r["outcome_unknown"] is True

    def test_job_outcome_unknown_names_the_job(self):
        """#291: the job was submitted but its monitor stopped before it
        ended. It may still run: the agent must look before running again."""
        from srunx.common.exceptions import JobOutcomeUnknownError

        r = self._map(
            JobOutcomeUnknownError(
                "Job train (job id 7): not retried", job_id="7", cluster="gpu"
            )
        )
        assert r["error_code"] == "submit_failed"
        assert r["outcome_unknown"] is True
        assert r["job_id"] == "7"
        assert r["cluster"] == "gpu"

    def test_transport_and_remote_sbatch_errors_are_submit_failed(self):
        from srunx.common.exceptions import SbatchRejectedError, TransportError

        assert self._map(TransportError("t"))["error_code"] == "submit_failed"
        r = self._map(SbatchRejectedError("r"))
        assert r["error_code"] == "submit_failed"
        assert "outcome_unknown" not in r

    def test_sync_errors(self):
        from pathlib import Path

        from srunx.sync.approval import SyncNotApprovedError
        from srunx.sync.lock import SyncLockTimeoutError
        from srunx.sync.service import SyncAbortedError

        r = self._map(SyncNotApprovedError("x", cluster="c", local="/l", remote="/r"))
        assert r["error_code"] == "needs_approval"
        assert r["target"] == {"cluster": "c", "local": "/l", "remote": "/r"}
        r = self._map(SyncLockTimeoutError(Path("/tmp/l.lock"), 1.0))
        assert r["error_code"] == "lock_timeout"
        assert r["lock_path"] == "/tmp/l.lock"
        assert self._map(SyncAbortedError("a"))["error_code"] == "sync_failed"

    def test_job_not_found(self):
        from srunx.common.exceptions import JobNotFoundError

        assert self._map(JobNotFoundError("j"))["error_code"] == "not_found"

    def test_job_cancel_verdicts(self):
        from srunx.common.exceptions import (
            JobAlreadyTerminalError,
            JobCancelRefusedError,
        )

        r = self._map(JobAlreadyTerminalError("done"))
        assert r["error_code"] == "already_terminal"
        assert self._map(JobCancelRefusedError("no"))["error_code"] == "submit_failed"

    def test_snapshot_errors(self):
        from srunx.snapshot.errors import SnapshotError, SnapshotValidationError

        assert self._map(SnapshotValidationError("v"))["error_code"] == "usage_error"
        assert self._map(SnapshotError("s"))["error_code"] == "snapshot_failed"

    def test_missing_snapshot_or_job_is_not_found(self):
        from srunx.snapshot.errors import SnapshotNotFoundError

        assert self._map(SnapshotNotFoundError("n"))["error_code"] == "not_found"

    def test_snapshot_scheduler_outage_is_unavailable(self):
        from srunx.snapshot.errors import SnapshotSchedulerUnavailableError

        r = self._map(SnapshotSchedulerUnavailableError("m", detail="sacct down"))
        assert r["error_code"] == "unavailable" and r["detail"] == "sacct down"

    def test_anything_else_is_internal(self):
        r = self._map(KeyError("k"))
        assert r["error_code"] == "internal_error"
        assert r["success"] is False


class TestRejectPythonInWorkflow:
    @staticmethod
    def _yaml(tmp_path, **extra):
        import yaml

        data = {"name": "w", "jobs": [{"name": "a", "command": ["x"]}], **extra}
        path = tmp_path / "w.yaml"
        path.write_text(yaml.dump(data))
        return str(path)

    @staticmethod
    def _check(path, args=None, sweep=None):
        from srunx.mcp.helpers import reject_python_in_workflow

        reject_python_in_workflow(path, args, sweep)

    def test_clean_workflow_passes(self, tmp_path):
        path = self._yaml(
            tmp_path, args={"a": 1}, sweep={"matrix": {"lr": [1]}, "max_parallel": 1}
        )
        self._check(path, {"b": "x"}, {"matrix": {"seed": [1, 2]}})

    @pytest.mark.parametrize(
        ("where", "source"),
        [
            ("yaml_args", "YAML args"),
            ("yaml_matrix", "YAML sweep.matrix"),
            ("tool_args", "args"),
            ("tool_matrix", "sweep.matrix"),
        ],
    )
    def test_each_placement_rejected(self, tmp_path, where, source):
        from srunx.mcp.helpers import PythonPrefixError

        bad = "python: 1+1"
        yaml_extra = {}
        args = None
        sweep = None
        if where == "yaml_args":
            yaml_extra["args"] = {"x": bad}
        elif where == "yaml_matrix":
            yaml_extra["sweep"] = {"matrix": {"x": ["ok", bad]}, "max_parallel": 1}
        elif where == "tool_args":
            args = {"x": bad}
        else:
            sweep = {"matrix": {"x": [bad]}}
        path = self._yaml(tmp_path, **yaml_extra)
        with pytest.raises(PythonPrefixError, match="python:") as ei:
            self._check(path, args, sweep)
        assert source in str(ei.value)
        assert ei.value.path.startswith("x")

    def test_missing_file_is_left_to_the_loader(self, tmp_path):
        self._check(str(tmp_path / "nope.yaml"), None, None)

    def test_maps_to_usage_error_with_path(self, tmp_path):
        from srunx.mcp.helpers import PythonPrefixError, error_from_exception

        r = error_from_exception(PythonPrefixError("m", path="x[1]"))
        assert r["error_code"] == "usage_error"
        assert r["path"] == "x[1]"


class TestRequireApproved:
    """One non-interactive approval check shared by every MCP sync path."""

    def test_unapproved_raises_with_mcp_wording_and_never_prompts(self, monkeypatch):
        from srunx.mcp.helpers import require_approved
        from srunx.sync.approval import SyncNotApprovedError

        confirm = MagicMock(return_value=True)
        monkeypatch.setattr("typer.confirm", confirm)
        monkeypatch.setattr("sys.stdin.isatty", lambda: True)
        with pytest.raises(SyncNotApprovedError) as raised:
            require_approved("c1", "/l", "/r", approve_new_target=False)
        message = str(raised.value)
        assert "approve_new_target=True" in message
        assert "--yes" not in message and "interactively" not in message
        assert (raised.value.cluster, raised.value.local, raised.value.remote) == (
            "c1",
            "/l",
            "/r",
        )
        confirm.assert_not_called()

    def test_flag_approves_and_records_the_target(self):
        from srunx.mcp.helpers import require_approved
        from srunx.sync import approval

        require_approved("c1", "/l", "/r", approve_new_target=True)
        assert approval.is_approved("c1", "/r")
        require_approved("c1", "/l", "/r", approve_new_target=False)

    def test_already_approved_passes_without_the_flag(self):
        from srunx.mcp.helpers import require_approved
        from srunx.sync import approval

        approval.approve("c2", "/r2")
        require_approved("c2", "/l", "/r2", approve_new_target=False)


class TestAttachErrorCodes:
    @pytest.mark.parametrize(
        ("name", "code"),
        [
            ("EndpointNotFoundError", "endpoint_not_found"),
            ("EndpointDisabledError", "endpoint_disabled"),
            ("InvalidPresetError", "invalid_preset"),
            ("UnsupportedPresetError", "unsupported_preset"),
        ],
    )
    def test_attach_errors_map_to_their_own_codes(self, name, code):
        from srunx.mcp.helpers import error_from_exception
        from srunx.observability.notifications import attach as attach_mod

        out = error_from_exception(getattr(attach_mod, name)("boom"))
        assert out["error_code"] == code
        assert out["success"] is False
